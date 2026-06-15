-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Authentication Detections
-- MAGIC
-- MAGIC Threat hunting and detection queries against the `authentication` OCSF gold table.
-- MAGIC
-- MAGIC **Table:** `authentication` (class_uid: 3002, category: Identity & Access Management)
-- MAGIC
-- MAGIC **Key fields used:**
-- MAGIC - `status_id` — 1=Success, 2=Failure
-- MAGIC - `user.name` — the authenticating user
-- MAGIC - `src_endpoint.ip` / `src_endpoint.location.*` — origin of the authentication attempt
-- MAGIC - `logon_type_id` — 1=Interactive, 2=Network, 3=Remote, 7=Service, 99=Other
-- MAGIC - `is_mfa` — whether MFA was used for this event
-- MAGIC - `auth_protocol_id` — 1=NTLM, 2=Kerberos, 3=Digest, 4=OpenID, 5=SAML, 6=OAUTH2, 7=PAP
-- MAGIC - `metadata.log_name` — source log stream (e.g. ActiveDirectory, Okta, AzureAD)

-- COMMAND ----------

-- ── Configuration ── update these values then run this cell ──────────────
SET catalog_name      = 'dsl_lite';  -- catalog containing your OCSF gold tables
SET gold_database     = 'ocsf';  -- schema / database name
SET lookback_hours    = '24';  -- lookback window in hours
SET failure_threshold = '10';  -- brute force failure count threshold

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Brute Force Login Attempts
-- MAGIC
-- MAGIC Detects a single source IP generating repeated authentication failures against the same user
-- MAGIC within a 10-minute window. Classic credential stuffing or targeted brute force pattern.
-- MAGIC
-- MAGIC **Tune:** Lower `failure_threshold` for high-value accounts; raise for noisy shared IPs.

-- COMMAND ----------

SELECT
  window(time, '10 minutes').start         AS window_start,
  src_endpoint.ip                           AS src_ip,
  user.name                                 AS target_user,
  COUNT(*)                                  AS failure_count,
  MIN(time)                                 AS first_seen,
  MAX(time)                                 AS last_seen,
  COLLECT_SET(metadata.log_name)            AS log_sources
FROM ${catalog_name}.${gold_database}.authentication
WHERE time     >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND status_id = 2  -- Failure
  AND src_endpoint.ip IS NOT NULL
GROUP BY window(time, '10 minutes'), src_endpoint.ip, user.name
HAVING COUNT(*) >= ${failure_threshold}
ORDER BY failure_count DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Password Spray
-- MAGIC
-- MAGIC Distinguishes password spray from brute force: a single source IP failing against
-- MAGIC **many distinct users** in a short window. Attackers use this to stay under per-account
-- MAGIC lockout thresholds while testing a common password across the org.

-- COMMAND ----------

SELECT
  window(time, '15 minutes').start    AS window_start,
  src_endpoint.ip                      AS src_ip,
  COUNT(DISTINCT user.name)            AS distinct_users_targeted,
  COUNT(*)                             AS total_failures,
  ROUND(COUNT(*) / COUNT(DISTINCT user.name), 1) AS failures_per_user,
  MIN(time)                            AS first_seen,
  MAX(time)                            AS last_seen,
  COLLECT_SET(metadata.log_name)       AS log_sources
FROM ${catalog_name}.${gold_database}.authentication
WHERE time     >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND status_id = 2
  AND src_endpoint.ip IS NOT NULL
GROUP BY window(time, '15 minutes'), src_endpoint.ip
HAVING COUNT(DISTINCT user.name) >= 5
   AND ROUND(COUNT(*) / COUNT(DISTINCT user.name), 1) <= 3.0
ORDER BY distinct_users_targeted DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Successful Login After Multiple Failures
-- MAGIC
-- MAGIC Flags accounts where repeated failures are followed by a success in the same window —
-- MAGIC a strong indicator of successful credential compromise. Joins failure aggregates
-- MAGIC against successful logins for the same user/IP pair.

-- COMMAND ----------

WITH failures AS (
  SELECT
    user.name      AS username,
    src_endpoint.ip AS src_ip,
    COUNT(*)        AS failure_count,
    MAX(time)       AS last_failure
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE time     >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND status_id = 2
  GROUP BY user.name, src_endpoint.ip
  HAVING COUNT(*) >= 3
),
successes AS (
  SELECT
    user.name       AS username,
    src_endpoint.ip  AS src_ip,
    MIN(time)        AS success_time,
    is_mfa,
    logon_type_id,
    metadata.log_name AS log_name
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE time     >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND status_id = 1
  GROUP BY user.name, src_endpoint.ip, is_mfa, logon_type_id, metadata.log_name
)
SELECT
  s.username,
  s.src_ip,
  f.failure_count,
  f.last_failure,
  s.success_time,
  ROUND((UNIX_TIMESTAMP(s.success_time) - UNIX_TIMESTAMP(f.last_failure)) / 60, 1) AS mins_between,
  s.is_mfa,
  s.logon_type_id,
  s.log_name
FROM successes s
JOIN failures f ON s.username = f.username AND s.src_ip = f.src_ip
WHERE s.success_time > f.last_failure
ORDER BY f.failure_count DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Authentication Without MFA
-- MAGIC
-- MAGIC Lists successful non-MFA logins broken down by user and source. Useful for enforcing
-- MAGIC MFA policy compliance or detecting MFA bypass techniques (e.g. legacy auth protocols,
-- MAGIC adversary-in-the-middle token theft).

-- COMMAND ----------

SELECT
  user.name                        AS username,
  src_endpoint.ip                   AS src_ip,
  src_endpoint.location.country     AS country,
  COUNT(*)                          AS no_mfa_logins,
  auth_protocol_id,
  logon_type_id,
  MAX(time)                         AS most_recent,
  metadata.log_name                 AS log_source
FROM ${catalog_name}.${gold_database}.authentication
WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND status_id  = 1
  AND (is_mfa = false OR is_mfa IS NULL)
GROUP BY user.name, src_endpoint.ip, src_endpoint.location.country,
         auth_protocol_id, logon_type_id, metadata.log_name
ORDER BY no_mfa_logins DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Impossible Travel
-- MAGIC
-- MAGIC Detects the same user successfully authenticating from two geographically distant locations
-- MAGIC within a short time window — a common indicator of credential theft or session hijacking.
-- MAGIC Requires `src_endpoint.location.country` to be populated by geo-enrichment.

-- COMMAND ----------

WITH geo_logins AS (
  SELECT
    user.name                       AS username,
    time,
    src_endpoint.ip                  AS src_ip,
    src_endpoint.location.country    AS country,
    src_endpoint.location.lat        AS lat,
    src_endpoint.location.long       AS lon,
    LAG(src_endpoint.location.country) OVER (PARTITION BY user.name ORDER BY time) AS prev_country,
    LAG(time)                          OVER (PARTITION BY user.name ORDER BY time) AS prev_time,
    LAG(src_endpoint.ip)               OVER (PARTITION BY user.name ORDER BY time) AS prev_ip
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND status_id  = 1
    AND src_endpoint.location.country IS NOT NULL
)
SELECT
  username,
  prev_time                                                                  AS login_1_time,
  prev_country                                                               AS login_1_country,
  prev_ip                                                                    AS login_1_ip,
  time                                                                       AS login_2_time,
  country                                                                    AS login_2_country,
  src_ip                                                                     AS login_2_ip,
  ROUND((UNIX_TIMESTAMP(time) - UNIX_TIMESTAMP(prev_time)) / 60, 1)         AS mins_between_logins
FROM geo_logins
WHERE prev_country IS NOT NULL
  AND country != prev_country
  AND (UNIX_TIMESTAMP(time) - UNIX_TIMESTAMP(prev_time)) <= 3600
ORDER BY mins_between_logins ASC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. First-Time Login from New Country
-- MAGIC
-- MAGIC Identifies users logging in from a country they have never authenticated from before
-- MAGIC (within the available log history). Good signal for account takeover from foreign threat actors.

-- COMMAND ----------

WITH all_logins AS (
  SELECT
    user.name                     AS username,
    src_endpoint.location.country AS country,
    MIN(time)                     AS first_seen
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE status_id = 1
    AND src_endpoint.location.country IS NOT NULL
  GROUP BY user.name, src_endpoint.location.country
),
recent_logins AS (
  SELECT
    user.name                     AS username,
    src_endpoint.location.country AS country,
    MAX(time)                     AS last_seen,
    COUNT(*)                      AS login_count
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND status_id  = 1
    AND src_endpoint.location.country IS NOT NULL
  GROUP BY user.name, src_endpoint.location.country
)
SELECT
  r.username,
  r.country                          AS new_country,
  r.last_seen,
  r.login_count,
  a.first_seen                       AS first_ever_login_from_country
FROM recent_logins r
JOIN all_logins a ON r.username = a.username AND r.country = a.country
WHERE a.first_seen >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
ORDER BY r.last_seen DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Authentication Volume by User and Source (Baseline)
-- MAGIC
-- MAGIC High-level summary of authentication volume per user and log source.
-- MAGIC Useful as a baseline for anomaly detection and validating data ingestion completeness.

-- COMMAND ----------

SELECT
  metadata.log_name                         AS log_source,
  metadata.log_provider                     AS log_provider,
  status_id,
  CASE status_id WHEN 1 THEN 'Success' WHEN 2 THEN 'Failure' ELSE 'Unknown' END AS status,
  COUNT(*)                                  AS event_count,
  COUNT(DISTINCT user.name)                 AS distinct_users,
  COUNT(DISTINCT src_endpoint.ip)           AS distinct_src_ips,
  MIN(time)                                 AS earliest,
  MAX(time)                                 AS latest
FROM ${catalog_name}.${gold_database}.authentication
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY metadata.log_name, metadata.log_provider, status_id
ORDER BY event_count DESC
