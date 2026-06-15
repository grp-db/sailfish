# Databricks notebook source
# MAGIC %md
# MAGIC # Authentication Detections
# MAGIC
# MAGIC Threat hunting and detection queries against the `authentication` OCSF gold table.
# MAGIC
# MAGIC **Table:** `authentication` (class_uid: 3002, category: Identity & Access Management)
# MAGIC
# MAGIC **Key fields used:**
# MAGIC - `status_id` — 1=Success, 2=Failure
# MAGIC - `user.name` — the authenticating user
# MAGIC - `src_endpoint.ip` / `src_endpoint.location.*` — origin of the authentication attempt
# MAGIC - `logon_type_id` — 1=Interactive, 2=Network, 3=Remote, 7=Service, 99=Other
# MAGIC - `is_mfa` — whether MFA was used for this event
# MAGIC - `auth_protocol_id` — 1=NTLM, 2=Kerberos, 3=Digest, 4=OpenID, 5=SAML, 6=OAUTH2, 7=PAP
# MAGIC - `metadata.log_name` — source log stream (e.g. ActiveDirectory, Okta, AzureAD)

# COMMAND ----------

dbutils.widgets.text("catalog_name",   "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database",  "ocsf",     "Gold Database")
dbutils.widgets.text("lookback_hours", "24",       "Lookback Window (hours)")
dbutils.widgets.text("failure_threshold", "10",    "Brute Force: Failure Count Threshold")

# SQL Warehouse compatibility — bridge widget values into Spark conf
# so ${widget_name} substitution works in %sql cells on both clusters
# and SQL warehouses.
try:
    spark.conf.set("catalog_name", dbutils.widgets.get("catalog_name"))
    spark.conf.set("gold_database", dbutils.widgets.get("gold_database"))
    spark.conf.set("lookback_hours", dbutils.widgets.get("lookback_hours"))
    spark.conf.set("failure_threshold", dbutils.widgets.get("failure_threshold"))
except Exception:
    spark.conf.set("catalog_name", "dsl_lite")
    spark.conf.set("gold_database", "ocsf")
    spark.conf.set("lookback_hours", "24")
    spark.conf.set("failure_threshold", "10")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Brute Force Login Attempts
# MAGIC
# MAGIC Detects a single source IP generating repeated authentication failures against the same user
# MAGIC within a 10-minute window. Classic credential stuffing or targeted brute force pattern.
# MAGIC
# MAGIC **Tune:** Lower `failure_threshold` for high-value accounts; raise for noisy shared IPs.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   window(time, '10 minutes').start         AS window_start,
# MAGIC   src_endpoint.ip                           AS src_ip,
# MAGIC   user.name                                 AS target_user,
# MAGIC   COUNT(*)                                  AS failure_count,
# MAGIC   MIN(time)                                 AS first_seen,
# MAGIC   MAX(time)                                 AS last_seen,
# MAGIC   COLLECT_SET(metadata.log_name)            AS log_sources
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC WHERE time     >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND status_id = 2  -- Failure
# MAGIC   AND src_endpoint.ip IS NOT NULL
# MAGIC GROUP BY window(time, '10 minutes'), src_endpoint.ip, user.name
# MAGIC HAVING COUNT(*) >= ${failure_threshold}
# MAGIC ORDER BY failure_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Password Spray
# MAGIC
# MAGIC Distinguishes password spray from brute force: a single source IP failing against
# MAGIC **many distinct users** in a short window. Attackers use this to stay under per-account
# MAGIC lockout thresholds while testing a common password across the org.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   window(time, '15 minutes').start    AS window_start,
# MAGIC   src_endpoint.ip                      AS src_ip,
# MAGIC   COUNT(DISTINCT user.name)            AS distinct_users_targeted,
# MAGIC   COUNT(*)                             AS total_failures,
# MAGIC   ROUND(COUNT(*) / COUNT(DISTINCT user.name), 1) AS failures_per_user,
# MAGIC   MIN(time)                            AS first_seen,
# MAGIC   MAX(time)                            AS last_seen,
# MAGIC   COLLECT_SET(metadata.log_name)       AS log_sources
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC WHERE time     >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND status_id = 2
# MAGIC   AND src_endpoint.ip IS NOT NULL
# MAGIC GROUP BY window(time, '15 minutes'), src_endpoint.ip
# MAGIC HAVING COUNT(DISTINCT user.name) >= 5
# MAGIC    AND ROUND(COUNT(*) / COUNT(DISTINCT user.name), 1) <= 3.0
# MAGIC ORDER BY distinct_users_targeted DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Successful Login After Multiple Failures
# MAGIC
# MAGIC Flags accounts where repeated failures are followed by a success in the same window —
# MAGIC a strong indicator of successful credential compromise. Joins failure aggregates
# MAGIC against successful logins for the same user/IP pair.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH failures AS (
# MAGIC   SELECT
# MAGIC     user.name      AS username,
# MAGIC     src_endpoint.ip AS src_ip,
# MAGIC     COUNT(*)        AS failure_count,
# MAGIC     MAX(time)       AS last_failure
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE time     >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND status_id = 2
# MAGIC   GROUP BY user.name, src_endpoint.ip
# MAGIC   HAVING COUNT(*) >= 3
# MAGIC ),
# MAGIC successes AS (
# MAGIC   SELECT
# MAGIC     user.name       AS username,
# MAGIC     src_endpoint.ip  AS src_ip,
# MAGIC     MIN(time)        AS success_time,
# MAGIC     is_mfa,
# MAGIC     logon_type_id,
# MAGIC     metadata.log_name AS log_name
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE time     >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND status_id = 1
# MAGIC   GROUP BY user.name, src_endpoint.ip, is_mfa, logon_type_id, metadata.log_name
# MAGIC )
# MAGIC SELECT
# MAGIC   s.username,
# MAGIC   s.src_ip,
# MAGIC   f.failure_count,
# MAGIC   f.last_failure,
# MAGIC   s.success_time,
# MAGIC   ROUND((UNIX_TIMESTAMP(s.success_time) - UNIX_TIMESTAMP(f.last_failure)) / 60, 1) AS mins_between,
# MAGIC   s.is_mfa,
# MAGIC   s.logon_type_id,
# MAGIC   s.log_name
# MAGIC FROM successes s
# MAGIC JOIN failures f ON s.username = f.username AND s.src_ip = f.src_ip
# MAGIC WHERE s.success_time > f.last_failure
# MAGIC ORDER BY f.failure_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Authentication Without MFA
# MAGIC
# MAGIC Lists successful non-MFA logins broken down by user and source. Useful for enforcing
# MAGIC MFA policy compliance or detecting MFA bypass techniques (e.g. legacy auth protocols,
# MAGIC adversary-in-the-middle token theft).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   user.name                        AS username,
# MAGIC   src_endpoint.ip                   AS src_ip,
# MAGIC   src_endpoint.location.country     AS country,
# MAGIC   COUNT(*)                          AS no_mfa_logins,
# MAGIC   auth_protocol_id,
# MAGIC   logon_type_id,
# MAGIC   MAX(time)                         AS most_recent,
# MAGIC   metadata.log_name                 AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND status_id  = 1
# MAGIC   AND (is_mfa = false OR is_mfa IS NULL)
# MAGIC GROUP BY user.name, src_endpoint.ip, src_endpoint.location.country,
# MAGIC          auth_protocol_id, logon_type_id, metadata.log_name
# MAGIC ORDER BY no_mfa_logins DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Impossible Travel
# MAGIC
# MAGIC Detects the same user successfully authenticating from two geographically distant locations
# MAGIC within a short time window — a common indicator of credential theft or session hijacking.
# MAGIC Requires `src_endpoint.location.country` to be populated by geo-enrichment.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH geo_logins AS (
# MAGIC   SELECT
# MAGIC     user.name                       AS username,
# MAGIC     time,
# MAGIC     src_endpoint.ip                  AS src_ip,
# MAGIC     src_endpoint.location.country    AS country,
# MAGIC     src_endpoint.location.lat        AS lat,
# MAGIC     src_endpoint.location.long       AS lon,
# MAGIC     LAG(src_endpoint.location.country) OVER (PARTITION BY user.name ORDER BY time) AS prev_country,
# MAGIC     LAG(time)                          OVER (PARTITION BY user.name ORDER BY time) AS prev_time,
# MAGIC     LAG(src_endpoint.ip)               OVER (PARTITION BY user.name ORDER BY time) AS prev_ip
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND status_id  = 1
# MAGIC     AND src_endpoint.location.country IS NOT NULL
# MAGIC )
# MAGIC SELECT
# MAGIC   username,
# MAGIC   prev_time                                                                  AS login_1_time,
# MAGIC   prev_country                                                               AS login_1_country,
# MAGIC   prev_ip                                                                    AS login_1_ip,
# MAGIC   time                                                                       AS login_2_time,
# MAGIC   country                                                                    AS login_2_country,
# MAGIC   src_ip                                                                     AS login_2_ip,
# MAGIC   ROUND((UNIX_TIMESTAMP(time) - UNIX_TIMESTAMP(prev_time)) / 60, 1)         AS mins_between_logins
# MAGIC FROM geo_logins
# MAGIC WHERE prev_country IS NOT NULL
# MAGIC   AND country != prev_country
# MAGIC   AND (UNIX_TIMESTAMP(time) - UNIX_TIMESTAMP(prev_time)) <= 3600
# MAGIC ORDER BY mins_between_logins ASC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. First-Time Login from New Country
# MAGIC
# MAGIC Identifies users logging in from a country they have never authenticated from before
# MAGIC (within the available log history). Good signal for account takeover from foreign threat actors.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH all_logins AS (
# MAGIC   SELECT
# MAGIC     user.name                     AS username,
# MAGIC     src_endpoint.location.country AS country,
# MAGIC     MIN(time)                     AS first_seen
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE status_id = 1
# MAGIC     AND src_endpoint.location.country IS NOT NULL
# MAGIC   GROUP BY user.name, src_endpoint.location.country
# MAGIC ),
# MAGIC recent_logins AS (
# MAGIC   SELECT
# MAGIC     user.name                     AS username,
# MAGIC     src_endpoint.location.country AS country,
# MAGIC     MAX(time)                     AS last_seen,
# MAGIC     COUNT(*)                      AS login_count
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND status_id  = 1
# MAGIC     AND src_endpoint.location.country IS NOT NULL
# MAGIC   GROUP BY user.name, src_endpoint.location.country
# MAGIC )
# MAGIC SELECT
# MAGIC   r.username,
# MAGIC   r.country                          AS new_country,
# MAGIC   r.last_seen,
# MAGIC   r.login_count,
# MAGIC   a.first_seen                       AS first_ever_login_from_country
# MAGIC FROM recent_logins r
# MAGIC JOIN all_logins a ON r.username = a.username AND r.country = a.country
# MAGIC WHERE a.first_seen >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC ORDER BY r.last_seen DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Authentication Volume by User and Source (Baseline)
# MAGIC
# MAGIC High-level summary of authentication volume per user and log source.
# MAGIC Useful as a baseline for anomaly detection and validating data ingestion completeness.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   metadata.log_name                         AS log_source,
# MAGIC   metadata.log_provider                     AS log_provider,
# MAGIC   status_id,
# MAGIC   CASE status_id WHEN 1 THEN 'Success' WHEN 2 THEN 'Failure' ELSE 'Unknown' END AS status,
# MAGIC   COUNT(*)                                  AS event_count,
# MAGIC   COUNT(DISTINCT user.name)                 AS distinct_users,
# MAGIC   COUNT(DISTINCT src_endpoint.ip)           AS distinct_src_ips,
# MAGIC   MIN(time)                                 AS earliest,
# MAGIC   MAX(time)                                 AS latest
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.log_name, metadata.log_provider, status_id
# MAGIC ORDER BY event_count DESC
