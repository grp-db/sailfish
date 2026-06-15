-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Cross-Table Correlation Hunting
-- MAGIC
-- MAGIC The real power of OCSF is joining across tables — one normalized schema means you can
-- MAGIC pivot from a login to an API call to a network connection without reformatting data.
-- MAGIC
-- MAGIC These queries trace complete attack stories across multiple OCSF tables:
-- MAGIC
-- MAGIC | Query | Tables | Story |
-- MAGIC |-------|--------|-------|
-- MAGIC | 1 | authentication → api_activity | What did a user do after logging in? |
-- MAGIC | 2 | authentication → network_activity | What outbound connections followed a login? |
-- MAGIC | 3 | detection_finding → authentication | What login preceded an alert? |
-- MAGIC | 4 | account_change → authentication | Did a newly created account immediately log in? |
-- MAGIC | 5 | api_activity → file_hosting_activity | Cloud API call followed by data download? |
-- MAGIC | 6 | dns_activity → network_activity | DNS resolution followed by connection to that IP? |

-- COMMAND ----------

-- ── Configuration ── update these values then run this cell ──────────────
SET catalog_name   = dsl_lite;  -- catalog containing your OCSF gold tables
SET gold_database  = ocsf;  -- schema / database name
SET lookback_hours = 24;  -- lookback window in hours
-- SET pivot_user = someuser@example.com;  -- optional: uncomment to filter to a specific user

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. User Session Trace — Login → API Activity
-- MAGIC
-- MAGIC Joins a user's successful authentications to their subsequent API calls within 1 hour.
-- MAGIC Answers: "after this user logged in, what did they do in the cloud control plane?"
-- MAGIC Useful for investigating compromised credentials or insider threat.

-- COMMAND ----------

WITH logins AS (
  SELECT
    user.name        AS username,
    time             AS login_time,
    src_endpoint.ip  AS login_src_ip,
    src_endpoint.location.country AS login_country,
    is_mfa,
    metadata.log_name AS auth_source
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND status_id  = 1
    AND (TRIM('${pivot_user}') = '' OR user.name = '${pivot_user}')
)
SELECT
  l.username,
  l.login_time,
  l.login_src_ip,
  l.login_country,
  l.is_mfa,
  a.time                                                              AS api_time,
  a.api.operation                                                     AS operation,
  a.http_response.code                                                AS response_code,
  a.src_endpoint.ip                                                   AS api_src_ip,
  a.cloud.provider                                                    AS cloud_provider,
  a.cloud.region                                                      AS cloud_region,
  ROUND((UNIX_TIMESTAMP(a.time) - UNIX_TIMESTAMP(l.login_time)) / 60, 1) AS mins_after_login,
  a.metadata.log_name                                                 AS api_source
FROM logins l
JOIN ${catalog_name}.${gold_database}.api_activity a
  ON  a.actor.user.name = l.username
  AND a.time BETWEEN l.login_time AND l.login_time + INTERVAL 1 HOUR
ORDER BY l.username, l.login_time, a.time

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Login → Outbound Network Activity
-- MAGIC
-- MAGIC After a user authenticates, what outbound network connections were made from the
-- MAGIC same source IP within 30 minutes? Helps identify C2 establishment or data staging
-- MAGIC immediately following account compromise.

-- COMMAND ----------

WITH logins AS (
  SELECT
    user.name        AS username,
    time             AS login_time,
    src_endpoint.ip  AS src_ip,
    metadata.log_name AS auth_source
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND status_id  = 1
    AND src_endpoint.ip IS NOT NULL
    AND (TRIM('${pivot_user}') = '' OR user.name = '${pivot_user}')
)
SELECT
  l.username,
  l.login_time,
  l.src_ip,
  n.time                                                                   AS connection_time,
  n.dst_endpoint.ip                                                        AS dst_ip,
  n.dst_endpoint.hostname                                                  AS dst_hostname,
  n.dst_endpoint.port                                                      AS dst_port,
  n.connection_info.protocol_name                                          AS protocol,
  n.action                                                                 AS action,
  ROUND(n.traffic.bytes_out / 1024.0 / 1024, 2)                           AS mb_sent,
  ROUND((UNIX_TIMESTAMP(n.time) - UNIX_TIMESTAMP(l.login_time)) / 60, 1)  AS mins_after_login
FROM logins l
JOIN ${catalog_name}.${gold_database}.network_activity n
  ON  n.src_endpoint.ip = l.src_ip
  AND n.time BETWEEN l.login_time AND l.login_time + INTERVAL 30 MINUTES
  AND n.connection_info.direction_id = 2  -- Outbound
ORDER BY l.username, l.login_time, n.time

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Alert → Preceding Authentication
-- MAGIC
-- MAGIC For each detection finding, look back up to 2 hours to find the authentication
-- MAGIC event from the same host or user. Answers: "how did the attacker get in before
-- MAGIC this alert fired?" Links the detection to the initial access vector.

-- COMMAND ----------

WITH alerts AS (
  SELECT
    time                     AS alert_time,
    finding_info.title       AS alert_name,
    finding_info.uid         AS alert_id,
    severity_id,
    severity,
    device.hostname          AS host,
    device.ip                AS host_ip,
    actor.user.name          AS alerted_user,
    metadata.log_provider    AS detection_source
  FROM ${catalog_name}.${gold_database}.detection_finding
  WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND severity_id >= 4
)
SELECT
  al.alert_name,
  al.severity,
  al.host,
  al.alert_time,
  au.time                                                                      AS login_time,
  au.user.name                                                                 AS login_user,
  au.src_endpoint.ip                                                           AS login_src_ip,
  au.src_endpoint.location.country                                             AS login_country,
  au.is_mfa,
  au.status,
  ROUND((UNIX_TIMESTAMP(al.alert_time) - UNIX_TIMESTAMP(au.time)) / 60, 1)    AS mins_before_alert,
  au.metadata.log_name                                                         AS auth_source
FROM alerts al
LEFT JOIN ${catalog_name}.${gold_database}.authentication au
  ON  (au.user.name = al.alerted_user OR au.src_endpoint.ip = al.host_ip)
  AND au.time BETWEEN al.alert_time - INTERVAL 2 HOURS AND al.alert_time
  AND au.status_id = 1
ORDER BY al.alert_time DESC, mins_before_alert ASC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. New Account → Immediate Login
-- MAGIC
-- MAGIC Correlates account creation events in `account_change` with authentication events
-- MAGIC from the same username within 1 hour. A newly created account that logs in immediately
-- MAGIC is a strong persistence indicator — legitimate provisioning usually has a delay.

-- COMMAND ----------

WITH new_accounts AS (
  SELECT
    time             AS created_time,
    user.name        AS username,
    actor.user.name  AS created_by,
    src_endpoint.ip  AS admin_src_ip,
    metadata.log_name AS iam_source
  FROM ${catalog_name}.${gold_database}.account_change
  WHERE time        >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND activity_id  = 1  -- Create
)
SELECT
  n.username,
  n.created_time,
  n.created_by,
  n.admin_src_ip,
  a.time                                                                        AS first_login_time,
  a.src_endpoint.ip                                                             AS login_src_ip,
  a.src_endpoint.location.country                                               AS login_country,
  a.is_mfa,
  ROUND((UNIX_TIMESTAMP(a.time) - UNIX_TIMESTAMP(n.created_time)) / 60, 1)     AS mins_to_first_login,
  a.metadata.log_name                                                           AS auth_source
FROM new_accounts n
JOIN ${catalog_name}.${gold_database}.authentication a
  ON  a.user.name   = n.username
  AND a.time BETWEEN n.created_time AND n.created_time + INTERVAL 1 HOUR
  AND a.status_id   = 1
ORDER BY mins_to_first_login ASC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Cloud API Call → File Download
-- MAGIC
-- MAGIC Joins `api_activity` (cloud control-plane calls) to `file_hosting_activity`
-- MAGIC (S3/GCS/Blob file operations) for the same user within a 30-minute window.
-- MAGIC Detects the pattern: assume role / get credentials → download sensitive files.

-- COMMAND ----------

WITH sensitive_apis AS (
  SELECT
    time               AS api_time,
    actor.user.name    AS username,
    api.operation      AS operation,
    src_endpoint.ip    AS src_ip,
    cloud.provider     AS cloud_provider,
    metadata.log_name  AS api_source
  FROM ${catalog_name}.${gold_database}.api_activity
  WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND (
      LOWER(api.operation) LIKE '%getobject%'
      OR LOWER(api.operation) LIKE '%assumerolewithwebidentity%'
      OR LOWER(api.operation) LIKE '%getsecretvalue%'
      OR LOWER(api.operation) LIKE '%listbuckets%'
    )
)
SELECT
  s.username,
  s.api_time,
  s.operation          AS api_operation,
  s.cloud_provider,
  f.time               AS file_access_time,
  f.file.path          AS file_path,
  f.activity_name      AS file_action,
  f.src_endpoint.ip    AS file_src_ip,
  ROUND((UNIX_TIMESTAMP(f.time) - UNIX_TIMESTAMP(s.api_time)) / 60, 1) AS mins_between,
  f.metadata.log_name  AS file_source
FROM sensitive_apis s
JOIN ${catalog_name}.${gold_database}.file_hosting_activity f
  ON  f.actor.user.name = s.username
  AND f.time BETWEEN s.api_time AND s.api_time + INTERVAL 30 MINUTES
ORDER BY s.username, s.api_time, f.time

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. DNS Resolution → Connection to Resolved IP
-- MAGIC
-- MAGIC Looks up which IPs a hostname resolved to in `dns_activity`, then checks whether
-- MAGIC `network_activity` shows an actual connection to those IPs within 5 minutes.
-- MAGIC Confirms that a suspicious domain wasn't just queried — it was actually contacted.

-- COMMAND ----------

WITH dns_resolutions AS (
  SELECT
    time              AS query_time,
    src_endpoint.ip   AS querying_host,
    query.hostname    AS queried_domain,
    answers           AS resolved_answers,
    metadata.log_name AS dns_source
  FROM ${catalog_name}.${gold_database}.dns_activity
  WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND rcode_id  = 0  -- NoError (successful resolution)
    AND answers   IS NOT NULL
)
SELECT
  d.querying_host,
  d.queried_domain,
  d.query_time,
  n.time                                                                   AS connection_time,
  n.dst_endpoint.ip                                                        AS connected_to_ip,
  n.dst_endpoint.port                                                      AS dst_port,
  n.action,
  ROUND((UNIX_TIMESTAMP(n.time) - UNIX_TIMESTAMP(d.query_time)) / 60, 1)  AS mins_after_query,
  n.metadata.log_name                                                      AS net_source
FROM dns_resolutions d
JOIN ${catalog_name}.${gold_database}.network_activity n
  ON  n.src_endpoint.ip = d.querying_host
  AND n.time BETWEEN d.query_time AND d.query_time + INTERVAL 5 MINUTES
ORDER BY d.querying_host, d.query_time, n.time
