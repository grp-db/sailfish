# Databricks notebook source
# MAGIC %md
# MAGIC # Cross-Table Correlation Hunting
# MAGIC
# MAGIC The real power of OCSF is joining across tables — one normalized schema means you can
# MAGIC pivot from a login to an API call to a network connection without reformatting data.
# MAGIC
# MAGIC These queries trace complete attack stories across multiple OCSF tables:
# MAGIC
# MAGIC | Query | Tables | Story |
# MAGIC |-------|--------|-------|
# MAGIC | 1 | authentication → api_activity | What did a user do after logging in? |
# MAGIC | 2 | authentication → network_activity | What outbound connections followed a login? |
# MAGIC | 3 | detection_finding → authentication | What login preceded an alert? |
# MAGIC | 4 | account_change → authentication | Did a newly created account immediately log in? |
# MAGIC | 5 | api_activity → file_hosting_activity | Cloud API call followed by data download? |
# MAGIC | 6 | dns_activity → network_activity | DNS resolution followed by connection to that IP? |

# COMMAND ----------

dbutils.widgets.text("catalog_name",   "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database",  "ocsf",     "Gold Database")
dbutils.widgets.text("lookback_hours", "24",       "Lookback Window (hours)")
dbutils.widgets.text("pivot_user",     "",         "Optional: filter to a specific user")

# SQL Warehouse compatibility — bridge widget values into Spark conf
# so ${widget_name} substitution works in %sql cells on both clusters
# and SQL warehouses.
try:
    spark.conf.set("catalog_name", dbutils.widgets.get("catalog_name"))
    spark.conf.set("gold_database", dbutils.widgets.get("gold_database"))
    spark.conf.set("lookback_hours", dbutils.widgets.get("lookback_hours"))
    spark.conf.set("pivot_user", dbutils.widgets.get("pivot_user"))
except Exception:
    spark.conf.set("catalog_name", "dsl_lite")
    spark.conf.set("gold_database", "ocsf")
    spark.conf.set("lookback_hours", "24")
    spark.conf.set("pivot_user", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. User Session Trace — Login → API Activity
# MAGIC
# MAGIC Joins a user's successful authentications to their subsequent API calls within 1 hour.
# MAGIC Answers: "after this user logged in, what did they do in the cloud control plane?"
# MAGIC Useful for investigating compromised credentials or insider threat.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH logins AS (
# MAGIC   SELECT
# MAGIC     user.name        AS username,
# MAGIC     time             AS login_time,
# MAGIC     src_endpoint.ip  AS login_src_ip,
# MAGIC     src_endpoint.location.country AS login_country,
# MAGIC     is_mfa,
# MAGIC     metadata.log_name AS auth_source
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND status_id  = 1
# MAGIC     AND (TRIM('${pivot_user}') = '' OR user.name = '${pivot_user}')
# MAGIC )
# MAGIC SELECT
# MAGIC   l.username,
# MAGIC   l.login_time,
# MAGIC   l.login_src_ip,
# MAGIC   l.login_country,
# MAGIC   l.is_mfa,
# MAGIC   a.time                                                              AS api_time,
# MAGIC   a.api.operation                                                     AS operation,
# MAGIC   a.http_response.code                                                AS response_code,
# MAGIC   a.src_endpoint.ip                                                   AS api_src_ip,
# MAGIC   a.cloud.provider                                                    AS cloud_provider,
# MAGIC   a.cloud.region                                                      AS cloud_region,
# MAGIC   ROUND((UNIX_TIMESTAMP(a.time) - UNIX_TIMESTAMP(l.login_time)) / 60, 1) AS mins_after_login,
# MAGIC   a.metadata.log_name                                                 AS api_source
# MAGIC FROM logins l
# MAGIC JOIN ${catalog_name}.${gold_database}.api_activity a
# MAGIC   ON  a.actor.user.name = l.username
# MAGIC   AND a.time BETWEEN l.login_time AND l.login_time + INTERVAL 1 HOUR
# MAGIC ORDER BY l.username, l.login_time, a.time

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Login → Outbound Network Activity
# MAGIC
# MAGIC After a user authenticates, what outbound network connections were made from the
# MAGIC same source IP within 30 minutes? Helps identify C2 establishment or data staging
# MAGIC immediately following account compromise.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH logins AS (
# MAGIC   SELECT
# MAGIC     user.name        AS username,
# MAGIC     time             AS login_time,
# MAGIC     src_endpoint.ip  AS src_ip,
# MAGIC     metadata.log_name AS auth_source
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND status_id  = 1
# MAGIC     AND src_endpoint.ip IS NOT NULL
# MAGIC     AND (TRIM('${pivot_user}') = '' OR user.name = '${pivot_user}')
# MAGIC )
# MAGIC SELECT
# MAGIC   l.username,
# MAGIC   l.login_time,
# MAGIC   l.src_ip,
# MAGIC   n.time                                                                   AS connection_time,
# MAGIC   n.dst_endpoint.ip                                                        AS dst_ip,
# MAGIC   n.dst_endpoint.hostname                                                  AS dst_hostname,
# MAGIC   n.dst_endpoint.port                                                      AS dst_port,
# MAGIC   n.connection_info.protocol_name                                          AS protocol,
# MAGIC   n.action                                                                 AS action,
# MAGIC   ROUND(n.traffic.bytes_out / 1024.0 / 1024, 2)                           AS mb_sent,
# MAGIC   ROUND((UNIX_TIMESTAMP(n.time) - UNIX_TIMESTAMP(l.login_time)) / 60, 1)  AS mins_after_login
# MAGIC FROM logins l
# MAGIC JOIN ${catalog_name}.${gold_database}.network_activity n
# MAGIC   ON  n.src_endpoint.ip = l.src_ip
# MAGIC   AND n.time BETWEEN l.login_time AND l.login_time + INTERVAL 30 MINUTES
# MAGIC   AND n.connection_info.direction_id = 2  -- Outbound
# MAGIC ORDER BY l.username, l.login_time, n.time

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Alert → Preceding Authentication
# MAGIC
# MAGIC For each detection finding, look back up to 2 hours to find the authentication
# MAGIC event from the same host or user. Answers: "how did the attacker get in before
# MAGIC this alert fired?" Links the detection to the initial access vector.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH alerts AS (
# MAGIC   SELECT
# MAGIC     time                     AS alert_time,
# MAGIC     finding_info.title       AS alert_name,
# MAGIC     finding_info.uid         AS alert_id,
# MAGIC     severity_id,
# MAGIC     severity,
# MAGIC     device.hostname          AS host,
# MAGIC     device.ip                AS host_ip,
# MAGIC     actor.user.name          AS alerted_user,
# MAGIC     metadata.log_provider    AS detection_source
# MAGIC   FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC   WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND severity_id >= 4
# MAGIC )
# MAGIC SELECT
# MAGIC   al.alert_name,
# MAGIC   al.severity,
# MAGIC   al.host,
# MAGIC   al.alert_time,
# MAGIC   au.time                                                                      AS login_time,
# MAGIC   au.user.name                                                                 AS login_user,
# MAGIC   au.src_endpoint.ip                                                           AS login_src_ip,
# MAGIC   au.src_endpoint.location.country                                             AS login_country,
# MAGIC   au.is_mfa,
# MAGIC   au.status,
# MAGIC   ROUND((UNIX_TIMESTAMP(al.alert_time) - UNIX_TIMESTAMP(au.time)) / 60, 1)    AS mins_before_alert,
# MAGIC   au.metadata.log_name                                                         AS auth_source
# MAGIC FROM alerts al
# MAGIC LEFT JOIN ${catalog_name}.${gold_database}.authentication au
# MAGIC   ON  (au.user.name = al.alerted_user OR au.src_endpoint.ip = al.host_ip)
# MAGIC   AND au.time BETWEEN al.alert_time - INTERVAL 2 HOURS AND al.alert_time
# MAGIC   AND au.status_id = 1
# MAGIC ORDER BY al.alert_time DESC, mins_before_alert ASC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. New Account → Immediate Login
# MAGIC
# MAGIC Correlates account creation events in `account_change` with authentication events
# MAGIC from the same username within 1 hour. A newly created account that logs in immediately
# MAGIC is a strong persistence indicator — legitimate provisioning usually has a delay.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH new_accounts AS (
# MAGIC   SELECT
# MAGIC     time             AS created_time,
# MAGIC     user.name        AS username,
# MAGIC     actor.user.name  AS created_by,
# MAGIC     src_endpoint.ip  AS admin_src_ip,
# MAGIC     metadata.log_name AS iam_source
# MAGIC   FROM ${catalog_name}.${gold_database}.account_change
# MAGIC   WHERE time        >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND activity_id  = 1  -- Create
# MAGIC )
# MAGIC SELECT
# MAGIC   n.username,
# MAGIC   n.created_time,
# MAGIC   n.created_by,
# MAGIC   n.admin_src_ip,
# MAGIC   a.time                                                                        AS first_login_time,
# MAGIC   a.src_endpoint.ip                                                             AS login_src_ip,
# MAGIC   a.src_endpoint.location.country                                               AS login_country,
# MAGIC   a.is_mfa,
# MAGIC   ROUND((UNIX_TIMESTAMP(a.time) - UNIX_TIMESTAMP(n.created_time)) / 60, 1)     AS mins_to_first_login,
# MAGIC   a.metadata.log_name                                                           AS auth_source
# MAGIC FROM new_accounts n
# MAGIC JOIN ${catalog_name}.${gold_database}.authentication a
# MAGIC   ON  a.user.name   = n.username
# MAGIC   AND a.time BETWEEN n.created_time AND n.created_time + INTERVAL 1 HOUR
# MAGIC   AND a.status_id   = 1
# MAGIC ORDER BY mins_to_first_login ASC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Cloud API Call → File Download
# MAGIC
# MAGIC Joins `api_activity` (cloud control-plane calls) to `file_hosting_activity`
# MAGIC (S3/GCS/Blob file operations) for the same user within a 30-minute window.
# MAGIC Detects the pattern: assume role / get credentials → download sensitive files.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH sensitive_apis AS (
# MAGIC   SELECT
# MAGIC     time               AS api_time,
# MAGIC     actor.user.name    AS username,
# MAGIC     api.operation      AS operation,
# MAGIC     src_endpoint.ip    AS src_ip,
# MAGIC     cloud.provider     AS cloud_provider,
# MAGIC     metadata.log_name  AS api_source
# MAGIC   FROM ${catalog_name}.${gold_database}.api_activity
# MAGIC   WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND (
# MAGIC       LOWER(api.operation) LIKE '%getobject%'
# MAGIC       OR LOWER(api.operation) LIKE '%assumerolewithwebidentity%'
# MAGIC       OR LOWER(api.operation) LIKE '%getsecretvalue%'
# MAGIC       OR LOWER(api.operation) LIKE '%listbuckets%'
# MAGIC     )
# MAGIC )
# MAGIC SELECT
# MAGIC   s.username,
# MAGIC   s.api_time,
# MAGIC   s.operation          AS api_operation,
# MAGIC   s.cloud_provider,
# MAGIC   f.time               AS file_access_time,
# MAGIC   f.file.path          AS file_path,
# MAGIC   f.activity_name      AS file_action,
# MAGIC   f.src_endpoint.ip    AS file_src_ip,
# MAGIC   ROUND((UNIX_TIMESTAMP(f.time) - UNIX_TIMESTAMP(s.api_time)) / 60, 1) AS mins_between,
# MAGIC   f.metadata.log_name  AS file_source
# MAGIC FROM sensitive_apis s
# MAGIC JOIN ${catalog_name}.${gold_database}.file_hosting_activity f
# MAGIC   ON  f.actor.user.name = s.username
# MAGIC   AND f.time BETWEEN s.api_time AND s.api_time + INTERVAL 30 MINUTES
# MAGIC ORDER BY s.username, s.api_time, f.time

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. DNS Resolution → Connection to Resolved IP
# MAGIC
# MAGIC Looks up which IPs a hostname resolved to in `dns_activity`, then checks whether
# MAGIC `network_activity` shows an actual connection to those IPs within 5 minutes.
# MAGIC Confirms that a suspicious domain wasn't just queried — it was actually contacted.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH dns_resolutions AS (
# MAGIC   SELECT
# MAGIC     time              AS query_time,
# MAGIC     src_endpoint.ip   AS querying_host,
# MAGIC     query.hostname    AS queried_domain,
# MAGIC     answers           AS resolved_answers,
# MAGIC     metadata.log_name AS dns_source
# MAGIC   FROM ${catalog_name}.${gold_database}.dns_activity
# MAGIC   WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND rcode_id  = 0  -- NoError (successful resolution)
# MAGIC     AND answers   IS NOT NULL
# MAGIC )
# MAGIC SELECT
# MAGIC   d.querying_host,
# MAGIC   d.queried_domain,
# MAGIC   d.query_time,
# MAGIC   n.time                                                                   AS connection_time,
# MAGIC   n.dst_endpoint.ip                                                        AS connected_to_ip,
# MAGIC   n.dst_endpoint.port                                                      AS dst_port,
# MAGIC   n.action,
# MAGIC   ROUND((UNIX_TIMESTAMP(n.time) - UNIX_TIMESTAMP(d.query_time)) / 60, 1)  AS mins_after_query,
# MAGIC   n.metadata.log_name                                                      AS net_source
# MAGIC FROM dns_resolutions d
# MAGIC JOIN ${catalog_name}.${gold_database}.network_activity n
# MAGIC   ON  n.src_endpoint.ip = d.querying_host
# MAGIC   AND n.time BETWEEN d.query_time AND d.query_time + INTERVAL 5 MINUTES
# MAGIC ORDER BY d.querying_host, d.query_time, n.time
