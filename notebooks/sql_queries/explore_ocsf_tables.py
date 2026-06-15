# Databricks notebook source
# MAGIC %md
# MAGIC # Explore OCSF Tables — Day 1 Orientation
# MAGIC
# MAGIC Start here if you are new to DSL Lite / SAILFISH or are onboarding a new log source.
# MAGIC These queries answer the first questions every analyst asks:
# MAGIC
# MAGIC - **What tables have data?** → Query 1
# MAGIC - **Which log sources are flowing into each table?** → Query 2
# MAGIC - **What does a raw event actually look like?** → Query 3
# MAGIC - **What are the most common activity types and severities?** → Query 4
# MAGIC - **How complete is my data? Are key fields populated?** → Query 5
# MAGIC - **What is the time range of my data?** → Query 6
# MAGIC
# MAGIC Run these before writing any detection queries. If a table is empty or a key field
# MAGIC has a high null rate, the pipeline needs attention before detections will work.

# COMMAND ----------

dbutils.widgets.text("catalog_name",  "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database", "ocsf",     "Gold Database")

# SQL Warehouse compatibility — bridge widget values into Spark conf
# so ${widget_name} substitution works in %sql cells on both clusters
# and SQL warehouses.
try:
    spark.conf.set("catalog_name", dbutils.widgets.get("catalog_name"))
    spark.conf.set("gold_database", dbutils.widgets.get("gold_database"))
except Exception:
    spark.conf.set("catalog_name", "dsl_lite")
    spark.conf.set("gold_database", "ocsf")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Which Tables Have Data?
# MAGIC
# MAGIC Quick row count across all 23 OCSF gold tables. Zero-row tables either have no
# MAGIC pipeline writing to them yet, or the pipeline is broken.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ocsf_table, row_count, category FROM (
# MAGIC   SELECT 'authentication'           AS ocsf_table, COUNT(*) AS row_count, 'Identity & Access Management' AS category FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   UNION ALL SELECT 'account_change',          COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.account_change
# MAGIC   UNION ALL SELECT 'authorize_session',       COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.authorize_session
# MAGIC   UNION ALL SELECT 'group_management',        COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.group_management
# MAGIC   UNION ALL SELECT 'entity_management',       COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.entity_management
# MAGIC   UNION ALL SELECT 'user_access',             COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.user_access
# MAGIC   UNION ALL SELECT 'network_activity',        COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.network_activity
# MAGIC   UNION ALL SELECT 'http_activity',           COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.http_activity
# MAGIC   UNION ALL SELECT 'dns_activity',            COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.dns_activity
# MAGIC   UNION ALL SELECT 'dhcp_activity',           COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.dhcp_activity
# MAGIC   UNION ALL SELECT 'ssh_activity',            COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.ssh_activity
# MAGIC   UNION ALL SELECT 'email_activity',          COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.email_activity
# MAGIC   UNION ALL SELECT 'detection_finding',       COUNT(*), 'Findings'                     FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC   UNION ALL SELECT 'vulnerability_finding',   COUNT(*), 'Findings'                     FROM ${catalog_name}.${gold_database}.vulnerability_finding
# MAGIC   UNION ALL SELECT 'data_security_finding',   COUNT(*), 'Findings'                     FROM ${catalog_name}.${gold_database}.data_security_finding
# MAGIC   UNION ALL SELECT 'file_activity',           COUNT(*), 'System Activity'              FROM ${catalog_name}.${gold_database}.file_activity
# MAGIC   UNION ALL SELECT 'process_activity',        COUNT(*), 'System Activity'              FROM ${catalog_name}.${gold_database}.process_activity
# MAGIC   UNION ALL SELECT 'script_activity',         COUNT(*), 'System Activity'              FROM ${catalog_name}.${gold_database}.script_activity
# MAGIC   UNION ALL SELECT 'scheduled_job_activity',  COUNT(*), 'System Activity'              FROM ${catalog_name}.${gold_database}.scheduled_job_activity
# MAGIC   UNION ALL SELECT 'kernel_extension_activity',COUNT(*), 'System Activity'             FROM ${catalog_name}.${gold_database}.kernel_extension_activity
# MAGIC   UNION ALL SELECT 'api_activity',            COUNT(*), 'Application Activity'         FROM ${catalog_name}.${gold_database}.api_activity
# MAGIC   UNION ALL SELECT 'datastore_activity',      COUNT(*), 'Application Activity'         FROM ${catalog_name}.${gold_database}.datastore_activity
# MAGIC   UNION ALL SELECT 'file_hosting_activity',   COUNT(*), 'Application Activity'         FROM ${catalog_name}.${gold_database}.file_hosting_activity
# MAGIC )
# MAGIC ORDER BY category, row_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Log Sources Flowing Into Each Table
# MAGIC
# MAGIC Shows every distinct `metadata.log_name` and `metadata.log_provider` combination
# MAGIC per table — the clearest answer to "what is actually in here?"
# MAGIC Run this for any table that has data in Query 1.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'authentication' AS ocsf_table, metadata.log_provider, metadata.log_name, metadata.reporter.name AS pipeline, COUNT(*) AS events, MIN(time) AS earliest, MAX(time) AS latest
# MAGIC FROM ${catalog_name}.${gold_database}.authentication GROUP BY 2,3,4
# MAGIC UNION ALL
# MAGIC SELECT 'network_activity',  metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.network_activity GROUP BY 2,3,4
# MAGIC UNION ALL
# MAGIC SELECT 'dns_activity',      metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.dns_activity GROUP BY 2,3,4
# MAGIC UNION ALL
# MAGIC SELECT 'http_activity',     metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.http_activity GROUP BY 2,3,4
# MAGIC UNION ALL
# MAGIC SELECT 'detection_finding', metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding GROUP BY 2,3,4
# MAGIC UNION ALL
# MAGIC SELECT 'api_activity',      metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.api_activity GROUP BY 2,3,4
# MAGIC UNION ALL
# MAGIC SELECT 'account_change',    metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.account_change GROUP BY 2,3,4
# MAGIC ORDER BY events DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Sample Events — See What a Record Looks Like
# MAGIC
# MAGIC Pull 5 recent events from any table to inspect field values before writing queries.
# MAGIC Swap the table name to explore others. Key fields to check:
# MAGIC - Is `user.name` / `src_endpoint.ip` / `device.hostname` populated?
# MAGIC - Does `metadata.log_name` match what you expect?
# MAGIC - Is `raw_data` preserving the original event?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   metadata.log_provider,
# MAGIC   metadata.log_name,
# MAGIC   user.name          AS user_name,
# MAGIC   src_endpoint.ip    AS src_ip,
# MAGIC   status,
# MAGIC   severity,
# MAGIC   activity_name,
# MAGIC   is_mfa,
# MAGIC   logon_type_id,
# MAGIC   raw_data
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC ORDER BY time DESC
# MAGIC LIMIT 5

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Activity Type and Severity Distribution
# MAGIC
# MAGIC Shows the breakdown of `activity_name` and `severity` per log source —
# MAGIC tells you the mix of event types flowing in and whether severity is being mapped correctly.
# MAGIC A table where every row has `severity = 'Unknown'` means severity isn't being normalized.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   metadata.log_name       AS log_source,
# MAGIC   activity_name,
# MAGIC   severity,
# MAGIC   severity_id,
# MAGIC   status,
# MAGIC   COUNT(*)                AS event_count,
# MAGIC   ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY metadata.log_name), 1) AS pct_of_source
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC GROUP BY metadata.log_name, activity_name, severity, severity_id, status
# MAGIC ORDER BY log_source, event_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Key Field Population Rate
# MAGIC
# MAGIC Measures what percentage of events have the most important query fields populated.
# MAGIC Anything below ~80% on a critical field (user.name, src_endpoint.ip) means detections
# MAGIC relying on that field will miss a significant portion of events.
# MAGIC
# MAGIC Run against any table by changing the field list to match its schema.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   metadata.log_name                                             AS log_source,
# MAGIC   COUNT(*)                                                      AS total_events,
# MAGIC   ROUND(100.0 * COUNT(user.name)             / COUNT(*), 1)    AS pct_user_name,
# MAGIC   ROUND(100.0 * COUNT(src_endpoint.ip)       / COUNT(*), 1)    AS pct_src_ip,
# MAGIC   ROUND(100.0 * COUNT(src_endpoint.location.country) / COUNT(*), 1) AS pct_geo_country,
# MAGIC   ROUND(100.0 * COUNT(status_id)             / COUNT(*), 1)    AS pct_status_id,
# MAGIC   ROUND(100.0 * COUNT(is_mfa)                / COUNT(*), 1)    AS pct_is_mfa,
# MAGIC   ROUND(100.0 * COUNT(logon_type_id)         / COUNT(*), 1)    AS pct_logon_type,
# MAGIC   ROUND(100.0 * COUNT(metadata.log_provider) / COUNT(*), 1)    AS pct_log_provider
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC GROUP BY metadata.log_name
# MAGIC ORDER BY total_events DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Data Time Range and Freshness
# MAGIC
# MAGIC Shows the oldest and newest events per table and log source. Helps confirm:
# MAGIC - How far back historical data goes (useful before running detection queries with long lookbacks)
# MAGIC - Whether the pipeline is still running (latest event should be recent)
# MAGIC - Clock skew issues (events in the far future or distant past)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   ocsf_table,
# MAGIC   log_provider,
# MAGIC   log_name,
# MAGIC   MIN(earliest)                                                                          AS oldest_event,
# MAGIC   MAX(latest)                                                                            AS newest_event,
# MAGIC   DATEDIFF(MAX(latest), MIN(earliest))                                                   AS days_of_history,
# MAGIC   ROUND((UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(MAX(latest))) / 60, 1)    AS mins_since_last_event,
# MAGIC   SUM(events)                                                                            AS total_events
# MAGIC FROM (
# MAGIC   SELECT 'authentication' AS ocsf_table, metadata.log_provider, metadata.log_name, MIN(time) AS earliest, MAX(time) AS latest, COUNT(*) AS events
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication GROUP BY 2, 3
# MAGIC   UNION ALL
# MAGIC   SELECT 'network_activity',  metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.network_activity  GROUP BY 2, 3
# MAGIC   UNION ALL
# MAGIC   SELECT 'dns_activity',      metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.dns_activity      GROUP BY 2, 3
# MAGIC   UNION ALL
# MAGIC   SELECT 'http_activity',     metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.http_activity     GROUP BY 2, 3
# MAGIC   UNION ALL
# MAGIC   SELECT 'detection_finding', metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.detection_finding GROUP BY 2, 3
# MAGIC   UNION ALL
# MAGIC   SELECT 'api_activity',      metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.api_activity      GROUP BY 2, 3
# MAGIC   UNION ALL
# MAGIC   SELECT 'account_change',    metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.account_change    GROUP BY 2, 3
# MAGIC )
# MAGIC GROUP BY ocsf_table, log_provider, log_name
# MAGIC ORDER BY mins_since_last_event DESC
