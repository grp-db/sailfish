-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Explore OCSF Tables — Day 1 Orientation
-- MAGIC
-- MAGIC Start here if you are new to DSL Lite / SAILFISH or are onboarding a new log source.
-- MAGIC These queries answer the first questions every analyst asks:
-- MAGIC
-- MAGIC - **What tables have data?** → Query 1
-- MAGIC - **Which log sources are flowing into each table?** → Query 2
-- MAGIC - **What does a raw event actually look like?** → Query 3
-- MAGIC - **What are the most common activity types and severities?** → Query 4
-- MAGIC - **How complete is my data? Are key fields populated?** → Query 5
-- MAGIC - **What is the time range of my data?** → Query 6
-- MAGIC
-- MAGIC Run these before writing any detection queries. If a table is empty or a key field
-- MAGIC has a high null rate, the pipeline needs attention before detections will work.

-- COMMAND ----------

-- ── Configuration ── update these values then run this cell ──────────────
SET catalog_name  = 'dsl_lite';  -- catalog containing your OCSF gold tables
SET gold_database = 'ocsf';  -- schema / database name

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Which Tables Have Data?
-- MAGIC
-- MAGIC Quick row count across all 23 OCSF gold tables. Zero-row tables either have no
-- MAGIC pipeline writing to them yet, or the pipeline is broken.

-- COMMAND ----------

SELECT ocsf_table, row_count, category FROM (
  SELECT 'authentication'           AS ocsf_table, COUNT(*) AS row_count, 'Identity & Access Management' AS category FROM ${catalog_name}.${gold_database}.authentication
  UNION ALL SELECT 'account_change',          COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.account_change
  UNION ALL SELECT 'authorize_session',       COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.authorize_session
  UNION ALL SELECT 'group_management',        COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.group_management
  UNION ALL SELECT 'entity_management',       COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.entity_management
  UNION ALL SELECT 'user_access',             COUNT(*), 'Identity & Access Management' FROM ${catalog_name}.${gold_database}.user_access
  UNION ALL SELECT 'network_activity',        COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.network_activity
  UNION ALL SELECT 'http_activity',           COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.http_activity
  UNION ALL SELECT 'dns_activity',            COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.dns_activity
  UNION ALL SELECT 'dhcp_activity',           COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.dhcp_activity
  UNION ALL SELECT 'ssh_activity',            COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.ssh_activity
  UNION ALL SELECT 'email_activity',          COUNT(*), 'Network Activity'             FROM ${catalog_name}.${gold_database}.email_activity
  UNION ALL SELECT 'detection_finding',       COUNT(*), 'Findings'                     FROM ${catalog_name}.${gold_database}.detection_finding
  UNION ALL SELECT 'vulnerability_finding',   COUNT(*), 'Findings'                     FROM ${catalog_name}.${gold_database}.vulnerability_finding
  UNION ALL SELECT 'data_security_finding',   COUNT(*), 'Findings'                     FROM ${catalog_name}.${gold_database}.data_security_finding
  UNION ALL SELECT 'file_activity',           COUNT(*), 'System Activity'              FROM ${catalog_name}.${gold_database}.file_activity
  UNION ALL SELECT 'process_activity',        COUNT(*), 'System Activity'              FROM ${catalog_name}.${gold_database}.process_activity
  UNION ALL SELECT 'script_activity',         COUNT(*), 'System Activity'              FROM ${catalog_name}.${gold_database}.script_activity
  UNION ALL SELECT 'scheduled_job_activity',  COUNT(*), 'System Activity'              FROM ${catalog_name}.${gold_database}.scheduled_job_activity
  UNION ALL SELECT 'kernel_extension_activity',COUNT(*), 'System Activity'             FROM ${catalog_name}.${gold_database}.kernel_extension_activity
  UNION ALL SELECT 'api_activity',            COUNT(*), 'Application Activity'         FROM ${catalog_name}.${gold_database}.api_activity
  UNION ALL SELECT 'datastore_activity',      COUNT(*), 'Application Activity'         FROM ${catalog_name}.${gold_database}.datastore_activity
  UNION ALL SELECT 'file_hosting_activity',   COUNT(*), 'Application Activity'         FROM ${catalog_name}.${gold_database}.file_hosting_activity
)
ORDER BY category, row_count DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Log Sources Flowing Into Each Table
-- MAGIC
-- MAGIC Shows every distinct `metadata.log_name` and `metadata.log_provider` combination
-- MAGIC per table — the clearest answer to "what is actually in here?"
-- MAGIC Run this for any table that has data in Query 1.

-- COMMAND ----------

SELECT 'authentication' AS ocsf_table, metadata.log_provider, metadata.log_name, metadata.reporter.name AS pipeline, COUNT(*) AS events, MIN(time) AS earliest, MAX(time) AS latest
FROM ${catalog_name}.${gold_database}.authentication GROUP BY 2,3,4
UNION ALL
SELECT 'network_activity',  metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
FROM ${catalog_name}.${gold_database}.network_activity GROUP BY 2,3,4
UNION ALL
SELECT 'dns_activity',      metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
FROM ${catalog_name}.${gold_database}.dns_activity GROUP BY 2,3,4
UNION ALL
SELECT 'http_activity',     metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
FROM ${catalog_name}.${gold_database}.http_activity GROUP BY 2,3,4
UNION ALL
SELECT 'detection_finding', metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
FROM ${catalog_name}.${gold_database}.detection_finding GROUP BY 2,3,4
UNION ALL
SELECT 'api_activity',      metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
FROM ${catalog_name}.${gold_database}.api_activity GROUP BY 2,3,4
UNION ALL
SELECT 'account_change',    metadata.log_provider, metadata.log_name, metadata.reporter.name, COUNT(*), MIN(time), MAX(time)
FROM ${catalog_name}.${gold_database}.account_change GROUP BY 2,3,4
ORDER BY events DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Sample Events — See What a Record Looks Like
-- MAGIC
-- MAGIC Pull 5 recent events from any table to inspect field values before writing queries.
-- MAGIC Swap the table name to explore others. Key fields to check:
-- MAGIC - Is `user.name` / `src_endpoint.ip` / `device.hostname` populated?
-- MAGIC - Does `metadata.log_name` match what you expect?
-- MAGIC - Is `raw_data` preserving the original event?

-- COMMAND ----------

SELECT
  time,
  metadata.log_provider,
  metadata.log_name,
  user.name          AS user_name,
  src_endpoint.ip    AS src_ip,
  status,
  severity,
  activity_name,
  is_mfa,
  logon_type_id,
  raw_data
FROM ${catalog_name}.${gold_database}.authentication
ORDER BY time DESC
LIMIT 5

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Activity Type and Severity Distribution
-- MAGIC
-- MAGIC Shows the breakdown of `activity_name` and `severity` per log source —
-- MAGIC tells you the mix of event types flowing in and whether severity is being mapped correctly.
-- MAGIC A table where every row has `severity = 'Unknown'` means severity isn't being normalized.

-- COMMAND ----------

SELECT
  metadata.log_name       AS log_source,
  activity_name,
  severity,
  severity_id,
  status,
  COUNT(*)                AS event_count,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY metadata.log_name), 1) AS pct_of_source
FROM ${catalog_name}.${gold_database}.authentication
GROUP BY metadata.log_name, activity_name, severity, severity_id, status
ORDER BY log_source, event_count DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Key Field Population Rate
-- MAGIC
-- MAGIC Measures what percentage of events have the most important query fields populated.
-- MAGIC Anything below ~80% on a critical field (user.name, src_endpoint.ip) means detections
-- MAGIC relying on that field will miss a significant portion of events.
-- MAGIC
-- MAGIC Run against any table by changing the field list to match its schema.

-- COMMAND ----------

SELECT
  metadata.log_name                                             AS log_source,
  COUNT(*)                                                      AS total_events,
  ROUND(100.0 * COUNT(user.name)             / COUNT(*), 1)    AS pct_user_name,
  ROUND(100.0 * COUNT(src_endpoint.ip)       / COUNT(*), 1)    AS pct_src_ip,
  ROUND(100.0 * COUNT(src_endpoint.location.country) / COUNT(*), 1) AS pct_geo_country,
  ROUND(100.0 * COUNT(status_id)             / COUNT(*), 1)    AS pct_status_id,
  ROUND(100.0 * COUNT(is_mfa)                / COUNT(*), 1)    AS pct_is_mfa,
  ROUND(100.0 * COUNT(logon_type_id)         / COUNT(*), 1)    AS pct_logon_type,
  ROUND(100.0 * COUNT(metadata.log_provider) / COUNT(*), 1)    AS pct_log_provider
FROM ${catalog_name}.${gold_database}.authentication
GROUP BY metadata.log_name
ORDER BY total_events DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Data Time Range and Freshness
-- MAGIC
-- MAGIC Shows the oldest and newest events per table and log source. Helps confirm:
-- MAGIC - How far back historical data goes (useful before running detection queries with long lookbacks)
-- MAGIC - Whether the pipeline is still running (latest event should be recent)
-- MAGIC - Clock skew issues (events in the far future or distant past)

-- COMMAND ----------

SELECT
  ocsf_table,
  log_provider,
  log_name,
  MIN(earliest)                                                                          AS oldest_event,
  MAX(latest)                                                                            AS newest_event,
  DATEDIFF(MAX(latest), MIN(earliest))                                                   AS days_of_history,
  ROUND((UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(MAX(latest))) / 60, 1)    AS mins_since_last_event,
  SUM(events)                                                                            AS total_events
FROM (
  SELECT 'authentication' AS ocsf_table, metadata.log_provider, metadata.log_name, MIN(time) AS earliest, MAX(time) AS latest, COUNT(*) AS events
  FROM ${catalog_name}.${gold_database}.authentication GROUP BY 2, 3
  UNION ALL
  SELECT 'network_activity',  metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.network_activity  GROUP BY 2, 3
  UNION ALL
  SELECT 'dns_activity',      metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.dns_activity      GROUP BY 2, 3
  UNION ALL
  SELECT 'http_activity',     metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.http_activity     GROUP BY 2, 3
  UNION ALL
  SELECT 'detection_finding', metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.detection_finding GROUP BY 2, 3
  UNION ALL
  SELECT 'api_activity',      metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.api_activity      GROUP BY 2, 3
  UNION ALL
  SELECT 'account_change',    metadata.log_provider, metadata.log_name, MIN(time), MAX(time), COUNT(*) FROM ${catalog_name}.${gold_database}.account_change    GROUP BY 2, 3
)
GROUP BY ocsf_table, log_provider, log_name
ORDER BY mins_since_last_event DESC
