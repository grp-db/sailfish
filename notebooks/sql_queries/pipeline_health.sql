-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Pipeline Health & Log Monitoring
-- MAGIC
-- MAGIC Operational monitoring queries for the DSL Lite / SAILFISH OCSF gold layer.
-- MAGIC These queries do not hunt for threats — they monitor the health of the data pipeline:
-- MAGIC ingestion lag, volume trends, field completeness, and source coverage.
-- MAGIC
-- MAGIC **Run these queries when:**
-- MAGIC - Validating a new log source is flowing correctly end-to-end
-- MAGIC - Investigating why a detection query returned no results
-- MAGIC - Checking ingestion SLAs (e.g. data must arrive within 15 minutes of event time)
-- MAGIC - Reviewing field population rates after a silver parser change
-- MAGIC
-- MAGIC **Key metadata fields used across all tables:**
-- MAGIC - `metadata.log_name` — source log stream identifier
-- MAGIC - `metadata.log_provider` — vendor name
-- MAGIC - `metadata.reporter.name` — DSL Lite pipeline / SDP graph name
-- MAGIC - `metadata.processed_time` — when DSL Lite wrote the gold record
-- MAGIC - `time` — original event time

-- COMMAND ----------

-- ── Configuration ── update these values then run this cell ──────────────
SET catalog_name          = 'dsl_lite';  -- catalog containing your OCSF gold tables
SET gold_database         = 'ocsf';  -- schema / database name
SET lookback_hours        = '24';  -- lookback window in hours
SET lag_threshold_minutes = '30';  -- ingestion lag alert threshold in minutes

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Ingestion Lag by Table and Log Source
-- MAGIC
-- MAGIC Measures the gap between event time (`time`) and pipeline processing time
-- MAGIC (`metadata.processed_time`). High lag means events are arriving late — indicating
-- MAGIC upstream collection delays, parser slowdowns, or Autoloader backlog.

-- COMMAND ----------

WITH tables AS (
  SELECT 'authentication'      AS tbl UNION ALL
  SELECT 'network_activity'         UNION ALL
  SELECT 'dns_activity'             UNION ALL
  SELECT 'http_activity'            UNION ALL
  SELECT 'detection_finding'        UNION ALL
  SELECT 'api_activity'             UNION ALL
  SELECT 'account_change'           UNION ALL
  SELECT 'file_hosting_activity'
),
lag_auth AS (
  SELECT 'authentication' AS tbl, metadata.log_name, metadata.log_provider,
    ROUND(AVG((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60), 1) AS avg_lag_mins,
    ROUND(PERCENTILE_APPROX((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60, 0.95), 1) AS p95_lag_mins,
    MAX(time) AS latest_event, COUNT(*) AS event_count
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND metadata.processed_time IS NOT NULL
  GROUP BY metadata.log_name, metadata.log_provider
),
lag_net AS (
  SELECT 'network_activity', metadata.log_name, metadata.log_provider,
    ROUND(AVG((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60), 1),
    ROUND(PERCENTILE_APPROX((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60, 0.95), 1),
    MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.network_activity
  WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND metadata.processed_time IS NOT NULL
  GROUP BY metadata.log_name, metadata.log_provider
),
lag_dns AS (
  SELECT 'dns_activity', metadata.log_name, metadata.log_provider,
    ROUND(AVG((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60), 1),
    ROUND(PERCENTILE_APPROX((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60, 0.95), 1),
    MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.dns_activity
  WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND metadata.processed_time IS NOT NULL
  GROUP BY metadata.log_name, metadata.log_provider
),
lag_detect AS (
  SELECT 'detection_finding', metadata.log_name, metadata.log_provider,
    ROUND(AVG((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60), 1),
    ROUND(PERCENTILE_APPROX((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60, 0.95), 1),
    MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.detection_finding
  WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND metadata.processed_time IS NOT NULL
  GROUP BY metadata.log_name, metadata.log_provider
)
SELECT * FROM lag_auth
UNION ALL SELECT * FROM lag_net
UNION ALL SELECT * FROM lag_dns
UNION ALL SELECT * FROM lag_detect
ORDER BY avg_lag_mins DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Event Volume by Table — Hourly Trend
-- MAGIC
-- MAGIC Tracks event ingestion volume per table over time. A sudden drop to zero for a source
-- MAGIC means the pipeline has stopped (collection failure, parser error, or upstream outage).
-- MAGIC A sudden spike may indicate a log flood, a new source misconfiguration, or an attack.

-- COMMAND ----------

SELECT DATE_TRUNC('hour', time) AS hour, 'authentication'     AS ocsf_table, metadata.log_name, COUNT(*) AS events
FROM ${catalog_name}.${gold_database}.authentication
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY 1, 3
UNION ALL
SELECT DATE_TRUNC('hour', time), 'network_activity',          metadata.log_name, COUNT(*)
FROM ${catalog_name}.${gold_database}.network_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY 1, 3
UNION ALL
SELECT DATE_TRUNC('hour', time), 'dns_activity',              metadata.log_name, COUNT(*)
FROM ${catalog_name}.${gold_database}.dns_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY 1, 3
UNION ALL
SELECT DATE_TRUNC('hour', time), 'http_activity',             metadata.log_name, COUNT(*)
FROM ${catalog_name}.${gold_database}.http_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY 1, 3
UNION ALL
SELECT DATE_TRUNC('hour', time), 'detection_finding',         metadata.log_name, COUNT(*)
FROM ${catalog_name}.${gold_database}.detection_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY 1, 3
UNION ALL
SELECT DATE_TRUNC('hour', time), 'api_activity',              metadata.log_name, COUNT(*)
FROM ${catalog_name}.${gold_database}.api_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY 1, 3
UNION ALL
SELECT DATE_TRUNC('hour', time), 'account_change',            metadata.log_name, COUNT(*)
FROM ${catalog_name}.${gold_database}.account_change
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY 1, 3
ORDER BY hour ASC, ocsf_table, log_name

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Key Field Null Rate by Table
-- MAGIC
-- MAGIC Measures how completely the most important query fields are populated.
-- MAGIC High null rates on `user.name`, `src_endpoint.ip`, or `device.hostname` indicate
-- MAGIC a silver parser is not mapping those fields — detections relying on them will miss events.

-- COMMAND ----------

SELECT
  'authentication'                                                      AS ocsf_table,
  metadata.log_name                                                     AS log_source,
  COUNT(*)                                                              AS total_events,
  ROUND(100.0 * COUNT(user.name)        / COUNT(*), 1)                 AS pct_user_name,
  ROUND(100.0 * COUNT(src_endpoint.ip)  / COUNT(*), 1)                 AS pct_src_ip,
  ROUND(100.0 * COUNT(status_id)        / COUNT(*), 1)                 AS pct_status_id,
  ROUND(100.0 * COUNT(is_mfa)           / COUNT(*), 1)                 AS pct_is_mfa,
  ROUND(100.0 * COUNT(metadata.log_provider) / COUNT(*), 1)            AS pct_log_provider
FROM ${catalog_name}.${gold_database}.authentication
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY metadata.log_name

UNION ALL

SELECT
  'detection_finding',
  metadata.log_name,
  COUNT(*),
  ROUND(100.0 * COUNT(finding_info.title)   / COUNT(*), 1),
  ROUND(100.0 * COUNT(device.hostname)      / COUNT(*), 1),
  ROUND(100.0 * COUNT(severity_id)          / COUNT(*), 1),
  ROUND(100.0 * COUNT(disposition_id)       / COUNT(*), 1),
  ROUND(100.0 * COUNT(metadata.log_provider) / COUNT(*), 1)
FROM ${catalog_name}.${gold_database}.detection_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY metadata.log_name

UNION ALL

SELECT
  'dns_activity',
  metadata.log_name,
  COUNT(*),
  ROUND(100.0 * COUNT(query.hostname)       / COUNT(*), 1),
  ROUND(100.0 * COUNT(src_endpoint.ip)      / COUNT(*), 1),
  ROUND(100.0 * COUNT(rcode_id)             / COUNT(*), 1),
  ROUND(100.0 * COUNT(dst_endpoint.ip)      / COUNT(*), 1),
  ROUND(100.0 * COUNT(metadata.log_provider) / COUNT(*), 1)
FROM ${catalog_name}.${gold_database}.dns_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY metadata.log_name

ORDER BY ocsf_table, log_source

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Log Sources — Last Seen and Gap Detection
-- MAGIC
-- MAGIC Lists every distinct log source across all tables with the most recent event time.
-- MAGIC Any source with `mins_since_last_event` above your SLA threshold needs investigation.

-- COMMAND ----------

SELECT
  ocsf_table,
  log_provider,
  log_name,
  MAX(latest_event)                                                              AS latest_event,
  ROUND((UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(MAX(latest_event))) / 60, 1) AS mins_since_last_event,
  SUM(event_count)                                                               AS total_events
FROM (
  SELECT 'authentication' AS ocsf_table, metadata.log_provider, metadata.log_name, MAX(time) AS latest_event, COUNT(*) AS event_count
  FROM ${catalog_name}.${gold_database}.authentication GROUP BY metadata.log_provider, metadata.log_name
  UNION ALL
  SELECT 'network_activity',   metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.network_activity GROUP BY metadata.log_provider, metadata.log_name
  UNION ALL
  SELECT 'dns_activity',       metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.dns_activity GROUP BY metadata.log_provider, metadata.log_name
  UNION ALL
  SELECT 'http_activity',      metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.http_activity GROUP BY metadata.log_provider, metadata.log_name
  UNION ALL
  SELECT 'detection_finding',  metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.detection_finding GROUP BY metadata.log_provider, metadata.log_name
  UNION ALL
  SELECT 'api_activity',       metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.api_activity GROUP BY metadata.log_provider, metadata.log_name
  UNION ALL
  SELECT 'account_change',     metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.account_change GROUP BY metadata.log_provider, metadata.log_name
  UNION ALL
  SELECT 'file_hosting_activity', metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
  FROM ${catalog_name}.${gold_database}.file_hosting_activity GROUP BY metadata.log_provider, metadata.log_name
) src
GROUP BY ocsf_table, log_provider, log_name
ORDER BY mins_since_last_event DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Pipeline Reporter Coverage
-- MAGIC
-- MAGIC Shows which DSL Lite SDP pipeline names (`metadata.reporter.name`) are writing to each
-- MAGIC table. Helps verify that every expected pipeline is active and hasn't silently stopped.

-- COMMAND ----------

SELECT
  'authentication'                       AS ocsf_table,
  metadata.reporter.name                 AS pipeline_name,
  metadata.log_name                      AS log_source,
  COUNT(*)                               AS event_count,
  MAX(time)                              AS latest_event
FROM ${catalog_name}.${gold_database}.authentication
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY metadata.reporter.name, metadata.log_name
UNION ALL
SELECT 'detection_finding', metadata.reporter.name, metadata.log_name, COUNT(*), MAX(time)
FROM ${catalog_name}.${gold_database}.detection_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY metadata.reporter.name, metadata.log_name
UNION ALL
SELECT 'api_activity', metadata.reporter.name, metadata.log_name, COUNT(*), MAX(time)
FROM ${catalog_name}.${gold_database}.api_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY metadata.reporter.name, metadata.log_name
UNION ALL
SELECT 'network_activity', metadata.reporter.name, metadata.log_name, COUNT(*), MAX(time)
FROM ${catalog_name}.${gold_database}.network_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
GROUP BY metadata.reporter.name, metadata.log_name
ORDER BY latest_event DESC
