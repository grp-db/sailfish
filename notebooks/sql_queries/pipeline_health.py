# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline Health & Log Monitoring
# MAGIC
# MAGIC Operational monitoring queries for the DSL Lite / SAILFISH OCSF gold layer.
# MAGIC These queries do not hunt for threats — they monitor the health of the data pipeline:
# MAGIC ingestion lag, volume trends, field completeness, and source coverage.
# MAGIC
# MAGIC **Run these queries when:**
# MAGIC - Validating a new log source is flowing correctly end-to-end
# MAGIC - Investigating why a detection query returned no results
# MAGIC - Checking ingestion SLAs (e.g. data must arrive within 15 minutes of event time)
# MAGIC - Reviewing field population rates after a silver parser change
# MAGIC
# MAGIC **Key metadata fields used across all tables:**
# MAGIC - `metadata.log_name` — source log stream identifier
# MAGIC - `metadata.log_provider` — vendor name
# MAGIC - `metadata.reporter.name` — DSL Lite pipeline / SDP graph name
# MAGIC - `metadata.processed_time` — when DSL Lite wrote the gold record
# MAGIC - `time` — original event time

# COMMAND ----------

dbutils.widgets.text("catalog_name",   "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database",  "ocsf",     "Gold Database")
dbutils.widgets.text("lookback_hours", "24",       "Lookback Window (hours)")
dbutils.widgets.text("lag_threshold_minutes", "30", "Ingestion Lag Alert Threshold (minutes)")

# SQL Warehouse compatibility — bridge widget values into Spark conf
# so ${widget_name} substitution works in %sql cells on both clusters
# and SQL warehouses.
try:
    spark.conf.set("catalog_name", dbutils.widgets.get("catalog_name"))
    spark.conf.set("gold_database", dbutils.widgets.get("gold_database"))
    spark.conf.set("lookback_hours", dbutils.widgets.get("lookback_hours"))
    spark.conf.set("lag_threshold_minutes", dbutils.widgets.get("lag_threshold_minutes"))
except Exception:
    spark.conf.set("catalog_name", "dsl_lite")
    spark.conf.set("gold_database", "ocsf")
    spark.conf.set("lookback_hours", "24")
    spark.conf.set("lag_threshold_minutes", "30")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Ingestion Lag by Table and Log Source
# MAGIC
# MAGIC Measures the gap between event time (`time`) and pipeline processing time
# MAGIC (`metadata.processed_time`). High lag means events are arriving late — indicating
# MAGIC upstream collection delays, parser slowdowns, or Autoloader backlog.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH tables AS (
# MAGIC   SELECT 'authentication'      AS tbl UNION ALL
# MAGIC   SELECT 'network_activity'         UNION ALL
# MAGIC   SELECT 'dns_activity'             UNION ALL
# MAGIC   SELECT 'http_activity'            UNION ALL
# MAGIC   SELECT 'detection_finding'        UNION ALL
# MAGIC   SELECT 'api_activity'             UNION ALL
# MAGIC   SELECT 'account_change'           UNION ALL
# MAGIC   SELECT 'file_hosting_activity'
# MAGIC ),
# MAGIC lag_auth AS (
# MAGIC   SELECT 'authentication' AS tbl, metadata.log_name, metadata.log_provider,
# MAGIC     ROUND(AVG((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60), 1) AS avg_lag_mins,
# MAGIC     ROUND(PERCENTILE_APPROX((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60, 0.95), 1) AS p95_lag_mins,
# MAGIC     MAX(time) AS latest_event, COUNT(*) AS event_count
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND metadata.processed_time IS NOT NULL
# MAGIC   GROUP BY metadata.log_name, metadata.log_provider
# MAGIC ),
# MAGIC lag_net AS (
# MAGIC   SELECT 'network_activity', metadata.log_name, metadata.log_provider,
# MAGIC     ROUND(AVG((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60), 1),
# MAGIC     ROUND(PERCENTILE_APPROX((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60, 0.95), 1),
# MAGIC     MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.network_activity
# MAGIC   WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND metadata.processed_time IS NOT NULL
# MAGIC   GROUP BY metadata.log_name, metadata.log_provider
# MAGIC ),
# MAGIC lag_dns AS (
# MAGIC   SELECT 'dns_activity', metadata.log_name, metadata.log_provider,
# MAGIC     ROUND(AVG((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60), 1),
# MAGIC     ROUND(PERCENTILE_APPROX((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60, 0.95), 1),
# MAGIC     MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.dns_activity
# MAGIC   WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND metadata.processed_time IS NOT NULL
# MAGIC   GROUP BY metadata.log_name, metadata.log_provider
# MAGIC ),
# MAGIC lag_detect AS (
# MAGIC   SELECT 'detection_finding', metadata.log_name, metadata.log_provider,
# MAGIC     ROUND(AVG((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60), 1),
# MAGIC     ROUND(PERCENTILE_APPROX((UNIX_TIMESTAMP(metadata.processed_time) - UNIX_TIMESTAMP(time)) / 60, 0.95), 1),
# MAGIC     MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC   WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND metadata.processed_time IS NOT NULL
# MAGIC   GROUP BY metadata.log_name, metadata.log_provider
# MAGIC )
# MAGIC SELECT * FROM lag_auth
# MAGIC UNION ALL SELECT * FROM lag_net
# MAGIC UNION ALL SELECT * FROM lag_dns
# MAGIC UNION ALL SELECT * FROM lag_detect
# MAGIC ORDER BY avg_lag_mins DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Event Volume by Table — Hourly Trend
# MAGIC
# MAGIC Tracks event ingestion volume per table over time. A sudden drop to zero for a source
# MAGIC means the pipeline has stopped (collection failure, parser error, or upstream outage).
# MAGIC A sudden spike may indicate a log flood, a new source misconfiguration, or an attack.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DATE_TRUNC('hour', time) AS hour, 'authentication'     AS ocsf_table, metadata.log_name, COUNT(*) AS events
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY 1, 3
# MAGIC UNION ALL
# MAGIC SELECT DATE_TRUNC('hour', time), 'network_activity',          metadata.log_name, COUNT(*)
# MAGIC FROM ${catalog_name}.${gold_database}.network_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY 1, 3
# MAGIC UNION ALL
# MAGIC SELECT DATE_TRUNC('hour', time), 'dns_activity',              metadata.log_name, COUNT(*)
# MAGIC FROM ${catalog_name}.${gold_database}.dns_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY 1, 3
# MAGIC UNION ALL
# MAGIC SELECT DATE_TRUNC('hour', time), 'http_activity',             metadata.log_name, COUNT(*)
# MAGIC FROM ${catalog_name}.${gold_database}.http_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY 1, 3
# MAGIC UNION ALL
# MAGIC SELECT DATE_TRUNC('hour', time), 'detection_finding',         metadata.log_name, COUNT(*)
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY 1, 3
# MAGIC UNION ALL
# MAGIC SELECT DATE_TRUNC('hour', time), 'api_activity',              metadata.log_name, COUNT(*)
# MAGIC FROM ${catalog_name}.${gold_database}.api_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY 1, 3
# MAGIC UNION ALL
# MAGIC SELECT DATE_TRUNC('hour', time), 'account_change',            metadata.log_name, COUNT(*)
# MAGIC FROM ${catalog_name}.${gold_database}.account_change
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY 1, 3
# MAGIC ORDER BY hour ASC, ocsf_table, log_name

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Key Field Null Rate by Table
# MAGIC
# MAGIC Measures how completely the most important query fields are populated.
# MAGIC High null rates on `user.name`, `src_endpoint.ip`, or `device.hostname` indicate
# MAGIC a silver parser is not mapping those fields — detections relying on them will miss events.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'authentication'                                                      AS ocsf_table,
# MAGIC   metadata.log_name                                                     AS log_source,
# MAGIC   COUNT(*)                                                              AS total_events,
# MAGIC   ROUND(100.0 * COUNT(user.name)        / COUNT(*), 1)                 AS pct_user_name,
# MAGIC   ROUND(100.0 * COUNT(src_endpoint.ip)  / COUNT(*), 1)                 AS pct_src_ip,
# MAGIC   ROUND(100.0 * COUNT(status_id)        / COUNT(*), 1)                 AS pct_status_id,
# MAGIC   ROUND(100.0 * COUNT(is_mfa)           / COUNT(*), 1)                 AS pct_is_mfa,
# MAGIC   ROUND(100.0 * COUNT(metadata.log_provider) / COUNT(*), 1)            AS pct_log_provider
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.log_name
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'detection_finding',
# MAGIC   metadata.log_name,
# MAGIC   COUNT(*),
# MAGIC   ROUND(100.0 * COUNT(finding_info.title)   / COUNT(*), 1),
# MAGIC   ROUND(100.0 * COUNT(device.hostname)      / COUNT(*), 1),
# MAGIC   ROUND(100.0 * COUNT(severity_id)          / COUNT(*), 1),
# MAGIC   ROUND(100.0 * COUNT(disposition_id)       / COUNT(*), 1),
# MAGIC   ROUND(100.0 * COUNT(metadata.log_provider) / COUNT(*), 1)
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.log_name
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   'dns_activity',
# MAGIC   metadata.log_name,
# MAGIC   COUNT(*),
# MAGIC   ROUND(100.0 * COUNT(query.hostname)       / COUNT(*), 1),
# MAGIC   ROUND(100.0 * COUNT(src_endpoint.ip)      / COUNT(*), 1),
# MAGIC   ROUND(100.0 * COUNT(rcode_id)             / COUNT(*), 1),
# MAGIC   ROUND(100.0 * COUNT(dst_endpoint.ip)      / COUNT(*), 1),
# MAGIC   ROUND(100.0 * COUNT(metadata.log_provider) / COUNT(*), 1)
# MAGIC FROM ${catalog_name}.${gold_database}.dns_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.log_name
# MAGIC
# MAGIC ORDER BY ocsf_table, log_source

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Log Sources — Last Seen and Gap Detection
# MAGIC
# MAGIC Lists every distinct log source across all tables with the most recent event time.
# MAGIC Any source with `mins_since_last_event` above your SLA threshold needs investigation.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   ocsf_table,
# MAGIC   log_provider,
# MAGIC   log_name,
# MAGIC   MAX(latest_event)                                                              AS latest_event,
# MAGIC   ROUND((UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(MAX(latest_event))) / 60, 1) AS mins_since_last_event,
# MAGIC   SUM(event_count)                                                               AS total_events
# MAGIC FROM (
# MAGIC   SELECT 'authentication' AS ocsf_table, metadata.log_provider, metadata.log_name, MAX(time) AS latest_event, COUNT(*) AS event_count
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication GROUP BY metadata.log_provider, metadata.log_name
# MAGIC   UNION ALL
# MAGIC   SELECT 'network_activity',   metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.network_activity GROUP BY metadata.log_provider, metadata.log_name
# MAGIC   UNION ALL
# MAGIC   SELECT 'dns_activity',       metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.dns_activity GROUP BY metadata.log_provider, metadata.log_name
# MAGIC   UNION ALL
# MAGIC   SELECT 'http_activity',      metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.http_activity GROUP BY metadata.log_provider, metadata.log_name
# MAGIC   UNION ALL
# MAGIC   SELECT 'detection_finding',  metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.detection_finding GROUP BY metadata.log_provider, metadata.log_name
# MAGIC   UNION ALL
# MAGIC   SELECT 'api_activity',       metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.api_activity GROUP BY metadata.log_provider, metadata.log_name
# MAGIC   UNION ALL
# MAGIC   SELECT 'account_change',     metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.account_change GROUP BY metadata.log_provider, metadata.log_name
# MAGIC   UNION ALL
# MAGIC   SELECT 'file_hosting_activity', metadata.log_provider, metadata.log_name, MAX(time), COUNT(*)
# MAGIC   FROM ${catalog_name}.${gold_database}.file_hosting_activity GROUP BY metadata.log_provider, metadata.log_name
# MAGIC ) src
# MAGIC GROUP BY ocsf_table, log_provider, log_name
# MAGIC ORDER BY mins_since_last_event DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Pipeline Reporter Coverage
# MAGIC
# MAGIC Shows which DSL Lite SDP pipeline names (`metadata.reporter.name`) are writing to each
# MAGIC table. Helps verify that every expected pipeline is active and hasn't silently stopped.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'authentication'                       AS ocsf_table,
# MAGIC   metadata.reporter.name                 AS pipeline_name,
# MAGIC   metadata.log_name                      AS log_source,
# MAGIC   COUNT(*)                               AS event_count,
# MAGIC   MAX(time)                              AS latest_event
# MAGIC FROM ${catalog_name}.${gold_database}.authentication
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.reporter.name, metadata.log_name
# MAGIC UNION ALL
# MAGIC SELECT 'detection_finding', metadata.reporter.name, metadata.log_name, COUNT(*), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.reporter.name, metadata.log_name
# MAGIC UNION ALL
# MAGIC SELECT 'api_activity', metadata.reporter.name, metadata.log_name, COUNT(*), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.api_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.reporter.name, metadata.log_name
# MAGIC UNION ALL
# MAGIC SELECT 'network_activity', metadata.reporter.name, metadata.log_name, COUNT(*), MAX(time)
# MAGIC FROM ${catalog_name}.${gold_database}.network_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.reporter.name, metadata.log_name
# MAGIC ORDER BY latest_event DESC
