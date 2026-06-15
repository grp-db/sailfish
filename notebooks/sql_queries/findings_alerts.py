# Databricks notebook source
# MAGIC %md
# MAGIC # Findings Alerts
# MAGIC
# MAGIC Alert-ready queries for the OCSF Findings tables. Designed to run as
# MAGIC **Databricks SQL Alerts** on a short schedule (5–15 minutes).
# MAGIC
# MAGIC ## How to set up a SQL Alert
# MAGIC 1. Open the query in Databricks SQL
# MAGIC 2. Click **Schedule** → set interval (e.g. every 5 minutes)
# MAGIC 3. Click **Add Alert** → condition: `count > 0`
# MAGIC 4. Add notification destination (email, Slack, PagerDuty webhook)
# MAGIC
# MAGIC Each query returns **only new findings** created in the last interval window
# MAGIC so the alert fires only when something actionable arrives.
# MAGIC
# MAGIC **Tables:** `detection_finding`, `vulnerability_finding`, `data_security_finding`

# COMMAND ----------

dbutils.widgets.text("catalog_name",      "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database",     "ocsf",     "Gold Database")
dbutils.widgets.text("interval_minutes",  "10",       "Lookback Interval (minutes) — match your alert schedule")
dbutils.widgets.text("min_severity_id",   "4",        "Minimum Severity ID (4=High, 5=Critical)")

# SQL Warehouse compatibility — bridge widget values into Spark conf
# so ${widget_name} substitution works in %sql cells on both clusters
# and SQL warehouses.
try:
    spark.conf.set("catalog_name", dbutils.widgets.get("catalog_name"))
    spark.conf.set("gold_database", dbutils.widgets.get("gold_database"))
    spark.conf.set("interval_minutes", dbutils.widgets.get("interval_minutes"))
    spark.conf.set("min_severity_id", dbutils.widgets.get("min_severity_id"))
except Exception:
    spark.conf.set("catalog_name", "dsl_lite")
    spark.conf.set("gold_database", "ocsf")
    spark.conf.set("interval_minutes", "10")
    spark.conf.set("min_severity_id", "4")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. New Detection Findings
# MAGIC
# MAGIC Returns all new detection findings created in the last interval window at or above
# MAGIC the configured severity threshold. Set alert condition: `count > 0`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   severity,
# MAGIC   severity_id,
# MAGIC   finding_info.title                AS detection_name,
# MAGIC   finding_info.uid                  AS finding_id,
# MAGIC   device.hostname                   AS affected_host,
# MAGIC   device.ip                         AS affected_host_ip,
# MAGIC   actor.user.name                   AS actor,
# MAGIC   disposition,
# MAGIC   metadata.log_provider             AS source,
# MAGIC   metadata.log_name                 AS log_name,
# MAGIC   COUNT(*) OVER ()                  AS count
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC WHERE activity_name = 'Create'
# MAGIC   AND time          >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
# MAGIC   AND severity_id   >= ${min_severity_id}
# MAGIC ORDER BY severity_id DESC, time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. New Vulnerability Findings (Exploitable)
# MAGIC
# MAGIC Returns new Critical/High CVEs where a known exploit is available —
# MAGIC the highest-priority patching queue. Set alert condition: `count > 0`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   severity,
# MAGIC   severity_id,
# MAGIC   finding_info.title                AS finding_title,
# MAGIC   finding_info.uid                  AS finding_id,
# MAGIC   device.hostname                   AS affected_host,
# MAGIC   device.ip                         AS host_ip,
# MAGIC   vuln.cve.uid                      AS cve_id,
# MAGIC   vuln.is_exploit_available         AS exploit_available,
# MAGIC   vuln.is_fix_available             AS fix_available,
# MAGIC   metadata.log_provider             AS scanner,
# MAGIC   COUNT(*) OVER ()                  AS count
# MAGIC FROM ${catalog_name}.${gold_database}.vulnerability_finding
# MAGIC LATERAL VIEW EXPLODE(vulnerabilities) v AS vuln
# MAGIC WHERE activity_name = 'Create'
# MAGIC   AND time          >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
# MAGIC   AND severity_id   >= ${min_severity_id}
# MAGIC   AND vuln.is_exploit_available = true
# MAGIC ORDER BY severity_id DESC, time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. New Data Security (DLP) Findings
# MAGIC
# MAGIC Returns new DLP policy violations created in the last interval window.
# MAGIC Set alert condition: `count > 0`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   severity,
# MAGIC   finding_info.title                AS policy_violated,
# MAGIC   finding_info.uid                  AS finding_id,
# MAGIC   device.hostname                   AS host,
# MAGIC   actor.user.name                   AS actor,
# MAGIC   src_endpoint.ip                   AS src_ip,
# MAGIC   disposition,
# MAGIC   metadata.log_provider             AS dlp_tool,
# MAGIC   metadata.log_name                 AS log_name,
# MAGIC   COUNT(*) OVER ()                  AS count
# MAGIC FROM ${catalog_name}.${gold_database}.data_security_finding
# MAGIC WHERE activity_name = 'Create'
# MAGIC   AND time          >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
# MAGIC ORDER BY severity_id DESC, time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. All Findings — Combined Count by Severity
# MAGIC
# MAGIC Single-row summary across all three findings tables for the last interval.
# MAGIC Useful as an executive alert: "X critical findings in the last 10 minutes."
# MAGIC Set alert condition on `critical_count > 0` or `high_count > 5`.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   SUM(CASE WHEN severity_id = 5 THEN 1 ELSE 0 END) AS critical_count,
# MAGIC   SUM(CASE WHEN severity_id = 4 THEN 1 ELSE 0 END) AS high_count,
# MAGIC   SUM(CASE WHEN severity_id = 3 THEN 1 ELSE 0 END) AS medium_count,
# MAGIC   COUNT(*)                                          AS total_count,
# MAGIC   MAX(time)                                         AS latest_finding
# MAGIC FROM (
# MAGIC   SELECT time, severity_id FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC   WHERE activity_name = 'Create'
# MAGIC     AND time >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
# MAGIC   UNION ALL
# MAGIC   SELECT time, severity_id FROM ${catalog_name}.${gold_database}.vulnerability_finding
# MAGIC   WHERE activity_name = 'Create'
# MAGIC     AND time >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
# MAGIC   UNION ALL
# MAGIC   SELECT time, severity_id FROM ${catalog_name}.${gold_database}.data_security_finding
# MAGIC   WHERE activity_name = 'Create'
# MAGIC     AND time >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
# MAGIC )
