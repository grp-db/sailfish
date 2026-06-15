-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Findings Alerts
-- MAGIC
-- MAGIC Alert-ready queries for the OCSF Findings tables. Designed to run as
-- MAGIC **Databricks SQL Alerts** on a short schedule (5–15 minutes).
-- MAGIC
-- MAGIC ## How to set up a SQL Alert
-- MAGIC 1. Open the query in Databricks SQL
-- MAGIC 2. Click **Schedule** → set interval (e.g. every 5 minutes)
-- MAGIC 3. Click **Add Alert** → condition: `count > 0`
-- MAGIC 4. Add notification destination (email, Slack, PagerDuty webhook)
-- MAGIC
-- MAGIC Each query returns **only new findings** created in the last interval window
-- MAGIC so the alert fires only when something actionable arrives.
-- MAGIC
-- MAGIC **Tables:** `detection_finding`, `vulnerability_finding`, `data_security_finding`

-- COMMAND ----------

-- ── Configuration ── update these values then run this cell ──────────────
SET catalog_name     = 'dsl_lite';  -- catalog containing your OCSF gold tables
SET gold_database    = 'ocsf';  -- schema / database name
SET interval_minutes = '10';  -- lookback interval (minutes) — match your alert schedule
SET min_severity_id  = '4';  -- minimum severity ID (4=High, 5=Critical)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. New Detection Findings
-- MAGIC
-- MAGIC Returns all new detection findings created in the last interval window at or above
-- MAGIC the configured severity threshold. Set alert condition: `count > 0`.

-- COMMAND ----------

SELECT
  time,
  severity,
  severity_id,
  finding_info.title                AS detection_name,
  finding_info.uid                  AS finding_id,
  device.hostname                   AS affected_host,
  device.ip                         AS affected_host_ip,
  actor.user.name                   AS actor,
  disposition,
  metadata.log_provider             AS source,
  metadata.log_name                 AS log_name,
  COUNT(*) OVER ()                  AS count
FROM ${catalog_name}.${gold_database}.detection_finding
WHERE activity_name = 'Create'
  AND time          >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
  AND severity_id   >= ${min_severity_id}
ORDER BY severity_id DESC, time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. New Vulnerability Findings (Exploitable)
-- MAGIC
-- MAGIC Returns new Critical/High CVEs where a known exploit is available —
-- MAGIC the highest-priority patching queue. Set alert condition: `count > 0`.

-- COMMAND ----------

SELECT
  time,
  severity,
  severity_id,
  finding_info.title                AS finding_title,
  finding_info.uid                  AS finding_id,
  device.hostname                   AS affected_host,
  device.ip                         AS host_ip,
  vuln.cve.uid                      AS cve_id,
  vuln.is_exploit_available         AS exploit_available,
  vuln.is_fix_available             AS fix_available,
  metadata.log_provider             AS scanner,
  COUNT(*) OVER ()                  AS count
FROM ${catalog_name}.${gold_database}.vulnerability_finding
LATERAL VIEW EXPLODE(vulnerabilities) v AS vuln
WHERE activity_name = 'Create'
  AND time          >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
  AND severity_id   >= ${min_severity_id}
  AND vuln.is_exploit_available = true
ORDER BY severity_id DESC, time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. New Data Security (DLP) Findings
-- MAGIC
-- MAGIC Returns new DLP policy violations created in the last interval window.
-- MAGIC Set alert condition: `count > 0`.

-- COMMAND ----------

SELECT
  time,
  severity,
  finding_info.title                AS policy_violated,
  finding_info.uid                  AS finding_id,
  device.hostname                   AS host,
  actor.user.name                   AS actor,
  src_endpoint.ip                   AS src_ip,
  disposition,
  metadata.log_provider             AS dlp_tool,
  metadata.log_name                 AS log_name,
  COUNT(*) OVER ()                  AS count
FROM ${catalog_name}.${gold_database}.data_security_finding
WHERE activity_name = 'Create'
  AND time          >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
ORDER BY severity_id DESC, time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. All Findings — Combined Count by Severity
-- MAGIC
-- MAGIC Single-row summary across all three findings tables for the last interval.
-- MAGIC Useful as an executive alert: "X critical findings in the last 10 minutes."
-- MAGIC Set alert condition on `critical_count > 0` or `high_count > 5`.

-- COMMAND ----------

SELECT
  SUM(CASE WHEN severity_id = 5 THEN 1 ELSE 0 END) AS critical_count,
  SUM(CASE WHEN severity_id = 4 THEN 1 ELSE 0 END) AS high_count,
  SUM(CASE WHEN severity_id = 3 THEN 1 ELSE 0 END) AS medium_count,
  COUNT(*)                                          AS total_count,
  MAX(time)                                         AS latest_finding
FROM (
  SELECT time, severity_id FROM ${catalog_name}.${gold_database}.detection_finding
  WHERE activity_name = 'Create'
    AND time >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
  UNION ALL
  SELECT time, severity_id FROM ${catalog_name}.${gold_database}.vulnerability_finding
  WHERE activity_name = 'Create'
    AND time >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
  UNION ALL
  SELECT time, severity_id FROM ${catalog_name}.${gold_database}.data_security_finding
  WHERE activity_name = 'Create'
    AND time >= CURRENT_TIMESTAMP() - INTERVAL ${interval_minutes} MINUTES
)
