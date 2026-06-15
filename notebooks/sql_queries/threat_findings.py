# Databricks notebook source
# MAGIC %md
# MAGIC # Threat Findings & Alert Triage
# MAGIC
# MAGIC Detection, vulnerability, and data security findings from security tools mapped to
# MAGIC OCSF Findings tables. These are pre-correlated alerts from EDR, SIEM rules, DLP tools,
# MAGIC and vulnerability scanners — the "work queue" for security analysts.
# MAGIC
# MAGIC **Tables covered:**
# MAGIC - `detection_finding` (class_uid: 2004) — EDR/SIEM detections, IDS/IPS alerts
# MAGIC - `vulnerability_finding` (class_uid: 2002) — CVE scan results, Dependabot, container scans
# MAGIC - `data_security_finding` (class_uid: 2006) — DLP policy violations, data classification hits
# MAGIC
# MAGIC **Key fields:**
# MAGIC - `severity_id` — 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal
# MAGIC - `disposition_id` — 1=Allowed, 2=Blocked, 10=Detected, 99=Other
# MAGIC - `finding_info.title` — rule/detection name
# MAGIC - `finding_info.uid` — finding unique ID for deduplication
# MAGIC - `finding_info.attacks` — MITRE ATT&CK mapping array
# MAGIC - `device.hostname` — affected host (all Findings tables use device.*, not src_endpoint.*)
# MAGIC - `status_id` — 1=New, 2=In Progress, 3=Suppressed, 4=Resolved

# COMMAND ----------

dbutils.widgets.text("catalog_name",   "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database",  "ocsf",     "Gold Database")
dbutils.widgets.text("lookback_hours", "24",       "Lookback Window (hours)")

# SQL Warehouse compatibility — bridge widget values into Spark conf
# so ${widget_name} substitution works in %sql cells on both clusters
# and SQL warehouses.
try:
    spark.conf.set("catalog_name", dbutils.widgets.get("catalog_name"))
    spark.conf.set("gold_database", dbutils.widgets.get("gold_database"))
    spark.conf.set("lookback_hours", dbutils.widgets.get("lookback_hours"))
except Exception:
    spark.conf.set("catalog_name", "dsl_lite")
    spark.conf.set("gold_database", "ocsf")
    spark.conf.set("lookback_hours", "24")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Critical & High Severity Findings — Triage Queue
# MAGIC
# MAGIC The SOC work queue: unresolved Critical and High findings ordered by severity and time.
# MAGIC Deduplicates by `finding_info.uid` when available to avoid alert fatigue from repeated fires.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   severity,
# MAGIC   severity_id,
# MAGIC   finding_info.title                        AS detection_name,
# MAGIC   device.hostname                           AS affected_host,
# MAGIC   device.ip                                 AS affected_host_ip,
# MAGIC   disposition,
# MAGIC   status,
# MAGIC   actor.user.name                           AS actor,
# MAGIC   finding_info.uid                          AS finding_id,
# MAGIC   metadata.log_name                         AS log_source,
# MAGIC   metadata.log_provider                     AS log_provider
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC WHERE time       >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND severity_id >= 4  -- High and above
# MAGIC   AND status_id NOT IN (3, 4)  -- Exclude Suppressed and Resolved
# MAGIC QUALIFY ROW_NUMBER() OVER (PARTITION BY finding_info.uid ORDER BY time DESC) = 1
# MAGIC ORDER BY severity_id DESC, time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Findings Summary by Severity and Source
# MAGIC
# MAGIC Rolled-up view of finding volume across severity levels and log sources.
# MAGIC Useful as a dashboard tile for exec reporting and SLA tracking.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   metadata.log_provider                             AS log_provider,
# MAGIC   metadata.log_name                                 AS log_source,
# MAGIC   severity_id,
# MAGIC   severity,
# MAGIC   COUNT(*)                                          AS finding_count,
# MAGIC   COUNT(DISTINCT device.hostname)                   AS affected_hosts,
# MAGIC   COUNT(CASE WHEN status_id = 1 THEN 1 END)         AS new_count,
# MAGIC   COUNT(CASE WHEN status_id = 2 THEN 1 END)         AS in_progress_count,
# MAGIC   COUNT(CASE WHEN status_id IN (3,4) THEN 1 END)    AS closed_count
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY metadata.log_provider, metadata.log_name, severity_id, severity
# MAGIC ORDER BY severity_id DESC, finding_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Repeated Findings on Same Host (Persistent Threat)
# MAGIC
# MAGIC A host firing the same detection rule multiple times without resolution indicates
# MAGIC an active, uncontained threat — malware that survives remediation attempts,
# MAGIC or an attacker with persistent access.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   device.hostname                           AS affected_host,
# MAGIC   finding_info.title                        AS detection_name,
# MAGIC   severity,
# MAGIC   severity_id,
# MAGIC   COUNT(*)                                  AS fire_count,
# MAGIC   MIN(time)                                 AS first_fired,
# MAGIC   MAX(time)                                 AS last_fired,
# MAGIC   ROUND((UNIX_TIMESTAMP(MAX(time)) - UNIX_TIMESTAMP(MIN(time))) / 3600, 1) AS hours_active,
# MAGIC   COUNT(DISTINCT status)                    AS status_transitions,
# MAGIC   metadata.log_name                         AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND status_id NOT IN (3, 4)
# MAGIC GROUP BY device.hostname, finding_info.title, severity, severity_id, metadata.log_name
# MAGIC HAVING COUNT(*) >= 3
# MAGIC ORDER BY fire_count DESC, severity_id DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. MITRE ATT&CK Technique Coverage
# MAGIC
# MAGIC Surfaces detected MITRE ATT&CK techniques from `finding_info.attacks`.
# MAGIC Identifies which techniques are actively firing, helping prioritize defense gaps
# MAGIC and validate detection coverage.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   attack.technique.uid                       AS technique_id,
# MAGIC   attack.technique.name                      AS technique_name,
# MAGIC   attack.tactic.name                         AS tactic,
# MAGIC   COUNT(*)                                   AS alert_count,
# MAGIC   COUNT(DISTINCT device.hostname)            AS affected_hosts,
# MAGIC   MAX(severity_id)                           AS max_severity_id,
# MAGIC   MAX(severity)                              AS max_severity,
# MAGIC   MIN(time)                                  AS first_seen,
# MAGIC   MAX(time)                                  AS last_seen
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC LATERAL VIEW EXPLODE(finding_info.attacks) atk AS attack
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND finding_info.attacks IS NOT NULL
# MAGIC GROUP BY attack.technique.uid, attack.technique.name, attack.tactic.name
# MAGIC ORDER BY alert_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Critical Vulnerabilities by Host
# MAGIC
# MAGIC CVE-based findings from scanner output. Prioritizes Critical and High CVEs with known
# MAGIC exploits available — highest patching priority for the vuln management team.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   device.hostname                                AS affected_host,
# MAGIC   device.ip                                     AS host_ip,
# MAGIC   vuln.cve.uid                                  AS cve_id,
# MAGIC   finding_info.title                            AS finding_title,
# MAGIC   severity,
# MAGIC   severity_id,
# MAGIC   vuln.is_exploit_available                     AS exploit_available,
# MAGIC   vuln.is_fix_available                         AS fix_available,
# MAGIC   finding_info.first_seen_time                  AS first_detected,
# MAGIC   finding_info.last_seen_time                   AS last_seen,
# MAGIC   status,
# MAGIC   metadata.log_provider                         AS scanner
# MAGIC FROM ${catalog_name}.${gold_database}.vulnerability_finding
# MAGIC LATERAL VIEW EXPLODE(vulnerabilities) v AS vuln
# MAGIC WHERE time       >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND severity_id >= 4
# MAGIC   AND status_id NOT IN (4)  -- Exclude Resolved
# MAGIC ORDER BY severity_id DESC, vuln.is_exploit_available DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. DLP Policy Violations
# MAGIC
# MAGIC Data security findings from DLP tools — sensitive data matches, policy violations,
# MAGIC data classification hits. Surfaces who triggered the violation and on which resource.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   severity,
# MAGIC   finding_info.title                            AS policy_violated,
# MAGIC   device.hostname                               AS host,
# MAGIC   actor.user.name                               AS actor,
# MAGIC   src_endpoint.ip                               AS src_ip,
# MAGIC   disposition,
# MAGIC   status,
# MAGIC   message,
# MAGIC   metadata.log_provider                         AS dlp_tool,
# MAGIC   metadata.log_name                             AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.data_security_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC ORDER BY severity_id DESC, time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Finding Trend — Hourly Volume
# MAGIC
# MAGIC Tracks alert volume over time across all finding tables. A sudden spike indicates
# MAGIC either a new active threat or a noisy rule that needs tuning.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   DATE_TRUNC('hour', time)                      AS hour,
# MAGIC   'detection_finding'                           AS finding_type,
# MAGIC   severity_id,
# MAGIC   severity,
# MAGIC   COUNT(*)                                      AS finding_count
# MAGIC FROM ${catalog_name}.${gold_database}.detection_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY DATE_TRUNC('hour', time), severity_id, severity
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   DATE_TRUNC('hour', time),
# MAGIC   'vulnerability_finding',
# MAGIC   severity_id,
# MAGIC   severity,
# MAGIC   COUNT(*)
# MAGIC FROM ${catalog_name}.${gold_database}.vulnerability_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY DATE_TRUNC('hour', time), severity_id, severity
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   DATE_TRUNC('hour', time),
# MAGIC   'data_security_finding',
# MAGIC   severity_id,
# MAGIC   severity,
# MAGIC   COUNT(*)
# MAGIC FROM ${catalog_name}.${gold_database}.data_security_finding
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC GROUP BY DATE_TRUNC('hour', time), severity_id, severity
# MAGIC
# MAGIC ORDER BY hour ASC, severity_id DESC
