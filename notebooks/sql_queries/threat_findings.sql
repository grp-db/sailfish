-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Threat Findings & Alert Triage
-- MAGIC
-- MAGIC Detection, vulnerability, and data security findings from security tools mapped to
-- MAGIC OCSF Findings tables. These are pre-correlated alerts from EDR, SIEM rules, DLP tools,
-- MAGIC and vulnerability scanners — the "work queue" for security analysts.
-- MAGIC
-- MAGIC **Tables covered:**
-- MAGIC - `detection_finding` (class_uid: 2004) — EDR/SIEM detections, IDS/IPS alerts
-- MAGIC - `vulnerability_finding` (class_uid: 2002) — CVE scan results, Dependabot, container scans
-- MAGIC - `data_security_finding` (class_uid: 2006) — DLP policy violations, data classification hits
-- MAGIC
-- MAGIC **Key fields:**
-- MAGIC - `severity_id` — 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal
-- MAGIC - `disposition_id` — 0=Unknown, 1=Allowed, 2=Blocked, 10=Exonerated, 15=Detected, 17=Logged, 19=Alert, 99=Other (full list: `docs/ocsf_ddl_fields/ocsf-ids.md`)
-- MAGIC - `finding_info.title` — rule/detection name
-- MAGIC - `finding_info.uid` — finding unique ID for deduplication
-- MAGIC - `finding_info.attacks` — MITRE ATT&CK mapping array
-- MAGIC - `device.hostname` — affected host (all Findings tables use device.*, not src_endpoint.*)
-- MAGIC - `status_id` — 1=New, 2=In Progress, 3=Suppressed, 4=Resolved

-- COMMAND ----------

-- ── Configuration ── update catalog/schema then run this cell ─────────────
USE CATALOG sailfish;
USE SCHEMA ocsf;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Critical & High Severity Findings — Triage Queue
-- MAGIC
-- MAGIC The SOC work queue: unresolved Critical and High findings ordered by severity and time.
-- MAGIC Deduplicates by `finding_info.uid` when available to avoid alert fatigue from repeated fires.

-- COMMAND ----------

SELECT
  time,
  severity,
  severity_id,
  finding_info.title                        AS detection_name,
  device.hostname                           AS affected_host,
  device.ip                                 AS affected_host_ip,
  disposition,
  status,
  actor.user.name                           AS actor,
  finding_info.uid                          AS finding_id,
  metadata.log_name                         AS log_source,
  metadata.log_provider                     AS log_provider
FROM detection_finding
WHERE time       >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
  AND severity_id IN (4, 5, 6)  -- High and above
  AND status_id NOT IN (3, 4)  -- Exclude Suppressed and Resolved
QUALIFY ROW_NUMBER() OVER (PARTITION BY finding_info.uid ORDER BY time DESC) = 1
ORDER BY severity_id DESC, time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Findings Summary by Severity and Source
-- MAGIC
-- MAGIC Rolled-up view of finding volume across severity levels and log sources.
-- MAGIC Useful as a dashboard tile for exec reporting and SLA tracking.

-- COMMAND ----------

SELECT
  metadata.log_provider                             AS log_provider,
  metadata.log_name                                 AS log_source,
  severity_id,
  severity,
  COUNT(*)                                          AS finding_count,
  COUNT(DISTINCT device.hostname)                   AS affected_hosts,
  COUNT(CASE WHEN status_id = 1 THEN 1 END)         AS new_count,
  COUNT(CASE WHEN status_id = 2 THEN 1 END)         AS in_progress_count,
  COUNT(CASE WHEN status_id IN (3,4) THEN 1 END)    AS closed_count
FROM detection_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
GROUP BY metadata.log_provider, metadata.log_name, severity_id, severity
ORDER BY severity_id DESC, finding_count DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Repeated Findings on Same Host (Persistent Threat)
-- MAGIC
-- MAGIC A host firing the same detection rule multiple times without resolution indicates
-- MAGIC an active, uncontained threat — malware that survives remediation attempts,
-- MAGIC or an attacker with persistent access.

-- COMMAND ----------

SELECT
  device.hostname                           AS affected_host,
  finding_info.title                        AS detection_name,
  severity,
  severity_id,
  COUNT(*)                                  AS fire_count,
  MIN(time)                                 AS first_fired,
  MAX(time)                                 AS last_fired,
  ROUND((UNIX_TIMESTAMP(MAX(time)) - UNIX_TIMESTAMP(MIN(time))) / 3600, 1) AS hours_active,
  COUNT(DISTINCT status)                    AS status_transitions,
  metadata.log_name                         AS log_source
FROM detection_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
  AND status_id NOT IN (3, 4)
GROUP BY device.hostname, finding_info.title, severity, severity_id, metadata.log_name
HAVING COUNT(*) >= 3
ORDER BY fire_count DESC, severity_id DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. MITRE ATT&CK Technique Coverage
-- MAGIC
-- MAGIC Surfaces detected MITRE ATT&CK techniques from `finding_info.attacks`.
-- MAGIC Identifies which techniques are actively firing, helping prioritize defense gaps
-- MAGIC and validate detection coverage.

-- COMMAND ----------

SELECT
  attack.technique.uid                       AS technique_id,
  attack.technique.name                      AS technique_name,
  attack.tactic.name                         AS tactic,
  COUNT(*)                                   AS alert_count,
  COUNT(DISTINCT device.hostname)            AS affected_hosts,
  MAX(severity_id)                           AS max_severity_id,
  MAX(severity)                              AS max_severity,
  MIN(time)                                  AS first_seen,
  MAX(time)                                  AS last_seen
FROM detection_finding
LATERAL VIEW EXPLODE(finding_info.attacks) atk AS attack
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
  AND finding_info.attacks IS NOT NULL
GROUP BY attack.technique.uid, attack.technique.name, attack.tactic.name
ORDER BY alert_count DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Critical Vulnerabilities by Host
-- MAGIC
-- MAGIC CVE-based findings from scanner output. Prioritizes Critical and High CVEs with known
-- MAGIC exploits available — highest patching priority for the vuln management team.

-- COMMAND ----------

SELECT
  device.hostname                                AS affected_host,
  device.ip                                     AS host_ip,
  vuln.cve.uid                                  AS cve_id,
  finding_info.title                            AS finding_title,
  severity,
  severity_id,
  vuln.is_exploit_available                     AS exploit_available,
  vuln.is_fix_available                         AS fix_available,
  finding_info.first_seen_time                  AS first_detected,
  finding_info.last_seen_time                   AS last_seen,
  status,
  metadata.log_provider                         AS scanner
FROM vulnerability_finding
LATERAL VIEW EXPLODE(vulnerabilities) v AS vuln
WHERE time       >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
  AND severity_id IN (4, 5, 6)
  AND status_id NOT IN (4)  -- Exclude Resolved
ORDER BY severity_id DESC, vuln.is_exploit_available DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. DLP Policy Violations
-- MAGIC
-- MAGIC Data security findings from DLP tools — sensitive data matches, policy violations,
-- MAGIC data classification hits. Surfaces who triggered the violation and on which resource.

-- COMMAND ----------

SELECT
  time,
  severity,
  finding_info.title                            AS policy_violated,
  device.hostname                               AS host,
  actor.user.name                               AS actor,
  src_endpoint.ip                               AS src_ip,
  disposition,
  status,
  message,
  metadata.log_provider                         AS dlp_tool,
  metadata.log_name                             AS log_source
FROM data_security_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
ORDER BY severity_id DESC, time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Finding Trend — Hourly Volume
-- MAGIC
-- MAGIC Tracks alert volume over time across all finding tables. A sudden spike indicates
-- MAGIC either a new active threat or a noisy rule that needs tuning.

-- COMMAND ----------

SELECT
  DATE_TRUNC('hour', time)                      AS hour,
  'detection_finding'                           AS finding_type,
  severity_id,
  severity,
  COUNT(*)                                      AS finding_count
FROM detection_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
GROUP BY DATE_TRUNC('hour', time), severity_id, severity

UNION ALL

SELECT
  DATE_TRUNC('hour', time),
  'vulnerability_finding',
  severity_id,
  severity,
  COUNT(*)
FROM vulnerability_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
GROUP BY DATE_TRUNC('hour', time), severity_id, severity

UNION ALL

SELECT
  DATE_TRUNC('hour', time),
  'data_security_finding',
  severity_id,
  severity,
  COUNT(*)
FROM data_security_finding
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS     /* lookback window */
GROUP BY DATE_TRUNC('hour', time), severity_id, severity

ORDER BY hour ASC, severity_id DESC
