-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Endpoint & System Activity Detections
-- MAGIC
-- MAGIC Threat hunting queries across the System Activity OCSF gold tables.
-- MAGIC These events come from EDR tools (CrowdStrike Falcon, Microsoft Defender for Endpoint,
-- MAGIC Carbon Black) and OS-level telemetry (Sysmon, auditd, Windows Event Log).
-- MAGIC
-- MAGIC **Tables covered:**
-- MAGIC - `process_activity` (class_uid: 1007) — process launch, injection, termination
-- MAGIC - `file_activity` (class_uid: 1001) — file create, modify, delete, rename, access
-- MAGIC - `script_activity` (class_uid: 1008) — PowerShell, bash, VBScript execution
-- MAGIC - `scheduled_job_activity` (class_uid: 1006) — scheduled task / cron create/modify/run
-- MAGIC - `kernel_extension_activity` (class_uid: 1003) — driver and kernel module loads
-- MAGIC
-- MAGIC **Key schema note:** System Activity tables use `device.*` for the affected host —
-- MAGIC NOT `src_endpoint.*`. Use `device.hostname` and `device.ip`, not `src_endpoint.ip`.

-- COMMAND ----------

-- ── Configuration ── update these values then run this cell ──────────────
SET catalog_name   = 'dsl_lite';  -- catalog containing your OCSF gold tables
SET gold_database  = 'ocsf';  -- schema / database name
SET lookback_hours = '24';  -- lookback window in hours

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Suspicious Process Execution — LOLBins
-- MAGIC
-- MAGIC Living-Off-the-Land Binaries (LOLBins) are legitimate OS tools abused by attackers
-- MAGIC to blend in with normal activity. Flags known LOLBins spawned with command-line
-- MAGIC arguments commonly used in attacks (download, execute, bypass).

-- COMMAND ----------

SELECT
  time,
  device.hostname                   AS host,
  device.ip                         AS host_ip,
  actor.user.name                   AS user,
  actor.process.name                AS parent_process,
  actor.process.cmd_line            AS parent_cmdline,
  process.name                      AS process_name,
  process.cmd_line                  AS command_line,
  activity_name,
  metadata.log_provider             AS edr_tool,
  metadata.log_name                 AS log_source
FROM ${catalog_name}.${gold_database}.process_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND (
    LOWER(process.name) IN ('powershell.exe','pwsh.exe','cmd.exe','wscript.exe',
                            'cscript.exe','mshta.exe','regsvr32.exe','rundll32.exe',
                            'certutil.exe','bitsadmin.exe','wmic.exe','msiexec.exe',
                            'installutil.exe','regasm.exe','regsvcs.exe')
    OR LOWER(process.name) IN ('bash','sh','python','python3','perl','ruby','curl','wget')
  )
  AND (
    LOWER(process.cmd_line) LIKE '%downloadstring%'
    OR LOWER(process.cmd_line) LIKE '%downloadfile%'
    OR LOWER(process.cmd_line) LIKE '%iex%'
    OR LOWER(process.cmd_line) LIKE '%invoke-expression%'
    OR LOWER(process.cmd_line) LIKE '%bypass%'
    OR LOWER(process.cmd_line) LIKE '%encodedcommand%'
    OR LOWER(process.cmd_line) LIKE '%-enc %'
    OR LOWER(process.cmd_line) LIKE '%hidden%'
    OR LOWER(process.cmd_line) LIKE '%nop%'
    OR LOWER(process.cmd_line) LIKE '% -w hidden%'
  )
ORDER BY time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Unusual Parent-Child Process Relationships
-- MAGIC
-- MAGIC Attackers frequently use unexpected parent-child process pairs to evade detection.
-- MAGIC Flags processes spawned by Office apps, browsers, or other non-shell parents
-- MAGIC that shouldn't be launching executables.

-- COMMAND ----------

SELECT
  time,
  device.hostname                   AS host,
  actor.user.name                   AS user,
  actor.process.name                AS parent_process,
  process.name                      AS child_process,
  process.cmd_line                  AS child_cmdline,
  COUNT(*) OVER (PARTITION BY actor.process.name, process.name) AS pair_frequency,
  metadata.log_provider             AS edr_tool
FROM ${catalog_name}.${gold_database}.process_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND actor.process.name IS NOT NULL
  AND (
    LOWER(actor.process.name) IN ('winword.exe','excel.exe','powerpnt.exe',
                                  'outlook.exe','onenote.exe','acrord32.exe',
                                  'chrome.exe','firefox.exe','msedge.exe',
                                  'iexplore.exe','safari')
  )
  AND LOWER(process.name) NOT IN ('splwow64.exe','conhost.exe','werfault.exe')
ORDER BY time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Script Execution with Encoded or Obfuscated Content
-- MAGIC
-- MAGIC PowerShell and other scripting engines are commonly used to execute base64-encoded
-- MAGIC or obfuscated payloads to evade string-based detection. Flags script events where
-- MAGIC the script content contains encoding indicators.

-- COMMAND ----------

SELECT
  time,
  device.hostname                   AS host,
  actor.user.name                   AS user,
  actor.process.name                AS interpreter,
  script.file.path                  AS script_path,
  LEFT(script.content, 500)         AS script_preview,
  activity_name,
  metadata.log_provider             AS edr_tool,
  metadata.log_name                 AS log_source
FROM ${catalog_name}.${gold_database}.script_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND (
    LOWER(script.content) LIKE '%frombase64string%'
    OR LOWER(script.content) LIKE '%[convert]::frombase64%'
    OR LOWER(script.content) LIKE '%system.text.encoding%'
    OR LOWER(script.content) LIKE '%char(%)%'
    OR LENGTH(script.content) - LENGTH(REPLACE(script.content, '`', '')) > 10
    OR LOWER(script.file.path) LIKE '%temp%'
    OR LOWER(script.file.path) LIKE '%appdata%'
    OR LOWER(script.file.path) LIKE '%programdata%'
  )
ORDER BY time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Sensitive File Access
-- MAGIC
-- MAGIC Flags access to high-value file paths: credential stores, SSH keys, browser credential
-- MAGIC databases, password managers, and security tool configurations. A single read of
-- MAGIC `/etc/shadow` or `ntds.dit` warrants immediate investigation.

-- COMMAND ----------

SELECT
  time,
  device.hostname                   AS host,
  actor.user.name                   AS user,
  file.path                         AS file_path,
  file.name                         AS file_name,
  activity_name,
  metadata.log_provider             AS edr_tool,
  metadata.log_name                 AS log_source
FROM ${catalog_name}.${gold_database}.file_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND (
    LOWER(file.path) LIKE '%ntds.dit%'
    OR LOWER(file.path) LIKE '%sam%'
    OR LOWER(file.path) LIKE '%/etc/shadow%'
    OR LOWER(file.path) LIKE '%/etc/passwd%'
    OR LOWER(file.path) LIKE '%/.ssh/id_%'
    OR LOWER(file.path) LIKE '%/root/.ssh%'
    OR LOWER(file.path) LIKE '%login.keychain%'
    OR LOWER(file.path) LIKE '%credentials%'
    OR LOWER(file.path) LIKE '%id_rsa%'
    OR LOWER(file.name) LIKE '%lsass%'
    OR LOWER(file.name) IN ('login.json','logins.json','passwords.json',
                             'wallet.dat','keepass.kdbx')
  )
ORDER BY time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Scheduled Task / Cron Persistence
-- MAGIC
-- MAGIC Attackers create scheduled tasks or cron jobs to survive reboots and maintain
-- MAGIC persistent access. Flags creation and modification of scheduled jobs, especially
-- MAGIC those running from suspicious paths or as SYSTEM/root.

-- COMMAND ----------

SELECT
  time,
  device.hostname                   AS host,
  actor.user.name                   AS created_by,
  job.name                          AS job_name,
  job.cmd_line                      AS command,
  job.user.name                     AS run_as_user,
  job.run_state                     AS run_state,
  activity_name,
  metadata.log_provider             AS edr_tool,
  metadata.log_name                 AS log_source
FROM ${catalog_name}.${gold_database}.scheduled_job_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND activity_id IN (1, 2)  -- Create or Update
  AND (
    LOWER(job.cmd_line) LIKE '%powershell%'
    OR LOWER(job.cmd_line) LIKE '%cmd.exe%'
    OR LOWER(job.cmd_line) LIKE '%wscript%'
    OR LOWER(job.cmd_line) LIKE '%cscript%'
    OR LOWER(job.cmd_line) LIKE '%mshta%'
    OR LOWER(job.cmd_line) LIKE '%\\temp\\%'
    OR LOWER(job.cmd_line) LIKE '%\\appdata\\%'
    OR LOWER(job.user.name) IN ('system','root','nt authority\\system')
  )
ORDER BY time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Kernel Extension / Driver Load
-- MAGIC
-- MAGIC Kernel extension and driver loads are rare and high-value events — legitimate software
-- MAGIC rarely loads new kernel modules at runtime. Malicious rootkits, unsigned drivers, and
-- MAGIC BYOVD (Bring Your Own Vulnerable Driver) attacks all appear here.

-- COMMAND ----------

SELECT
  time,
  device.hostname                   AS host,
  actor.user.name                   AS user,
  actor.process.name                AS loading_process,
  severity,
  severity_id,
  activity_name,
  message,
  metadata.log_provider             AS edr_tool,
  metadata.log_name                 AS log_source
FROM ${catalog_name}.${gold_database}.kernel_extension_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
ORDER BY severity_id DESC, time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. High-Volume File Operations (Ransomware Canary)
-- MAGIC
-- MAGIC Ransomware encrypts large numbers of files in rapid succession.
-- MAGIC Flags hosts with an unusually high volume of file write or rename operations
-- MAGIC in a short window — a strong ransomware or destructive wiper indicator.

-- COMMAND ----------

SELECT
  window(time, '5 minutes').start           AS window_start,
  device.hostname                            AS host,
  device.ip                                  AS host_ip,
  actor.user.name                            AS user,
  activity_id,
  activity_name,
  COUNT(*)                                   AS file_ops_count,
  COUNT(DISTINCT file.path)                  AS distinct_paths,
  MIN(time)                                  AS first_seen,
  MAX(time)                                  AS last_seen,
  metadata.log_provider                      AS edr_tool
FROM ${catalog_name}.${gold_database}.file_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND activity_id IN (2, 5)  -- Write or Rename
GROUP BY window(time, '5 minutes'), device.hostname, device.ip,
         actor.user.name, activity_id, activity_name, metadata.log_provider
HAVING COUNT(*) >= 100
ORDER BY file_ops_count DESC
