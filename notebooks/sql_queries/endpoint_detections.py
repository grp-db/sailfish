# Databricks notebook source
# MAGIC %md
# MAGIC # Endpoint & System Activity Detections
# MAGIC
# MAGIC Threat hunting queries across the System Activity OCSF gold tables.
# MAGIC These events come from EDR tools (CrowdStrike Falcon, Microsoft Defender for Endpoint,
# MAGIC Carbon Black) and OS-level telemetry (Sysmon, auditd, Windows Event Log).
# MAGIC
# MAGIC **Tables covered:**
# MAGIC - `process_activity` (class_uid: 1007) — process launch, injection, termination
# MAGIC - `file_activity` (class_uid: 1001) — file create, modify, delete, rename, access
# MAGIC - `script_activity` (class_uid: 1008) — PowerShell, bash, VBScript execution
# MAGIC - `scheduled_job_activity` (class_uid: 1006) — scheduled task / cron create/modify/run
# MAGIC - `kernel_extension_activity` (class_uid: 1003) — driver and kernel module loads
# MAGIC
# MAGIC **Key schema note:** System Activity tables use `device.*` for the affected host —
# MAGIC NOT `src_endpoint.*`. Use `device.hostname` and `device.ip`, not `src_endpoint.ip`.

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
# MAGIC ## 1. Suspicious Process Execution — LOLBins
# MAGIC
# MAGIC Living-Off-the-Land Binaries (LOLBins) are legitimate OS tools abused by attackers
# MAGIC to blend in with normal activity. Flags known LOLBins spawned with command-line
# MAGIC arguments commonly used in attacks (download, execute, bypass).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   device.hostname                   AS host,
# MAGIC   device.ip                         AS host_ip,
# MAGIC   actor.user.name                   AS user,
# MAGIC   actor.process.name                AS parent_process,
# MAGIC   actor.process.cmd_line            AS parent_cmdline,
# MAGIC   process.name                      AS process_name,
# MAGIC   process.cmd_line                  AS command_line,
# MAGIC   activity_name,
# MAGIC   metadata.log_provider             AS edr_tool,
# MAGIC   metadata.log_name                 AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.process_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND (
# MAGIC     LOWER(process.name) IN ('powershell.exe','pwsh.exe','cmd.exe','wscript.exe',
# MAGIC                             'cscript.exe','mshta.exe','regsvr32.exe','rundll32.exe',
# MAGIC                             'certutil.exe','bitsadmin.exe','wmic.exe','msiexec.exe',
# MAGIC                             'installutil.exe','regasm.exe','regsvcs.exe')
# MAGIC     OR LOWER(process.name) IN ('bash','sh','python','python3','perl','ruby','curl','wget')
# MAGIC   )
# MAGIC   AND (
# MAGIC     LOWER(process.cmd_line) LIKE '%downloadstring%'
# MAGIC     OR LOWER(process.cmd_line) LIKE '%downloadfile%'
# MAGIC     OR LOWER(process.cmd_line) LIKE '%iex%'
# MAGIC     OR LOWER(process.cmd_line) LIKE '%invoke-expression%'
# MAGIC     OR LOWER(process.cmd_line) LIKE '%bypass%'
# MAGIC     OR LOWER(process.cmd_line) LIKE '%encodedcommand%'
# MAGIC     OR LOWER(process.cmd_line) LIKE '%-enc %'
# MAGIC     OR LOWER(process.cmd_line) LIKE '%hidden%'
# MAGIC     OR LOWER(process.cmd_line) LIKE '%nop%'
# MAGIC     OR LOWER(process.cmd_line) LIKE '% -w hidden%'
# MAGIC   )
# MAGIC ORDER BY time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Unusual Parent-Child Process Relationships
# MAGIC
# MAGIC Attackers frequently use unexpected parent-child process pairs to evade detection.
# MAGIC Flags processes spawned by Office apps, browsers, or other non-shell parents
# MAGIC that shouldn't be launching executables.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   device.hostname                   AS host,
# MAGIC   actor.user.name                   AS user,
# MAGIC   actor.process.name                AS parent_process,
# MAGIC   process.name                      AS child_process,
# MAGIC   process.cmd_line                  AS child_cmdline,
# MAGIC   COUNT(*) OVER (PARTITION BY actor.process.name, process.name) AS pair_frequency,
# MAGIC   metadata.log_provider             AS edr_tool
# MAGIC FROM ${catalog_name}.${gold_database}.process_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND actor.process.name IS NOT NULL
# MAGIC   AND (
# MAGIC     LOWER(actor.process.name) IN ('winword.exe','excel.exe','powerpnt.exe',
# MAGIC                                   'outlook.exe','onenote.exe','acrord32.exe',
# MAGIC                                   'chrome.exe','firefox.exe','msedge.exe',
# MAGIC                                   'iexplore.exe','safari')
# MAGIC   )
# MAGIC   AND LOWER(process.name) NOT IN ('splwow64.exe','conhost.exe','werfault.exe')
# MAGIC ORDER BY time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Script Execution with Encoded or Obfuscated Content
# MAGIC
# MAGIC PowerShell and other scripting engines are commonly used to execute base64-encoded
# MAGIC or obfuscated payloads to evade string-based detection. Flags script events where
# MAGIC the script content contains encoding indicators.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   device.hostname                   AS host,
# MAGIC   actor.user.name                   AS user,
# MAGIC   actor.process.name                AS interpreter,
# MAGIC   script.file.path                  AS script_path,
# MAGIC   LEFT(script.content, 500)         AS script_preview,
# MAGIC   activity_name,
# MAGIC   metadata.log_provider             AS edr_tool,
# MAGIC   metadata.log_name                 AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.script_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND (
# MAGIC     LOWER(script.content) LIKE '%frombase64string%'
# MAGIC     OR LOWER(script.content) LIKE '%[convert]::frombase64%'
# MAGIC     OR LOWER(script.content) LIKE '%system.text.encoding%'
# MAGIC     OR LOWER(script.content) LIKE '%char(%)%'
# MAGIC     OR LENGTH(script.content) - LENGTH(REPLACE(script.content, '`', '')) > 10
# MAGIC     OR LOWER(script.file.path) LIKE '%temp%'
# MAGIC     OR LOWER(script.file.path) LIKE '%appdata%'
# MAGIC     OR LOWER(script.file.path) LIKE '%programdata%'
# MAGIC   )
# MAGIC ORDER BY time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Sensitive File Access
# MAGIC
# MAGIC Flags access to high-value file paths: credential stores, SSH keys, browser credential
# MAGIC databases, password managers, and security tool configurations. A single read of
# MAGIC `/etc/shadow` or `ntds.dit` warrants immediate investigation.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   device.hostname                   AS host,
# MAGIC   actor.user.name                   AS user,
# MAGIC   file.path                         AS file_path,
# MAGIC   file.name                         AS file_name,
# MAGIC   activity_name,
# MAGIC   metadata.log_provider             AS edr_tool,
# MAGIC   metadata.log_name                 AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.file_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND (
# MAGIC     LOWER(file.path) LIKE '%ntds.dit%'
# MAGIC     OR LOWER(file.path) LIKE '%sam%'
# MAGIC     OR LOWER(file.path) LIKE '%/etc/shadow%'
# MAGIC     OR LOWER(file.path) LIKE '%/etc/passwd%'
# MAGIC     OR LOWER(file.path) LIKE '%/.ssh/id_%'
# MAGIC     OR LOWER(file.path) LIKE '%/root/.ssh%'
# MAGIC     OR LOWER(file.path) LIKE '%login.keychain%'
# MAGIC     OR LOWER(file.path) LIKE '%credentials%'
# MAGIC     OR LOWER(file.path) LIKE '%id_rsa%'
# MAGIC     OR LOWER(file.name) LIKE '%lsass%'
# MAGIC     OR LOWER(file.name) IN ('login.json','logins.json','passwords.json',
# MAGIC                              'wallet.dat','keepass.kdbx')
# MAGIC   )
# MAGIC ORDER BY time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Scheduled Task / Cron Persistence
# MAGIC
# MAGIC Attackers create scheduled tasks or cron jobs to survive reboots and maintain
# MAGIC persistent access. Flags creation and modification of scheduled jobs, especially
# MAGIC those running from suspicious paths or as SYSTEM/root.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   device.hostname                   AS host,
# MAGIC   actor.user.name                   AS created_by,
# MAGIC   job.name                          AS job_name,
# MAGIC   job.cmd_line                      AS command,
# MAGIC   job.user.name                     AS run_as_user,
# MAGIC   job.run_state                     AS run_state,
# MAGIC   activity_name,
# MAGIC   metadata.log_provider             AS edr_tool,
# MAGIC   metadata.log_name                 AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.scheduled_job_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND activity_id IN (1, 2)  -- Create or Update
# MAGIC   AND (
# MAGIC     LOWER(job.cmd_line) LIKE '%powershell%'
# MAGIC     OR LOWER(job.cmd_line) LIKE '%cmd.exe%'
# MAGIC     OR LOWER(job.cmd_line) LIKE '%wscript%'
# MAGIC     OR LOWER(job.cmd_line) LIKE '%cscript%'
# MAGIC     OR LOWER(job.cmd_line) LIKE '%mshta%'
# MAGIC     OR LOWER(job.cmd_line) LIKE '%\\temp\\%'
# MAGIC     OR LOWER(job.cmd_line) LIKE '%\\appdata\\%'
# MAGIC     OR LOWER(job.user.name) IN ('system','root','nt authority\\system')
# MAGIC   )
# MAGIC ORDER BY time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Kernel Extension / Driver Load
# MAGIC
# MAGIC Kernel extension and driver loads are rare and high-value events — legitimate software
# MAGIC rarely loads new kernel modules at runtime. Malicious rootkits, unsigned drivers, and
# MAGIC BYOVD (Bring Your Own Vulnerable Driver) attacks all appear here.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   device.hostname                   AS host,
# MAGIC   actor.user.name                   AS user,
# MAGIC   actor.process.name                AS loading_process,
# MAGIC   severity,
# MAGIC   severity_id,
# MAGIC   activity_name,
# MAGIC   message,
# MAGIC   metadata.log_provider             AS edr_tool,
# MAGIC   metadata.log_name                 AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.kernel_extension_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC ORDER BY severity_id DESC, time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. High-Volume File Operations (Ransomware Canary)
# MAGIC
# MAGIC Ransomware encrypts large numbers of files in rapid succession.
# MAGIC Flags hosts with an unusually high volume of file write or rename operations
# MAGIC in a short window — a strong ransomware or destructive wiper indicator.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   window(time, '5 minutes').start           AS window_start,
# MAGIC   device.hostname                            AS host,
# MAGIC   device.ip                                  AS host_ip,
# MAGIC   actor.user.name                            AS user,
# MAGIC   activity_id,
# MAGIC   activity_name,
# MAGIC   COUNT(*)                                   AS file_ops_count,
# MAGIC   COUNT(DISTINCT file.path)                  AS distinct_paths,
# MAGIC   MIN(time)                                  AS first_seen,
# MAGIC   MAX(time)                                  AS last_seen,
# MAGIC   metadata.log_provider                      AS edr_tool
# MAGIC FROM ${catalog_name}.${gold_database}.file_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND activity_id IN (2, 5)  -- Write or Rename
# MAGIC GROUP BY window(time, '5 minutes'), device.hostname, device.ip,
# MAGIC          actor.user.name, activity_id, activity_name, metadata.log_provider
# MAGIC HAVING COUNT(*) >= 100
# MAGIC ORDER BY file_ops_count DESC
