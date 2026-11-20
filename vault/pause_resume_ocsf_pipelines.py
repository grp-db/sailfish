# Databricks notebook source
"""
Sailfish — Pause & Resume OCSF Gold Pipelines

Identifies all DLT pipelines that have actually written to OCSF gold tables
by inspecting Delta table history, then stops or resumes them as a group.

Use this before running DDL upgrades (alter_ocsf_tables_ex1.py, clustering,
backfill UPDATEs) to avoid Delta transaction conflicts during maintenance.

Execution order for a full DDL upgrade — run cells individually, do NOT "Run All"
(stop and resume are separate cells with the DDL work in between):
  1. Run cells 1–2 to confirm the pipeline list (dry run)
  2. Set dry_run = False, then run cell 3 (stop) + cell 4 (poll until idle)
  3. Run DDL notebooks: alter → comment → cluster → backfill
  4. Deploy updated preset (bundle deploy / Repos pull)
  5. Run cell 5 (resume) — also gated by dry_run

Why Delta history instead of spec.target:
  All Sailfish DAB templates set schema: ${var.gold_database} at the pipeline
  level regardless of whether the pipeline writes gold flows. spec.target
  therefore cannot distinguish gold from bronze/silver-only pipelines.
  Delta history contains the actual pipelineId for every commit — reliable.
"""

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import time

w = WorkspaceClient()

CATALOG = "sailfish"
SCHEMA  = "ocsf"

# Master safety switch — governs BOTH the stop (cell 3) and resume (cell 5) cells.
# Leave True to preview; set to False only when you actually intend to stop/resume.
dry_run = True

# All 26 OCSF gold tables (must match notebooks/ddl/create_ocsf_tables.py /
# docs/schemas). A missing table means its pipeline is never stopped before a
# maintenance window — the exact Delta conflict this notebook exists to prevent.
GOLD_TABLES = [
    "account_change",
    "api_activity",
    "authentication",
    "authorize_session",
    "base_event",
    "data_security_finding",
    "datastore_activity",
    "detection_finding",
    "dhcp_activity",
    "dns_activity",
    "email_activity",
    "entity_management",
    "file_activity",
    "file_hosting_activity",
    "ftp_activity",
    "group_management",
    "http_activity",
    "incident_finding",
    "kernel_extension_activity",
    "network_activity",
    "process_activity",
    "scheduled_job_activity",
    "script_activity",
    "ssh_activity",
    "user_access",
    "vulnerability_finding",
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Find pipeline IDs that have actually written to OCSF gold

# COMMAND ----------

active_pipeline_ids = set()
for tbl in GOLD_TABLES:
    try:
        history = spark.sql(f"DESCRIBE HISTORY `{CATALOG}`.`{SCHEMA}`.`{tbl}`")
        ids = [
            row.operationParameters.get("pipelineId")
            for row in history.collect()
            if row.operationParameters and row.operationParameters.get("pipelineId")
        ]
        active_pipeline_ids.update(ids)
        print(f"  {tbl}: {set(ids)}")
    except Exception as e:
        print(f"  ⚠️  {tbl}: {e}")

print(f"\nUnique pipeline IDs writing to OCSF gold: {active_pipeline_ids}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Match pipeline IDs to pipeline objects

# COMMAND ----------

all_pipelines = list(w.pipelines.list_pipelines())
pipelines = [p for p in all_pipelines if p.pipeline_id in active_pipeline_ids]

print(f"\n{len(pipelines)} pipeline(s) confirmed writing to OCSF gold:")
for p in pipelines:
    print(f"  {p.pipeline_id}  {p.name}  [{p.state}]")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Stop all  (set dry_run = False above to actually stop)

# COMMAND ----------

for p in pipelines:
    if dry_run:
        print(f"[DRY RUN] would stop: {p.name}")
    else:
        try:
            w.pipelines.stop(pipeline_id=p.pipeline_id)
            print(f"  stop requested: {p.name}")
        except Exception as e:
            print(f"  ⚠️  {p.name}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Poll until all stopped

# COMMAND ----------

def wait_for_all_stopped(pipeline_ids, timeout_sec=300):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        states = {}
        for pid in pipeline_ids:
            st = w.pipelines.get(pipeline_id=pid).state
            states[pid] = st.value if st is not None else None
        running = {pid: s for pid, s in states.items() if s not in ("IDLE", "FAILED", "DELETED")}
        if not running:
            print("✅ All pipelines stopped")
            return
        print(f"  waiting on {len(running)} pipeline(s)...")
        time.sleep(15)
    print("⚠️  Timeout — some pipelines may still be stopping")

wait_for_all_stopped([p.pipeline_id for p in pipelines])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Resume all  (respects dry_run — set it to False to actually resume)

# COMMAND ----------

for p in pipelines:
    if dry_run:
        print(f"[DRY RUN] would resume: {p.name}")
    else:
        try:
            w.pipelines.start_update(pipeline_id=p.pipeline_id, full_refresh=False)
            print(f"  resumed: {p.name}")
        except Exception as e:
            print(f"  ⚠️  {p.name}: {e}")
