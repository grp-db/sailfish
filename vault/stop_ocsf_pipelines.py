# Databricks notebook source
"""
DSL Lite / SAILFISH — Stop OCSF Gold Pipelines

Identifies all DLT pipelines that have written to OCSF gold tables via Delta
history, stops them, and polls until all reach IDLE/FAILED/DELETED state.

Run this before DDL upgrades (alter → comment → cluster → backfill) to avoid
Delta transaction conflicts. Use start_ocsf_pipelines.py to resume afterward.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name",  "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database", "ocsf",     "Gold Database")
dbutils.widgets.dropdown("dry_run", "NO", ["YES", "NO"], "Dry Run (YES = preview only)")

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import time

w = WorkspaceClient()

CATALOG  = dbutils.widgets.get("catalog_name").strip()
SCHEMA   = dbutils.widgets.get("gold_database").strip()
dry_run  = dbutils.widgets.get("dry_run") == "YES"

print(f"Catalog:  {CATALOG}")
print(f"Database: {SCHEMA}")
print(f"Dry run:  {dry_run}")

GOLD_TABLES = [
    "account_change",
    "api_activity",
    "authentication",
    "authorize_session",
    "data_security_finding",
    "datastore_activity",
    "detection_finding",
    "dhcp_activity",
    "dns_activity",
    "email_activity",
    "entity_management",
    "file_activity",
    "file_hosting_activity",
    "group_management",
    "http_activity",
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

# ── 1. Find pipeline IDs that have actually written to OCSF gold ──────────────

active_pipeline_ids = set()
for tbl in GOLD_TABLES:
    try:
        history = spark.sql(f"DESCRIBE HISTORY `{CATALOG}`.`{SCHEMA}`.`{tbl}` LIMIT 50")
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

# ── 2. Match pipeline IDs to pipeline objects ─────────────────────────────────

all_pipelines = list(w.pipelines.list_pipelines())
pipelines = [p for p in all_pipelines if p.pipeline_id in active_pipeline_ids]

print(f"\n{len(pipelines)} pipeline(s) confirmed writing to OCSF gold:")
for p in pipelines:
    print(f"  {p.pipeline_id}  {p.name}  [{p.state}]")

# COMMAND ----------

# ── 3. Stop all ───────────────────────────────────────────────────────────────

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

# ── 4. Poll until all stopped ─────────────────────────────────────────────────

def wait_for_all_stopped(pipeline_ids, timeout_sec=300):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        states = {pid: w.pipelines.get(pipeline_id=pid).state for pid in pipeline_ids}
        running = {pid: s for pid, s in states.items() if s.value not in ("IDLE", "FAILED", "DELETED")}
        if not running:
            print("✅ All pipelines stopped")
            return
        print(f"  waiting on {len(running)} pipeline(s)...")
        time.sleep(15)
    print("⚠️  Timeout — some pipelines may still be stopping")

if not dry_run:
    wait_for_all_stopped([p.pipeline_id for p in pipelines])
