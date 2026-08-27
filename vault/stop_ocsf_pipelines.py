# Databricks notebook source
"""
Sailfish — Stop OCSF Gold Pipelines

Stops all DLT pipelines whose name contains pipeline_filter and whose
pipeline spec targets the specified catalog and gold database.

Run this before DDL upgrades (alter → comment → cluster → backfill) to avoid
Delta transaction conflicts. Use start_ocsf_pipelines.py to resume afterward.

Note: the pipeline_filter default is "Sailfish", matching pipelines deployed
from the current bundles. Pipelines deployed before the Sailfish rebrand are
named "DSL Lite - ..." — for those, set pipeline_filter to "DSL Lite" (or
redeploy to rename them). Verify the match count before running destructive
DDL; pause_resume_ocsf_pipelines.py matches by Delta history and is unaffected.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name",      "sailfish", "Catalog")
dbutils.widgets.text("pipeline_filter",   "Sailfish", "Pipeline Name Filter")
dbutils.widgets.text("creator_user_name", "",         "Creator User/SP (blank = all)")
dbutils.widgets.dropdown("dry_run", "NO", ["YES", "NO"], "Dry Run (YES = preview only)")

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import time

w = WorkspaceClient()

CATALOG            = dbutils.widgets.get("catalog_name").strip()
pipeline_filter    = dbutils.widgets.get("pipeline_filter").strip()
creator_user_name  = dbutils.widgets.get("creator_user_name").strip()
dry_run            = dbutils.widgets.get("dry_run") == "YES"

print(f"Catalog:  {CATALOG}")
print(f"Filter:   '{pipeline_filter}'")
print(f"Creator:  {creator_user_name or '(all)'}")
print(f"Dry run:  {dry_run}")

# COMMAND ----------

# ── 1. Find matching pipelines ────────────────────────────────────────────────

all_pipelines = list(w.pipelines.list_pipelines())
pipelines = []
for p in all_pipelines:
    if pipeline_filter.lower() not in (p.name or "").lower():
        continue
    detail = w.pipelines.get(pipeline_id=p.pipeline_id)
    if not (detail.spec and detail.spec.catalog == CATALOG):
        continue
    if creator_user_name and detail.creator_user_name != creator_user_name:
        continue
    pipelines.append(p)

print(f"\n{len(pipelines)} pipeline(s) matching '{pipeline_filter}' in catalog '{CATALOG}':")
for p in pipelines:
    print(f"  [{p.state}]  {p.name}  ({p.pipeline_id})")

# COMMAND ----------

# ── 2. Stop all active pipelines ─────────────────────────────────────────────

ACTIVE_STATES = {"RUNNING", "STARTING", "RECOVERING", "RESETTING", "DEPLOYING"}

for p in pipelines:
    state_val = p.state.value if p.state else None
    if state_val not in ACTIVE_STATES:
        print(f"  skipping ({p.state}): {p.name}")
        continue
    if dry_run:
        print(f"[DRY RUN] would stop ({p.state}): {p.name}")
    else:
        try:
            w.pipelines.stop(pipeline_id=p.pipeline_id)
            print(f"  stopping ({p.state}): {p.name}")
        except Exception as e:
            print(f"  ⚠️  {p.name}: {e}")

# COMMAND ----------

# ── 3. Poll until all stopped ─────────────────────────────────────────────────

def wait_for_all_stopped(pipeline_ids, timeout_sec=300):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        states = {pid: w.pipelines.get(pipeline_id=pid) for pid in pipeline_ids}
        running = {pid: p for pid, p in states.items() if p.state.value not in ("IDLE", "FAILED", "DELETED")}
        if not running:
            print("✅ All pipelines stopped")
            return
        for pid, p in running.items():
            print(f"  waiting: {p.name}  [{p.state}]")
        time.sleep(15)
    print("⚠️  Timeout — some pipelines may still be stopping")

if not dry_run:
    wait_for_all_stopped([p.pipeline_id for p in pipelines])
