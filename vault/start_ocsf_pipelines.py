# Databricks notebook source
"""
Sailfish — Start OCSF Gold Pipelines

Resumes all DLT pipelines whose name contains pipeline_filter and whose
pipeline spec targets the specified catalog and gold database.

Run this after DDL upgrades are complete. Use stop_ocsf_pipelines.py to stop
pipelines before maintenance.

Note: the pipeline_filter default is "Sailfish", matching pipelines deployed
from the current bundles. Pipelines deployed before the Sailfish rebrand are
named "DSL Lite - ..." — for those, set pipeline_filter to "DSL Lite" (or
redeploy to rename them). pause_resume_ocsf_pipelines.py matches by Delta
history/pipelineId and is unaffected by the name change.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name",      "dsl_lite", "Catalog")
dbutils.widgets.text("pipeline_filter",   "Sailfish", "Pipeline Name Filter")
dbutils.widgets.text("creator_user_name", "",         "Creator User/SP (blank = all)")
dbutils.widgets.dropdown("dry_run", "NO", ["YES", "NO"], "Dry Run (YES = preview only)")

# COMMAND ----------

from databricks.sdk import WorkspaceClient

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

# ── 2. Resume IDLE pipelines ──────────────────────────────────────────────────

for p in pipelines:
    state_val = p.state.value if p.state else None
    if state_val != "IDLE":
        print(f"  skipping ({p.state}): {p.name}")
        continue
    if dry_run:
        print(f"[DRY RUN] would resume: {p.name}")
    else:
        try:
            w.pipelines.start_update(pipeline_id=p.pipeline_id, full_refresh=False)
            print(f"  starting: {p.name}")
        except Exception as e:
            print(f"  ⚠️  {p.name}: {e}")
