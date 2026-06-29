# Databricks notebook source
"""
DSL Lite / SAILFISH — Start OCSF Gold Pipelines

Resumes all DLT pipelines whose name contains pipeline_filter and whose
pipeline spec targets the specified catalog and gold database.

Run this after DDL upgrades are complete. Use stop_ocsf_pipelines.py to stop
pipelines before maintenance.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name",    "dsl_lite",  "Catalog")
dbutils.widgets.text("gold_database",   "ocsf",      "Gold Database")
dbutils.widgets.text("pipeline_filter", "DSL Lite",  "Pipeline Name Filter")
dbutils.widgets.dropdown("dry_run", "NO", ["YES", "NO"], "Dry Run (YES = preview only)")

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

CATALOG         = dbutils.widgets.get("catalog_name").strip()
SCHEMA          = dbutils.widgets.get("gold_database").strip()
pipeline_filter = dbutils.widgets.get("pipeline_filter").strip()
dry_run         = dbutils.widgets.get("dry_run") == "YES"

print(f"Catalog:  {CATALOG}")
print(f"Schema:   {SCHEMA}")
print(f"Filter:   '{pipeline_filter}'")
print(f"Dry run:  {dry_run}")

# COMMAND ----------

# ── 1. Find matching pipelines ────────────────────────────────────────────────

all_pipelines = list(w.pipelines.list_pipelines())
pipelines = []
for p in all_pipelines:
    if pipeline_filter.lower() not in (p.name or "").lower():
        continue
    spec = w.pipelines.get(pipeline_id=p.pipeline_id).spec
    if spec and spec.catalog == CATALOG and spec.target == SCHEMA:
        pipelines.append(p)

print(f"\n{len(pipelines)} pipeline(s) matching '{pipeline_filter}' writing to {CATALOG}.{SCHEMA}:")
for p in pipelines:
    print(f"  [{p.state}]  {p.name}  ({p.pipeline_id})")

# COMMAND ----------

# ── 2. Resume all ─────────────────────────────────────────────────────────────

for p in pipelines:
    if dry_run:
        print(f"[DRY RUN] would resume: {p.name}")
    else:
        try:
            w.pipelines.start_update(pipeline_id=p.pipeline_id, full_refresh=False)
            print(f"  starting: {p.name}")
        except Exception as e:
            print(f"  ⚠️  {p.name}: {e}")
