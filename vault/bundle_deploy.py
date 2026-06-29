# Databricks notebook source
"""
DSL Lite / SAILFISH — Bundle Deploy

Discovers and deploys one or more customer pipeline bundles before resuming
OCSF gold pipelines after a DDL maintenance window.

Bundles are discovered under bundle_root matching the structure:
  bundles/customers/<source>/<source_type>/databricks.yml

Set filter to a comma-separated list of <source>/<source_type> paths to
deploy specific bundles, or leave blank to deploy all discovered bundles.

Examples:
  filter = ""                                            → deploy all
  filter = "zeek/conn"                                   → one bundle
  filter = "aws/vpc_flowlogs,okta/system_log,zeek/conn"  → multiple

The Databricks CLI is pre-installed on Databricks Runtime clusters and
authenticates automatically using the cluster's identity.
"""

# COMMAND ----------

dbutils.widgets.text("bundle_root",   "", "Bundle Root Path (bundles/customers/ abs path)")
dbutils.widgets.text("bundle_target", "prd", "Bundle Target")
dbutils.widgets.text("filter",        "", "Source/Type Filter (comma-separated, blank = all)")

# COMMAND ----------

import subprocess
import os

bundle_root  = dbutils.widgets.get("bundle_root").strip()
target       = dbutils.widgets.get("bundle_target").strip()
filter_paths = [f.strip() for f in dbutils.widgets.get("filter").split(",") if f.strip()]

print(f"Bundle root: {bundle_root}")
print(f"Target:      {target}")
print(f"Filter:      {filter_paths if filter_paths else 'none (all bundles)'}\n")

# COMMAND ----------

# Discover all databricks.yml files under bundle_root

bundle_dirs = []
for dirpath, _, files in os.walk(bundle_root):
    if "databricks.yml" in files:
        if not filter_paths or any(dirpath.endswith(f) for f in filter_paths):
            bundle_dirs.append(dirpath)

print(f"Found {len(bundle_dirs)} bundle(s) to deploy:")
for d in bundle_dirs:
    print(f"  {d}")

if not bundle_dirs:
    raise Exception("No bundles found — check bundle_root and filter values")

# COMMAND ----------

errors = []

for path in bundle_dirs:
    print(f"\nDeploying: {path}")
    result = subprocess.run(
        ["databricks", "bundle", "deploy", "-t", target],
        cwd=path,
        capture_output=True,
        text=True,
    )
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr)
        errors.append(path)
        print(f"  ❌ failed: {path}")
    else:
        print(f"  ✅ deployed: {path}")

# COMMAND ----------

if errors:
    raise Exception(f"Bundle deploy failed for {len(errors)} bundle(s): {errors}")

print(f"✅ All {len(bundle_dirs)} bundle(s) deployed successfully")
