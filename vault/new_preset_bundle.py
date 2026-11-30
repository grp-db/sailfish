# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sailfish — New Preset Bundle
# MAGIC Creates a pipeline preset directory and a Declarative Automation Bundle scaffold (databricks.yml + resources/sdp.yml, schedule.yml, db.yml) for a new log source.
# MAGIC
# MAGIC | Widget | Example | Purpose |
# MAGIC |---|---|---|
# MAGIC | `REPO_ROOT` | `/Workspace/Users/me/sailfish` | Absolute path to the repo root |
# MAGIC | `SOURCE` | `aws` | Lowercase source identifier — used in file paths and bundle names |
# MAGIC | `SOURCE_TYPE` | `vpc_flowlogs` | Lowercase source type identifier — used in file paths and bundle names |
# MAGIC | `VENDOR` | `AWS` | Title label — replaces `<SOURCE>` in pipeline/bundle names |
# MAGIC | `LOG_TYPE` | `VPC Flow Logs` | Title label — replaces `<SOURCE_TYPE>` in pipeline/bundle names |

# COMMAND ----------

dbutils.widgets.text("REPO_ROOT",     "/Workspace/Users/me/sailfish", "Repo Root (absolute path)")
dbutils.widgets.text("SOURCE",        "aws",            "Source (lowercase, e.g. aws, gcp, okta)")
dbutils.widgets.text("SOURCE_TYPE",   "vpc_flowlogs",   "Source Type (lowercase, e.g. cloudtrail, vpc_flowlogs)")
dbutils.widgets.text("VENDOR",         "AWS",            "Vendor title (e.g. AWS, GCP, Okta)")
dbutils.widgets.text("LOG_TYPE",      "VPC Flow Logs",  "Log type title (e.g. VPC Flow Logs, CloudTrail, Guard Duty)")

# COMMAND ----------

from pathlib import Path
import shutil

repo_root      = Path(dbutils.widgets.get("REPO_ROOT"))
source         = dbutils.widgets.get("SOURCE").strip()
source_type    = dbutils.widgets.get("SOURCE_TYPE").strip()
vendor   = dbutils.widgets.get("VENDOR").strip()
log_type = dbutils.widgets.get("LOG_TYPE").strip()

assert source,    "SOURCE must not be empty"
assert source_type, "SOURCE_TYPE must not be empty"
assert vendor,    "VENDOR must not be empty"
assert log_type,  "LOG_TYPE must not be empty"

# COMMAND ----------

# ── Create directories and copy templates ──────────────────────────────────────

preset_dir  = repo_root / "pipelines" / "customers" / source / source_type
bundle_dir  = repo_root / "bundles"   / "customers" / source / source_type / "resources"

preset_dir.mkdir(parents=True, exist_ok=True)
bundle_dir.mkdir(parents=True, exist_ok=True)

templates = repo_root / "pipelines" / "templates"
bundle_templates = repo_root / "bundles" / "templates"

shutil.copy(templates       / "preset.yaml",     preset_dir  / "preset.yaml")
shutil.copy(bundle_templates / "databricks.yml", bundle_dir.parent / "databricks.yml")
shutil.copy(bundle_templates / "sdp.yml",        bundle_dir  / "sdp.yml")
shutil.copy(bundle_templates / "schedule.yml",   bundle_dir  / "schedule.yml")
shutil.copy(bundle_templates / "db.yml",         bundle_dir  / "db.yml")

# COMMAND ----------

# ── Replace placeholders ───────────────────────────────────────────────────────
# Order matters: replace longer tokens (<source_type>, <SOURCE_TYPE>) before
# shorter ones (<source>, <SOURCE>) to prevent partial matches.

def replace_placeholders(path: Path) -> None:
    text = path.read_text()
    text = text.replace("<source_type>", source_type)
    text = text.replace("<SOURCE_TYPE>", log_type)
    text = text.replace("<source>",      source)
    text = text.replace("<SOURCE>",      vendor)
    path.write_text(text)

replace_placeholders(bundle_dir.parent / "databricks.yml")
replace_placeholders(bundle_dir        / "sdp.yml")
replace_placeholders(bundle_dir        / "schedule.yml")
replace_placeholders(bundle_dir        / "db.yml")

# COMMAND ----------

print(f"Preset  : pipelines/customers/{source}/{source_type}/preset.yaml")
print(f"Bundle  : bundles/customers/{source}/{source_type}/databricks.yml")
print(f"Pipeline: bundles/customers/{source}/{source_type}/resources/sdp.yml")
print(f"Schedule: bundles/customers/{source}/{source_type}/resources/schedule.yml  (optional: uncomment in databricks.yml include)")
print(f"Schema  : bundles/customers/{source}/{source_type}/resources/db.yml  (optional: uncomment in databricks.yml include; needs bronze_catalog set)")
print()
print(f"Pipeline name will be: [<target>] Sailfish - {vendor} {log_type} (SDP)")
