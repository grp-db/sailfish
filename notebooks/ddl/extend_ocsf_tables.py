# Databricks notebook source
"""
Sailfish — Customer DDL Extensions

Applies customer-specific schema extensions to existing OCSF gold tables.
Uses ALTER TABLE (non-destructive) — safe to run at any time without touching
the base table DDL or risking data loss.

Supports three extension types (all defined in a single YAML file):

  new_tables:       Create net-new tables outside the base OCSF schema
  extend_all_tables: Add columns or update comments on every OCSF table
  extend_tables:    Add columns or update comments on specific tables

YAML format reference:
  .agents/skills/sailfish/SKILL.md (Customer-Specific OCSF Columns) and ocsf/extensions/ocsf_extensions_example.yaml
  ocsf/extensions/<customer>/extensions.yaml

Operations are idempotent:
  - ADD COLUMNS is skipped silently if the column already exists
  - ALTER COLUMN COMMENT overwrites in place (safe to repeat)
  - CREATE OR REPLACE TABLE in new_tables will drop/recreate — use with care
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name",            "sailfish",  "Catalog")
dbutils.widgets.text("gold_database",           "ocsf",      "Gold Database")
dbutils.widgets.text("customer_extensions_path", "",         "Path to customer extensions YAML")

# COMMAND ----------

catalog_name  = dbutils.widgets.get("catalog_name").strip()
gold_database = dbutils.widgets.get("gold_database").strip()
ext_path      = dbutils.widgets.get("customer_extensions_path").strip()

if not ext_path:
    raise ValueError("customer_extensions_path is required. Set it to the absolute path of the customer extensions YAML file.")

print(f"Catalog:    {catalog_name}")
print(f"Database:   {gold_database}")
print(f"Extensions: {ext_path}")

# COMMAND ----------

from yaml import safe_load as _yaml_load

try:
    with open(ext_path) as _f:
        ext = _yaml_load(_f) or {}
    print(f"✅ Loaded extensions from {ext_path}")
except Exception as e:
    raise Exception(f"❌ Failed to load extensions from {ext_path}: {e}")

# COMMAND ----------

def _q(s):
    return str(s).replace("'", "''")

def _add_field(fq, field, table=None):
    col = f"{field['name']} {field['type']}"
    if field.get("comment"):
        col += f" COMMENT '{_q(field['comment'])}'"
    try:
        spark.sql(f"ALTER TABLE {fq} ADD COLUMNS ({col})")
        print(f"  + {table or fq}.{field['name']}")
    except Exception as e:
        if "FIELD_ALREADY_EXISTS" in str(e) or "already exists" in str(e).lower():
            print(f"  SKIP {table or fq}.{field['name']} (already exists)")
        else:
            raise

def _update_comment(fq, fname, comment, table=None):
    try:
        spark.sql(f"ALTER TABLE {fq} ALTER COLUMN {fname} COMMENT '{_q(comment)}'")
        print(f"  comment {table or fq}.{fname}")
    except Exception as e:
        print(f"  SKIP {table or fq}.{fname} comment update: {e}")

_OCSF_BASE_TABLES = {
    'account_change', 'api_activity', 'authentication', 'authorize_session', 'base_event',
    'data_security_finding', 'datastore_activity', 'detection_finding',
    'dhcp_activity', 'dns_activity', 'email_activity', 'entity_management',
    'file_activity', 'file_hosting_activity', 'ftp_activity', 'group_management', 'http_activity',
    'incident_finding', 'kernel_extension_activity', 'network_activity', 'process_activity',
    'scheduled_job_activity', 'script_activity', 'ssh_activity',
    'user_access', 'vulnerability_finding',
}

def _list_gold_tables():
    all_ocsf = _OCSF_BASE_TABLES | set((ext.get("new_tables") or {}).keys())
    in_list = ", ".join(f"'{t}'" for t in sorted(all_ocsf))
    return [r.table_name for r in spark.sql(
        f"SELECT table_name FROM `{catalog_name}`.information_schema.tables "
        f"WHERE table_schema = '{_q(gold_database)}' AND table_type = 'MANAGED' "
        f"AND table_name IN ({in_list})"
    ).collect()]

# COMMAND ----------

# MAGIC %md ## 1. new_tables
# MAGIC Creates net-new tables not in the base OCSF schema.
# MAGIC Uses `CREATE OR REPLACE TABLE` — will drop and recreate if the table exists.

# COMMAND ----------

for tbl, defn in (ext.get("new_tables") or {}).items():
    db   = defn.get("database", gold_database)
    cols = ", ".join(
        f"{f['name']} {f['type']}" + (f" COMMENT '{_q(f['comment'])}'" if f.get("comment") else "")
        for f in (defn.get("fields") or [])
    )
    using = defn.get("using", "delta")
    props = ""
    if defn.get("tblproperties"):
        props = " TBLPROPERTIES (" + ", ".join(f"'{k}' = '{v}'" for k, v in defn["tblproperties"].items()) + ")"
    spark.sql(f"CREATE OR REPLACE TABLE `{catalog_name}`.`{db}`.`{tbl}` ({cols}) USING {using}{props}")
    print(f"  CREATE {tbl}")

# COMMAND ----------

# MAGIC %md ## 2. extend_all_tables
# MAGIC Fans out to every managed OCSF table in the gold database.

# COMMAND ----------

universal = ext.get("extend_all_tables") or {}
if universal:
    gold_tbls = _list_gold_tables()
    print(f"extend_all_tables → {len(gold_tbls)} table(s)")
    for tbl in gold_tbls:
        fq = f"`{catalog_name}`.`{gold_database}`.`{tbl}`"
        print(f"── {tbl}")
        for field in (universal.get("add_fields") or []):
            _add_field(fq, field, table=tbl)
        for fname, cmt in (universal.get("update_comments") or {}).items():
            _update_comment(fq, fname, cmt, table=tbl)
else:
    print("No extend_all_tables entries.")

# COMMAND ----------

# MAGIC %md ## 3. extend_tables
# MAGIC Per-table column additions and comment updates.

# COMMAND ----------

per_table = ext.get("extend_tables") or {}
if per_table:
    for tbl, changes in per_table.items():
        fq = f"`{catalog_name}`.`{gold_database}`.`{tbl}`"
        print(f"── {tbl}")
        for field in (changes.get("add_fields") or []):
            _add_field(fq, field, table=tbl)
        for fname, cmt in (changes.get("update_comments") or {}).items():
            _update_comment(fq, fname, cmt, table=tbl)
else:
    print("No extend_tables entries.")

# COMMAND ----------

print("✅ Customer DDL extensions applied.")
