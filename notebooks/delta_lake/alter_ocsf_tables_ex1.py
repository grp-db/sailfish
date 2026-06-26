# Databricks notebook source
"""
DSL Lite / SAILFISH — OCSF Schema Upgrade

Applies incremental ALTER TABLE changes to existing OCSF gold tables.
Safe to re-run — columns that already exist are skipped silently.

Run this after any DSL Lite upgrade that adds new columns to the base OCSF DDL,
then follow with comment_ocsf_tables.py and cluster_ocsf_tables.py.

Execution order:
  1. custom_ocsf_tables_v1.py  (this notebook)
  2. comment_ocsf_tables.py
  3. cluster_ocsf_tables.py    (run_optimize=NO if Predictive Optimization is enabled)
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name",  "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database", "ocsf",     "Gold Database")

# COMMAND ----------

catalog_name  = dbutils.widgets.get("catalog_name").strip()
gold_database = dbutils.widgets.get("gold_database").strip()

print(f"Catalog:  {catalog_name}")
print(f"Database: {gold_database}")

# COMMAND ----------

def _alter(table, col_ddl):
    fq = f"`{catalog_name}`.`{gold_database}`.`{table}`"
    try:
        spark.sql(f"ALTER TABLE {fq} ADD COLUMN {col_ddl}")
        print(f"  + {table}.{col_ddl.split()[0]}")
    except Exception as e:
        if "FIELD_ALREADY_EXISTS" in str(e) or "already exists" in str(e).lower():
            print(f"  SKIP {table}.{col_ddl.split()[0]} (already exists)")
        else:
            raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Network tables — connection_info.tcp_flags

# COMMAND ----------

for tbl in ["dhcp_activity", "dns_activity", "http_activity", "network_activity", "ssh_activity"]:
    _alter(tbl, "connection_info.tcp_flags INT")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ssh_activity — traffic, client_hassh, server_hassh

# COMMAND ----------

_alter("ssh_activity", "traffic STRUCT<bytes: BIGINT, bytes_in: BIGINT, bytes_missed: BIGINT, bytes_out: BIGINT, chunks: BIGINT, chunks_in: BIGINT, chunks_out: BIGINT, packets: BIGINT, packets_in: BIGINT, packets_out: BIGINT>")
_alter("ssh_activity", "client_hassh STRUCT<algorithm: STRING, fingerprint: STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>>")
_alter("ssh_activity", "server_hassh STRUCT<algorithm: STRING, fingerprint: STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>>")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Findings — type_uid

# COMMAND ----------

for tbl in ["data_security_finding", "vulnerability_finding"]:
    _alter(tbl, "type_uid BIGINT")

# COMMAND ----------

# MAGIC %md
# MAGIC ## authorize_session — disposition fields

# COMMAND ----------

_alter("authorize_session", "disposition STRING")
_alter("authorize_session", "disposition_id INT")

# COMMAND ----------

# MAGIC %md
# MAGIC ## kernel_extension_activity — base_event + security_control fields

# COMMAND ----------

_alter("kernel_extension_activity", "message STRING")
_alter("kernel_extension_activity", "observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>>")
_alter("kernel_extension_activity", "enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>>")
_alter("kernel_extension_activity", "status STRING")
_alter("kernel_extension_activity", "status_code STRING")
_alter("kernel_extension_activity", "status_detail STRING")
_alter("kernel_extension_activity", "status_id INT")
_alter("kernel_extension_activity", "timezone_offset INT")
_alter("kernel_extension_activity", "action STRING")
_alter("kernel_extension_activity", "action_id INT")
_alter("kernel_extension_activity", "disposition STRING")
_alter("kernel_extension_activity", "disposition_id INT")

# COMMAND ----------

# MAGIC %md
# MAGIC ## All endpoint tables — src_endpoint.subnet_uid + dst_endpoint.subnet_uid

# COMMAND ----------

# Tables with both src_endpoint and dst_endpoint
for tbl in [
    "api_activity", "authentication", "authorize_session",
    "data_security_finding", "datastore_activity", "dhcp_activity",
    "dns_activity", "email_activity", "file_hosting_activity",
    "http_activity", "network_activity", "ssh_activity",
]:
    _alter(tbl, "src_endpoint.subnet_uid STRING")
    _alter(tbl, "dst_endpoint.subnet_uid STRING")

# Tables with src_endpoint only
for tbl in ["account_change", "detection_finding", "entity_management", "group_management", "user_access"]:
    _alter(tbl, "src_endpoint.subnet_uid STRING")

# COMMAND ----------

print("✅ OCSF schema upgrade complete.")
