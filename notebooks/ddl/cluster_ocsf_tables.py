# Databricks notebook source
"""
DSL Lite / SAILFISH — OCSF Liquid Clustering Setup

Applies liquid clustering (CLUSTER BY) to all OCSF gold tables.
Safe to run against existing tables — no data loss, no schema changes.

What this does:
  Sets CLUSTER BY so Delta physically co-locates similar values using a Hilbert curve,
  making multi-predicate queries (time + log_name + user/IP + hostname) fast at scale.
  Max 4 columns recommended — more degrades Hilbert curve resolution.

  Liquid clustering automatically tracks min/max stats for all cluster keys in every
  file, regardless of column position in the schema. This means metadata.log_name and
  other deeply nested columns in cluster_cols get proper data-skipping stats even if
  they are beyond the default 32-column window.

  Do NOT manually set delta.dataSkippingStatsColumns on a liquid-clustered table.
  Databricks manages those stats internally, and manually overriding the property
  causes it to merge with the default first-N behavior, pulling in ARRAY/MAP columns
  (like enrichments, observables) that don't support data skipping and break CLUSTER BY.

OPTIMIZE:
  If Databricks Predictive Optimization is enabled on the catalog, leave run_optimize=NO.
  Predictive Optimization schedules OPTIMIZE automatically as data accumulates.
  Only set run_optimize=YES to force an immediate rewrite of existing files
  (e.g. after a bulk backfill or initial table population).

Schema authority:
  Cluster columns are derived from notebooks/ddl/create_ocsf_tables.py.
  Notable constraints:
  - http_activity and dns_activity do NOT have actor.* or cloud.*
  - System Activity tables (1xxx) use device.* not src_endpoint.*/dst_endpoint.*
  - Cluster keys use at most 2-level dot notation (e.g. metadata.log_name).
    3-level paths such as actor.user.name are not supported as cluster keys.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name", "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database", "ocsf", "Gold Database")
dbutils.widgets.dropdown("run_optimize", "NO", ["YES", "NO"], "Run OPTIMIZE (leave NO if Predictive Optimization is enabled)")

# COMMAND ----------

catalog_name  = dbutils.widgets.get("catalog_name").strip()
gold_database = dbutils.widgets.get("gold_database").strip()
run_optimize  = dbutils.widgets.get("run_optimize") == "YES"

print(f"Catalog:  {catalog_name}")
print(f"Database: {gold_database}")
print(f"Optimize: {run_optimize}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clustering Configuration
# MAGIC
# MAGIC All tables share 3 common keys, then add one table-specific key (max 4 total):
# MAGIC
# MAGIC | Common keys (all tables) | Rationale |
# MAGIC |--------------------------|-----------|
# MAGIC | `time` | Every query filters by time — always first |
# MAGIC | `metadata.log_name` | Highest-cardinality source identifier (e.g. "ZIA-Firewall", "CloudTrail-Mgmt") |
# MAGIC | `metadata.reporter.name` | Pipeline instance — essential for multi-tenant deployments |
# MAGIC
# MAGIC The 4th key is the primary analytical pivot for each table category:
# MAGIC - **IAM**: `user.name` — who authenticated / was modified
# MAGIC - **Network**: `src_endpoint.ip` — source IP for threat hunting (DNS uses `query.hostname`)
# MAGIC - **System Activity**: `device.hostname` — affected endpoint
# MAGIC - **Findings**: `severity_id` — triage by severity
# MAGIC - **Application Activity**: `src_endpoint.ip` — caller source IP

# COMMAND ----------

CLUSTER_CONFIG = {

    # ── Identity & Access Management (category_uid: 3) ───────────────────────

    "account_change":    ["time", "metadata.log_name", "metadata.reporter.name", "user.name"],
    "authentication":    ["time", "metadata.log_name", "metadata.reporter.name", "user.name"],
    "authorize_session": ["time", "metadata.log_name", "metadata.reporter.name", "user.name"],
    "entity_management": ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],
    "group_management":  ["time", "metadata.log_name", "metadata.reporter.name", "user.name"],
    "user_access":       ["time", "metadata.log_name", "metadata.reporter.name", "user.name"],

    # ── Network Activity (category_uid: 4) ────────────────────────────────────

    "network_activity":  ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],
    "http_activity":     ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],
    "dns_activity":      ["time", "metadata.log_name", "metadata.reporter.name", "query.hostname"],
    "dhcp_activity":     ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],
    "ssh_activity":      ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],
    "email_activity":    ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],

    # ── System Activity (category_uid: 1) ─────────────────────────────────────
    # Uses device.* not src_endpoint.*/dst_endpoint.*

    "file_activity":             ["time", "metadata.log_name", "metadata.reporter.name", "device.hostname"],
    "process_activity":          ["time", "metadata.log_name", "metadata.reporter.name", "device.hostname"],
    "script_activity":           ["time", "metadata.log_name", "metadata.reporter.name", "device.hostname"],
    "scheduled_job_activity":    ["time", "metadata.log_name", "metadata.reporter.name", "device.hostname"],
    "kernel_extension_activity": ["time", "metadata.log_name", "metadata.reporter.name", "device.hostname"],

    # ── Findings (category_uid: 2) ────────────────────────────────────────────

    "detection_finding":     ["time", "metadata.log_name", "metadata.reporter.name", "severity_id"],
    "data_security_finding": ["time", "metadata.log_name", "metadata.reporter.name", "severity_id"],
    "vulnerability_finding": ["time", "metadata.log_name", "metadata.reporter.name", "severity_id"],

    # ── Application Activity (category_uid: 6) ────────────────────────────────

    "api_activity":          ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],
    "datastore_activity":    ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],
    "file_hosting_activity": ["time", "metadata.log_name", "metadata.reporter.name", "src_endpoint.ip"],
}

# COMMAND ----------

# MAGIC %md ## Apply CLUSTER BY

# COMMAND ----------

errors = []

for table, cluster_cols in CLUSTER_CONFIG.items():
    fq          = f"`{catalog_name}`.`{gold_database}`.{table}"
    cluster_csv = ", ".join(cluster_cols)
    try:
        spark.sql(f"ALTER TABLE {fq} CLUSTER BY ({cluster_csv})")
        print(f"  ✅ {table:40s}  CLUSTER BY ({cluster_csv})")
    except Exception as e:
        errors.append((table, str(e)))
        print(f"  ❌ {table}: {e}")

if errors:
    print(f"\n⚠️  {len(errors)} table(s) failed:")
    for tbl, err in errors:
        print(f"    {tbl}: {err}")
else:
    print(f"\n✅ All {len(CLUSTER_CONFIG)} tables configured")

# COMMAND ----------

# MAGIC %md
# MAGIC ## OPTIMIZE (optional)
# MAGIC
# MAGIC If **Predictive Optimization** is enabled on this catalog, leave `run_optimize = NO`.
# MAGIC Databricks will schedule OPTIMIZE automatically as new data lands.
# MAGIC
# MAGIC Set `run_optimize = YES` only if you need to force an immediate rewrite of existing
# MAGIC files — for example, after initial table population or a bulk backfill.
# MAGIC Liquid clustering OPTIMIZE is incremental — safe to interrupt and resume.

# COMMAND ----------

if run_optimize:
    print("Running OPTIMIZE on all clustered tables...")
    for table in CLUSTER_CONFIG.keys():
        fq = f"`{catalog_name}`.`{gold_database}`.{table}"
        try:
            spark.sql(f"OPTIMIZE {fq}")
            print(f"  ✅ {table}")
        except Exception as e:
            print(f"  ❌ {table}: {e}")
else:
    print("OPTIMIZE skipped (run_optimize = NO).")
    print("Predictive Optimization will handle file compaction automatically.")
