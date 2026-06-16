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
# MAGIC **Cluster key selection rules:**
# MAGIC - Max 4 columns — more degrades Hilbert curve resolution
# MAGIC - Use at most 2-level dot notation (e.g. `metadata.log_name`, `src_endpoint.ip`)
# MAGIC   — liquid clustering does not support 3-level paths such as `actor.user.name`
# MAGIC - Liquid clustering automatically tracks min/max stats for all cluster keys in every
# MAGIC   file, so `metadata.log_name` gets proper data-skipping coverage even though it lives
# MAGIC   inside a struct beyond the default 32-column stats window
# MAGIC
# MAGIC **Per-category strategy:**
# MAGIC - IAM (3xxx): `time` + `metadata.log_name` + primary identity field + source IP
# MAGIC - Network (4xxx): `time` + src/dst IP or hostname + `metadata.log_name`
# MAGIC - System Activity (1xxx): `time` + `device.hostname` + `metadata.log_name` + severity
# MAGIC - Findings (2xxx): `time` + `severity_id` + `device.hostname` + `metadata.log_name`
# MAGIC - Application (6xxx): `time` + `src_endpoint.ip` + `metadata.log_name` + activity

# COMMAND ----------

CLUSTER_CONFIG = {

    # ── Identity & Access Management (category_uid: 3) ───────────────────────

    "account_change": {
        "cluster_cols": ["time", "metadata.log_name", "user.name", "src_endpoint.ip"],
    },
    "authentication": {
        "cluster_cols": ["time", "metadata.log_name", "user.name", "src_endpoint.ip"],
    },
    "authorize_session": {
        "cluster_cols": ["time", "metadata.log_name", "user.name", "src_endpoint.ip"],
    },
    "entity_management": {
        # actor.user.name is 3 levels deep — cluster by severity + source instead
        "cluster_cols": ["time", "metadata.log_name", "severity_id", "src_endpoint.ip"],
    },
    "group_management": {
        # actor.user.name is 3 levels deep — cluster by user.name (target) instead
        "cluster_cols": ["time", "metadata.log_name", "user.name", "severity_id"],
    },
    "user_access": {
        "cluster_cols": ["time", "metadata.log_name", "user.name", "src_endpoint.ip"],
    },

    # ── Network Activity (category_uid: 4) ────────────────────────────────────
    # NOTE: http_activity and dns_activity do NOT have actor.* or cloud.*

    "network_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "dst_endpoint.ip", "metadata.log_name"],
    },
    "http_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "dst_endpoint.ip", "metadata.log_name"],
    },
    "dns_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "query.hostname", "metadata.log_name"],
    },
    "dhcp_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "src_endpoint.mac", "metadata.log_name"],
    },
    "ssh_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "dst_endpoint.ip", "metadata.log_name"],
    },
    "email_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "metadata.log_name", "metadata.log_provider"],
    },

    # ── System Activity (category_uid: 1) ─────────────────────────────────────
    # Uses device.* not src_endpoint.*/dst_endpoint.*
    # actor.user.name is 3 levels deep — cluster by device.hostname + severity instead

    "file_activity": {
        "cluster_cols": ["time", "device.hostname", "metadata.log_name", "severity_id"],
    },
    "process_activity": {
        "cluster_cols": ["time", "device.hostname", "metadata.log_name", "severity_id"],
    },
    "script_activity": {
        "cluster_cols": ["time", "device.hostname", "metadata.log_name", "severity_id"],
    },
    "scheduled_job_activity": {
        "cluster_cols": ["time", "device.hostname", "metadata.log_name", "severity_id"],
    },
    "kernel_extension_activity": {
        "cluster_cols": ["time", "device.hostname", "metadata.log_name", "severity_id"],
    },

    # ── Findings (category_uid: 2) ────────────────────────────────────────────

    "detection_finding": {
        "cluster_cols": ["time", "severity_id", "device.hostname", "metadata.log_name"],
    },
    "data_security_finding": {
        "cluster_cols": ["time", "severity_id", "device.hostname", "metadata.log_name"],
    },
    "vulnerability_finding": {
        "cluster_cols": ["time", "severity_id", "device.hostname", "metadata.log_name"],
    },

    # ── Application Activity (category_uid: 6) ────────────────────────────────
    # actor.user.name is 3 levels deep — cluster by src_endpoint.ip + activity instead

    "api_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "metadata.log_name", "activity_id"],
    },
    "datastore_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "metadata.log_name", "activity_id"],
    },
    "file_hosting_activity": {
        "cluster_cols": ["time", "src_endpoint.ip", "metadata.log_name", "activity_id"],
    },
}

# COMMAND ----------

# MAGIC %md ## Apply CLUSTER BY

# COMMAND ----------

errors = []

for table, cfg in CLUSTER_CONFIG.items():
    fq          = f"`{catalog_name}`.`{gold_database}`.{table}"
    cluster_csv = ", ".join(cfg["cluster_cols"])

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
    for table in CLUSTER_CONFIG:
        fq = f"`{catalog_name}`.`{gold_database}`.{table}"
        try:
            spark.sql(f"OPTIMIZE {fq}")
            print(f"  ✅ {table}")
        except Exception as e:
            print(f"  ❌ {table}: {e}")
else:
    print("OPTIMIZE skipped (run_optimize = NO).")
    print("Predictive Optimization will handle file compaction automatically.")
