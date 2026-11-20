# Databricks notebook source
"""
Sailfish — OCSF Liquid Clustering Setup

Applies liquid clustering (CLUSTER BY) to all OCSF gold tables.
Safe to run against existing tables — no data loss, no schema changes.

What this does:
  Sets CLUSTER BY so Delta physically co-locates similar values using a Hilbert curve,
  making multi-predicate queries (time + severity + activity) fast at scale.
  Max 4 columns recommended — more degrades Hilbert curve resolution.

  delta.dataSkippingStatsColumns is set explicitly on all 26 tables to:
    1. Ensure cluster keys beyond the default 32-column stats window have stats
    2. Add universal string labels (severity, activity_name, type_name, status) for
       string predicate pruning — analysts filter by name, not just ID
    3. Add metadata sub-fields (log_name, log_provider, log_source, product.name,
       product.vendor_name, reporter.*, event_code) for file pruning (confirmed working
       despite the metadata STRUCT containing ARRAY/VARIANT siblings)

Cluster key constraints (Delta hard limit — no workaround):
  Sub-fields of a STRUCT that contains ARRAY, MAP, or VARIANT at any depth cannot be
  used as cluster keys. Affected columns in this schema:

    metadata.*  — blocked for CLUSTER BY by: profiles: ARRAY<STRING>,
                  data_classifications: ARRAY<STRUCT>, tags: VARIANT
                  (metadata sub-fields CAN be in dataSkippingStatsColumns for pruning)
    device.*    — blocked by: groups: ARRAY<STRUCT<name, privileges, type, uid>>

  user.name, src_endpoint.ip, and query.hostname ARE cluster keys — their parent
  STRUCTs fall within the first 32 columns in every table that uses them.

OPTIMIZE:
  Set run_optimize=YES on the first run to rewrite files and bootstrap stats before
  CLUSTER BY is applied. After the initial run, leave run_optimize=NO — Predictive
  Optimization handles ongoing compaction automatically.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name", "sailfish", "Catalog")
dbutils.widgets.text("gold_database", "ocsf", "Gold Database")
dbutils.widgets.dropdown("run_optimize", "NO", ["YES", "NO"], "Run OPTIMIZE before CLUSTER BY (YES on first run)")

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
# MAGIC All tables cluster on `time`. Tables with endpoint IPs add those as additional keys (max 4 total).
# MAGIC
# MAGIC **Why not `metadata.*` as cluster keys?**
# MAGIC Delta cannot cluster on sub-fields of a STRUCT containing `ARRAY` or `VARIANT`.
# MAGIC `metadata` has `profiles: ARRAY<STRING>` and `tags: VARIANT`. However,
# MAGIC `metadata.log_name`, `metadata.log_provider`, and `metadata.reporter.name` CAN be
# MAGIC added to `dataSkippingStatsColumns` for file-level pruning.
# MAGIC
# MAGIC | Group | Cluster keys |
# MAGIC |-------|-------------|
# MAGIC | Tables with src + dst endpoint + user (authentication, authorize_session) | `time`, `src_endpoint.ip`, `dst_endpoint.ip`, `user.name` |
# MAGIC | IAM tables with src endpoint + user (account_change, group_management, user_access) | `time`, `src_endpoint.ip`, `user.name` |
# MAGIC | entity_management | `time`, `src_endpoint.ip` |
# MAGIC | Network tables with src + dst endpoint | `time`, `src_endpoint.ip`, `dst_endpoint.ip` |
# MAGIC | dns_activity | `time`, `src_endpoint.ip`, `dst_endpoint.ip`, `query.hostname` |
# MAGIC | file_activity | `time`, `file.path` |
# MAGIC | process_activity | `time`, `process.name` |
# MAGIC | scheduled_job_activity | `time`, `job.name` |
# MAGIC | kernel_extension_activity | `time`, `driver.file.path` |
# MAGIC | script_activity, vulnerability_finding, base_event | `time` |

# COMMAND ----------

CLUSTER_CONFIG = {

    # ── Identity & Access Management (category_uid: 3) ───────────────────────
    # authentication/authorize_session have both src + dst endpoint
    # account_change/entity_management/group_management/user_access: src only

    "account_change":    ["time", "src_endpoint.ip", "user.name"],
    "authentication":    ["time", "src_endpoint.ip", "dst_endpoint.ip", "user.name"],
    "authorize_session": ["time", "src_endpoint.ip", "dst_endpoint.ip", "user.name"],
    "entity_management": ["time", "src_endpoint.ip"],
    "group_management":  ["time", "src_endpoint.ip", "user.name"],
    "user_access":       ["time", "src_endpoint.ip", "user.name"],

    # ── Network Activity (category_uid: 4) ────────────────────────────────────

    "network_activity":  ["time", "src_endpoint.ip", "dst_endpoint.ip"],
    "http_activity":     ["time", "src_endpoint.ip", "dst_endpoint.ip"],
    "dns_activity":      ["time", "src_endpoint.ip", "dst_endpoint.ip", "query.hostname"],
    "dhcp_activity":     ["time", "src_endpoint.ip", "dst_endpoint.ip"],
    "ftp_activity":      ["time", "src_endpoint.ip", "dst_endpoint.ip"],
    "ssh_activity":      ["time", "src_endpoint.ip", "dst_endpoint.ip"],
    "email_activity":    ["time", "src_endpoint.ip", "dst_endpoint.ip"],

    # ── System Activity (category_uid: 1) ─────────────────────────────────────
    # No endpoint fields

    "file_activity":             ["time", "file.path"],
    "process_activity":          ["time", "process.name"],
    "script_activity":           ["time"],
    "scheduled_job_activity":    ["time", "job.name"],
    "kernel_extension_activity": ["time", "driver.file.path"],

    # ── Findings (category_uid: 2) ────────────────────────────────────────────
    # detection_finding: src only; data_security_finding: src + dst; vulnerability_finding: no endpoint

    "detection_finding":     ["time", "src_endpoint.ip"],
    "incident_finding":      ["time", "src_endpoint.ip"],
    "data_security_finding": ["time", "src_endpoint.ip", "dst_endpoint.ip"],
    "vulnerability_finding": ["time"],

    # ── Application Activity (category_uid: 6) ────────────────────────────────

    "api_activity":          ["time", "src_endpoint.ip", "dst_endpoint.ip"],
    "datastore_activity":    ["time", "src_endpoint.ip", "dst_endpoint.ip"],
    "file_hosting_activity": ["time", "src_endpoint.ip", "dst_endpoint.ip"],

    # ── Uncategorized (category_uid: 0) ───────────────────────────────────────
    # base_event: generic catch-all, no endpoint fields. device.* is blocked
    # (groups ARRAY); metadata.log_name / log_provider are in METADATA_STATS for pruning.

    "base_event":            ["time"],
}

# Added to every table's dataSkippingStatsColumns alongside the cluster keys.
# These metadata sub-fields work for file-level pruning even though they cannot be
# used as cluster keys (metadata STRUCT contains ARRAY/VARIANT siblings).
METADATA_STATS = [
    # ── Universal cluster key ─────────────────────────────────────────────────────
    "time",
    # ── Common filter columns present in all 26 tables ───────────────────────────
    "severity_id",
    "severity",
    "activity_id",
    "activity_name",
    "dsl_id",
    "type_uid",
    "type_name",
    "status",
    "status_id",
    "action",
    "action_id",
    "disposition",
    "disposition_id",
    # ── Metadata sub-fields (stats only — metadata STRUCT has ARRAY/VARIANT) ──────
    "metadata.log_name",
    "metadata.log_provider",
    "metadata.log_source",
    "metadata.product.name",
    "metadata.product.vendor_name",
    "metadata.reporter.name",
    "metadata.reporter.org.name",
    "metadata.reporter.org.ou_name",
    "metadata.event_code",
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Set dataSkippingStatsColumns
# MAGIC
# MAGIC Sets explicit stats for all 26 tables: cluster keys + extended filter columns.
# MAGIC Cluster keys are all flat primitives. Universal string labels (severity, activity_name,
# MAGIC type_name) are included so string predicates prune files without requiring analysts to
# MAGIC filter by ID. Metadata sub-fields support source-based pruning despite sitting in a
# MAGIC STRUCT with ARRAY/VARIANT siblings.

# COMMAND ----------

# Tables not created yet (e.g. a class added after this environment was built) are skipped;
# create them first (see the create_ocsf_tables.py header), then rerun this notebook.
_existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN `{catalog_name}`.`{gold_database}`").collect()}
TABLES = {t: c for t, c in CLUSTER_CONFIG.items() if t in _existing}
if set(CLUSTER_CONFIG) - _existing:
    print(f"Skipping table(s) not created yet: {', '.join(sorted(set(CLUSTER_CONFIG) - _existing))}\n")
print("Setting dataSkippingStatsColumns...\n")
for table, cluster_cols in TABLES.items():
    fq         = f"`{catalog_name}`.`{gold_database}`.{table}"
    stats_cols = list(dict.fromkeys(cluster_cols + METADATA_STATS))
    stats_list = ",".join(stats_cols)
    try:
        spark.sql(
            f"ALTER TABLE {fq} SET TBLPROPERTIES "
            f"('delta.dataSkippingStatsColumns' = '{stats_list}')"
        )
        print(f"  ✅ {table}")
    except Exception as e:
        print(f"  ⚠️  {table}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — OPTIMIZE (first run only)
# MAGIC
# MAGIC Run with `run_optimize = YES` on the first execution to rewrite existing files so
# MAGIC stats are collected for all cluster key columns before `CLUSTER BY` is applied.
# MAGIC After the initial run, leave `run_optimize = NO`.

# COMMAND ----------

if run_optimize:
    print("Running OPTIMIZE on all tables...\n")
    for table in TABLES:
        fq = f"`{catalog_name}`.`{gold_database}`.{table}"
        try:
            spark.sql(f"OPTIMIZE {fq}")
            print(f"  ✅ {table}")
        except Exception as e:
            print(f"  ❌ {table}: {e}")
else:
    print("OPTIMIZE skipped (run_optimize = NO).")
    print("If CLUSTER BY fails with MISSING_STATS below, re-run with run_optimize = YES.")

# COMMAND ----------

# MAGIC %md ## Step 3 — Apply CLUSTER BY

# COMMAND ----------

errors = []

for table, cluster_cols in TABLES.items():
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
    print("\nIf errors are MISSING_STATS: re-run with run_optimize = YES.")
else:
    print(f"\n✅ All {len(TABLES)} tables configured")
