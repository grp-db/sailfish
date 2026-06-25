# Databricks notebook source
"""
DSL Lite / SAILFISH — OCSF Liquid Clustering Setup

Applies liquid clustering (CLUSTER BY) to all OCSF gold tables.
Safe to run against existing tables — no data loss, no schema changes.

What this does:
  Sets CLUSTER BY so Delta physically co-locates similar values using a Hilbert curve,
  making multi-predicate queries (time + severity + activity) fast at scale.
  Max 4 columns recommended — more degrades Hilbert curve resolution.

  delta.dataSkippingStatsColumns is set explicitly on all 23 tables to:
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

  user.name is NOT a cluster key — the user STRUCT sits at position 35-43 in IAM
  tables, beyond the first-32 stats window, with no reliable path to bootstrap stats.
  status_id is used as the 4th key for IAM tables instead.

  src_endpoint.ip and query.hostname ARE cluster keys — their parent STRUCTs fall
  within the first 32 columns in every table that uses them.

OPTIMIZE:
  Set run_optimize=YES on the first run to rewrite files and bootstrap stats before
  CLUSTER BY is applied. After the initial run, leave run_optimize=NO — Predictive
  Optimization handles ongoing compaction automatically.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name", "dsl_lite", "Catalog")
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
# MAGIC All tables share 2 common keys, then add 2 table-specific keys (max 4 total).
# MAGIC
# MAGIC **Why not `user.name`?**
# MAGIC The `user` STRUCT sits at position 35–43 in IAM tables, beyond the default first-32
# MAGIC stats window. `status_id` is used as the 4th key instead.
# MAGIC
# MAGIC **Why not `metadata.*` as cluster keys?**
# MAGIC Delta cannot cluster on sub-fields of a STRUCT containing `ARRAY` or `VARIANT`.
# MAGIC `metadata` has `profiles: ARRAY<STRING>` and `tags: VARIANT`. However,
# MAGIC `metadata.log_name`, `metadata.log_provider`, and `metadata.reporter.name` CAN be
# MAGIC added to `dataSkippingStatsColumns` for file-level pruning.
# MAGIC
# MAGIC **Why `src_endpoint.ip` and `query.hostname`?**
# MAGIC Their parent STRUCTs are within the first 32 columns in every table that uses them.
# MAGIC
# MAGIC | Common keys (all 23 tables) | Rationale |
# MAGIC |-----------------------------|-----------|
# MAGIC | `time` | Every security query filters by time |
# MAGIC | `severity_id` | Triage filter — universal across all OCSF classes |
# MAGIC
# MAGIC | Category | Key 3 | Key 4 | Rationale |
# MAGIC |----------|-------|-------|-----------|
# MAGIC | IAM (3xxx) | `activity_id` | `status_id` | What + success/failure |
# MAGIC | Network (4xxx) | `activity_id` | `src_endpoint.ip` | What + source IP |
# MAGIC | DNS | `activity_id` | `query.hostname` | What + queried hostname |
# MAGIC | System Activity (1xxx) | `activity_id` | `status_id` | What + success/failure (all system tables including kernel_extension_activity) |
# MAGIC | Findings (2xxx) | `activity_id` | `status_id` | What + New/In Progress/Resolved (disposition_id covered via METADATA_STATS) |
# MAGIC | Application Activity (6xxx) | `activity_id` | `src_endpoint.ip` | What + caller IP |

# COMMAND ----------

CLUSTER_CONFIG = {

    # ── Identity & Access Management (category_uid: 3) ───────────────────────
    # user STRUCT is at pos 35-43 — beyond first-32 stats window; use status_id

    "account_change":    ["time", "severity_id", "activity_id", "status_id"],
    "authentication":    ["time", "severity_id", "activity_id", "status_id"],
    "authorize_session": ["time", "severity_id", "activity_id", "status_id"],
    "entity_management": ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@30
    "group_management":  ["time", "severity_id", "activity_id", "status_id"],
    "user_access":       ["time", "severity_id", "activity_id", "status_id"],

    # ── Network Activity (category_uid: 4) ────────────────────────────────────
    # src_endpoint parent STRUCT is within first 32 in all network tables

    "network_activity":  ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@27
    "http_activity":     ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@31
    "dns_activity":      ["time", "severity_id", "activity_id", "query.hostname"],   # query@23
    "dhcp_activity":     ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@28
    "ssh_activity":      ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@28
    "email_activity":    ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@28

    # ── System Activity (category_uid: 1) ─────────────────────────────────────

    "file_activity":             ["time", "severity_id", "activity_id", "status_id"],
    "process_activity":          ["time", "severity_id", "activity_id", "status_id"],
    "script_activity":           ["time", "severity_id", "activity_id", "status_id"],
    "scheduled_job_activity":    ["time", "severity_id", "activity_id", "status_id"],
    "kernel_extension_activity": ["time", "severity_id", "activity_id", "status_id"],

    # ── Findings (category_uid: 2) ────────────────────────────────────────────

    "detection_finding":     ["time", "severity_id", "activity_id", "status_id"],
    "data_security_finding": ["time", "severity_id", "activity_id", "status_id"],
    "vulnerability_finding": ["time", "severity_id", "activity_id", "status_id"],

    # ── Application Activity (category_uid: 6) ────────────────────────────────

    "api_activity":          ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@28
    "datastore_activity":    ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@30
    "file_hosting_activity": ["time", "severity_id", "activity_id", "src_endpoint.ip"],  # src_endpoint@25
}

# Added to every table's dataSkippingStatsColumns alongside the cluster keys.
# These metadata sub-fields work for file-level pruning even though they cannot be
# used as cluster keys (metadata STRUCT contains ARRAY/VARIANT siblings).
METADATA_STATS = [
    # ── Universal cluster key columns (explicit for clarity; deduped at runtime) ──
    "time",
    "severity_id",
    "activity_id",
    # ── Universal scalar labels ───────────────────────────────────────────────────
    "dsl_id",
    "severity",
    "activity_name",
    "type_name",
    "type_uid",
    "status",
    "status_id",
    "action",
    "action_id",
    "disposition",
    "disposition_id",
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
# MAGIC Sets explicit stats for all 23 tables: cluster keys + extended filter columns.
# MAGIC Cluster keys are all flat primitives. Universal string labels (severity, activity_name,
# MAGIC type_name) are included so string predicates prune files without requiring analysts to
# MAGIC filter by ID. Metadata sub-fields support source-based pruning despite sitting in a
# MAGIC STRUCT with ARRAY/VARIANT siblings.

# COMMAND ----------

print("Setting dataSkippingStatsColumns...\n")
for table, cluster_cols in CLUSTER_CONFIG.items():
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
    for table in CLUSTER_CONFIG:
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
    print("\nIf errors are MISSING_STATS: re-run with run_optimize = YES.")
else:
    print(f"\n✅ All {len(CLUSTER_CONFIG)} tables configured")
