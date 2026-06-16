# Databricks notebook source
"""
DSL Lite / SAILFISH — OCSF Liquid Clustering Setup

Applies liquid clustering (CLUSTER BY) to all OCSF gold tables.
Safe to run against existing tables — no data loss, no schema changes.

What this does:
  Sets CLUSTER BY so Delta physically co-locates similar values using a Hilbert curve,
  making multi-predicate queries (time + severity + activity + user/IP) fast at scale.
  Max 4 columns recommended — more degrades Hilbert curve resolution.

  With Predictive Optimization enabled on Unity Catalog, there is no 32-column stats
  limit — PO intelligently selects stats columns based on query patterns. Do NOT set
  delta.dataSkippingStatsColumns manually; it restricts what PO can manage.
  This notebook UNSETs that property on all tables if previously set.

Cluster key constraints (Delta hard limit — no workaround):
  Sub-fields of a STRUCT that contains ARRAY, MAP, or VARIANT at any depth cannot be
  used as cluster keys because Delta cannot collect min/max statistics on those columns.
  Affected columns in this schema:

    metadata.*  — blocked by 3 fields inside the metadata STRUCT:
      profiles:             ARRAY<STRING>       (OCSF profile tags applied to the event)
      data_classifications: ARRAY<STRUCT<...>>  (data classification labels)
      tags:                 VARIANT             (flexible key-value tagging)
    Removing or moving those 3 fields out of metadata would unblock all metadata.*
    paths (log_name, reporter.name, etc.) for clustering with no other DDL changes.

    device.*  — blocked by:
      groups: ARRAY<STRUCT<name, privileges, type, uid>>

  Safe dot-notation paths (parent STRUCT has only primitives — no ARRAY/VARIANT):
    user.name, src_endpoint.ip, dst_endpoint.ip, query.hostname

OPTIMIZE:
  Set run_optimize=YES on first run to rewrite existing files and bootstrap cluster key
  stats before CLUSTER BY is applied. OPTIMIZE runs before CLUSTER BY in this notebook.
  After the initial run, leave run_optimize=NO — Predictive Optimization handles ongoing
  file compaction automatically.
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
# MAGIC **Why not `metadata.log_name` / `metadata.reporter.name`?**
# MAGIC Delta cannot cluster on sub-fields of a STRUCT that contains `ARRAY` or `VARIANT`
# MAGIC at any depth. The `metadata` STRUCT has `profiles: ARRAY<STRING>`,
# MAGIC `data_classifications: ARRAY<STRUCT<...>>`, and `tags: VARIANT`,
# MAGIC which blocks all `metadata.*` paths. `device.*` is similarly blocked (`groups: ARRAY<...>`).
# MAGIC
# MAGIC | Common keys (all 23 tables) | Rationale |
# MAGIC |-----------------------------|-----------|
# MAGIC | `time` | Every security query filters by time — always first |
# MAGIC | `severity_id` | Triage filter (Critical/High events) — universal across all OCSF classes |
# MAGIC
# MAGIC | Category | Key 3 | Key 4 | Rationale |
# MAGIC |----------|-------|-------|-----------|
# MAGIC | IAM (3xxx) | `activity_id` | `user.name` | What operation + who |
# MAGIC | Network (4xxx) | `activity_id` | `src_endpoint.ip` | What + source IP threat hunting |
# MAGIC | DNS | `activity_id` | `query.hostname` | What + queried hostname |
# MAGIC | SSH | `activity_id` | `user.name` | SSH is user-centric |
# MAGIC | System Activity (1xxx) | `activity_id` | `status_id` | What + success/failure (`device.*` blocked) |
# MAGIC | Findings (2xxx) | `disposition_id` | `activity_id` | Detected/Blocked/Remediated + operation |
# MAGIC | Application Activity (6xxx) | `activity_id` | `src_endpoint.ip` | What + caller IP |

# COMMAND ----------

CLUSTER_CONFIG = {

    # ── Identity & Access Management (category_uid: 3) ───────────────────────
    # Key 3: activity_id (create/modify/delete/lock)  Key 4: user.name (who)

    "account_change":    ["time", "severity_id", "activity_id", "user.name"],
    "authentication":    ["time", "severity_id", "activity_id", "user.name"],
    "authorize_session": ["time", "severity_id", "activity_id", "user.name"],
    "entity_management": ["time", "severity_id", "activity_id", "src_endpoint.ip"],
    "group_management":  ["time", "severity_id", "activity_id", "user.name"],
    "user_access":       ["time", "severity_id", "activity_id", "user.name"],

    # ── Network Activity (category_uid: 4) ────────────────────────────────────
    # Key 3: activity_id (allowed/denied/etc)  Key 4: source IP or queried hostname

    "network_activity":  ["time", "severity_id", "activity_id", "src_endpoint.ip"],
    "http_activity":     ["time", "severity_id", "activity_id", "src_endpoint.ip"],
    "dns_activity":      ["time", "severity_id", "activity_id", "query.hostname"],
    "dhcp_activity":     ["time", "severity_id", "activity_id", "src_endpoint.ip"],
    "ssh_activity":      ["time", "severity_id", "activity_id", "src_endpoint.ip"],
    "email_activity":    ["time", "severity_id", "activity_id", "src_endpoint.ip"],

    # ── System Activity (category_uid: 1) ─────────────────────────────────────
    # device.* blocked (groups: ARRAY) — use status_id (success/failure) as 4th key

    "file_activity":             ["time", "severity_id", "activity_id", "status_id"],
    "process_activity":          ["time", "severity_id", "activity_id", "status_id"],
    "script_activity":           ["time", "severity_id", "activity_id", "status_id"],
    "scheduled_job_activity":    ["time", "severity_id", "activity_id", "status_id"],
    "kernel_extension_activity": ["time", "severity_id", "activity_id", "type_uid"],  # no status_id

    # ── Findings (category_uid: 2) ────────────────────────────────────────────
    # severity_id already common — use disposition_id (detected/blocked/remediated) + activity_id

    "detection_finding":     ["time", "severity_id", "disposition_id", "activity_id"],
    "data_security_finding": ["time", "severity_id", "disposition_id", "activity_id"],
    "vulnerability_finding": ["time", "severity_id", "disposition_id", "activity_id"],

    # ── Application Activity (category_uid: 6) ────────────────────────────────
    # Key 3: activity_id  Key 4: src_endpoint.ip (caller IP)

    "api_activity":          ["time", "severity_id", "activity_id", "src_endpoint.ip"],
    "datastore_activity":    ["time", "severity_id", "activity_id", "src_endpoint.ip"],
    "file_hosting_activity": ["time", "severity_id", "activity_id", "src_endpoint.ip"],
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Unset dataSkippingStatsColumns
# MAGIC
# MAGIC Predictive Optimization intelligently manages stats with no 32-column limit.
# MAGIC Manually setting `delta.dataSkippingStatsColumns` overrides PO and restricts
# MAGIC which columns get stats. Unset it on all tables so PO takes full control.

# COMMAND ----------

print("Unsetting dataSkippingStatsColumns (returning stats management to Predictive Optimization)...\n")
for table in CLUSTER_CONFIG:
    fq = f"`{catalog_name}`.`{gold_database}`.{table}"
    try:
        spark.sql(f"ALTER TABLE {fq} UNSET TBLPROPERTIES IF EXISTS ('delta.dataSkippingStatsColumns')")
        print(f"  ✅ {table}")
    except Exception as e:
        print(f"  ⚠️  {table}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — OPTIMIZE (first run only)
# MAGIC
# MAGIC Run with `run_optimize = YES` on the first execution to rewrite existing files so
# MAGIC Predictive Optimization can collect stats for all columns — including cluster keys
# MAGIC — before `CLUSTER BY` is applied. After the initial run leave this `NO`; PO handles
# MAGIC ongoing compaction automatically.

# COMMAND ----------

if run_optimize:
    print("Running OPTIMIZE on all tables (bootstrapping stats for cluster keys)...\n")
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
    print("\nIf errors are MISSING_STATS: re-run this notebook with run_optimize = YES.")
else:
    print(f"\n✅ All {len(CLUSTER_CONFIG)} tables configured")
