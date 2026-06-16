# Databricks notebook source
"""
DSL Lite / SAILFISH — OCSF Liquid Clustering Setup

Applies liquid clustering (CLUSTER BY) to all OCSF gold tables.
Safe to run against existing tables — no data loss, no schema changes.

What this does:
  Sets CLUSTER BY so Delta physically co-locates similar values using a Hilbert curve,
  making multi-predicate queries (time + severity + activity + user/IP) fast at scale.
  Max 4 columns recommended — more degrades Hilbert curve resolution.

  OCSF tables have 35-46 top-level columns. Delta's default stats window is 32, so
  useful columns like severity_id (pos 33-41 in finding/auth tables) fall outside it.
  We explicitly set delta.dataSkippingStatsColumns to the 4 cluster key columns
  plus 4 high-value filter columns (action_id, disposition_id, status_id, type_uid),
  all primitives, no ARRAY/VARIANT — so Delta collects stats for those specific paths
  regardless of their position in the schema.

Cluster key + dataSkippingStatsColumns constraints (Delta hard limit — no workaround):
  Sub-fields of a STRUCT that contains ARRAY, MAP, or VARIANT at any depth cannot be
  used as cluster keys OR listed in delta.dataSkippingStatsColumns. Both features use
  the same underlying Parquet stats engine, so the restriction is identical. Affected
  columns in this schema:

    metadata.*  — blocked by 3 fields inside the metadata STRUCT:
      profiles:             ARRAY<STRING>       (OCSF profile tags applied to the event)
      data_classifications: ARRAY<STRUCT<...>>  (data classification labels)
      tags:                 VARIANT             (flexible key-value tagging)
    Removing or moving those 3 fields out of metadata would unblock all metadata.*
    paths (log_name, reporter.name, etc.) for both clustering and stats with no other
    DDL changes needed.

    device.*  — blocked by:
      groups: ARRAY<STRUCT<name, privileges, type, uid>>

  Safe dot-notation paths (parent STRUCT has only primitives / nested-primitive STRUCTs,
  no ARRAY/VARIANT at any depth):
    user.name, src_endpoint.ip, dst_endpoint.ip, query.hostname

OPTIMIZE:
  If Databricks Predictive Optimization is enabled on the catalog, leave run_optimize=NO.
  Predictive Optimization schedules OPTIMIZE automatically as data accumulates.
  Set run_optimize=YES to force an immediate rewrite of existing files — required after
  clearing the old dataSkippingStatsColumns property so existing file stats are rebuilt
  with the correct schema before liquid clustering takes effect.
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
# MAGIC All tables share 2 common keys, then add 2 table-specific keys (max 4 total).
# MAGIC
# MAGIC **Why not `metadata.log_name` / `metadata.reporter.name`?**
# MAGIC Delta cannot cluster on — or collect min/max stats for — sub-fields of a STRUCT that
# MAGIC contains `ARRAY` or `VARIANT` at any depth. The `metadata` STRUCT has
# MAGIC `profiles: ARRAY<STRING>`, `data_classifications: ARRAY<STRUCT<...>>`, and `tags: VARIANT`,
# MAGIC which blocks all `metadata.*` paths from both `CLUSTER BY` and `dataSkippingStatsColumns`.
# MAGIC `device.*` is similarly blocked (`groups: ARRAY<...>`).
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
    "kernel_extension_activity": ["time", "severity_id", "activity_id", "type_uid"],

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

# Extra stats columns collected beyond the 4 cluster keys.
# These support the most common filter predicates that are NOT already cluster keys.
# All entries must be primitive-type columns — same ARRAY/VARIANT constraint as CLUSTER BY.
_DEFAULT_EXTRA_STATS = ["action_id", "disposition_id", "status_id", "type_uid"]

# Tables that don't have all 4 extra stats columns.
_EXTRA_STATS_OVERRIDES = {
    "kernel_extension_activity": ["type_uid"],                             # no action_id / disposition_id / status_id
    "authorize_session":         ["action_id", "status_id", "type_uid"],   # no disposition_id
    "data_security_finding":     ["action_id", "disposition_id", "status_id"],  # no type_uid
    "vulnerability_finding":     ["action_id", "disposition_id", "status_id"],  # no type_uid
}

# COMMAND ----------

# MAGIC %md ## Apply CLUSTER BY

# COMMAND ----------

# Set delta.dataSkippingStatsColumns to cluster keys + high-value filter columns.
# For dot-notation cluster keys (user.name, src_endpoint.ip, query.hostname), we add
# the parent top-level struct name (user, src_endpoint, query) instead of the full path.
# These structs contain only primitive sub-fields so they are not ARRAY/VARIANT blocked.
# Adding the parent struct may cause Delta to collect sub-field stats including the
# nested cluster key, enabling CLUSTER BY to validate the column in the stats schema.
print("Setting dataSkippingStatsColumns...\n")
for table, cluster_cols in CLUSTER_CONFIG.items():
    fq            = f"`{catalog_name}`.`{gold_database}`.{table}"
    extra         = _EXTRA_STATS_OVERRIDES.get(table, _DEFAULT_EXTRA_STATS)
    flat_keys     = [c for c in cluster_cols if "." not in c]
    parent_structs = list(dict.fromkeys(c.split(".")[0] for c in cluster_cols if "." in c))
    stats_cols    = flat_keys + parent_structs + [c for c in extra if c not in flat_keys and c not in parent_structs]
    stats_list = ",".join(stats_cols)
    try:
        spark.sql(
            f"ALTER TABLE {fq} SET TBLPROPERTIES "
            f"('delta.dataSkippingStatsColumns' = '{stats_list}')"
        )
        print(f"  ✅ {table}  →  {stats_list}")
    except Exception as e:
        print(f"  ⚠️  {table}: {e}")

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
