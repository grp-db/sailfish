# Databricks notebook source
"""
DSL Lite / SAILFISH — OCSF Liquid Clustering Setup

Applies liquid clustering and dataSkippingStatsColumns to all OCSF gold tables.
Safe to run against existing tables — no data loss, no schema changes.

What this does:
  1. Sets delta.dataSkippingStatsColumns so Delta collects file-level min/max stats on
     the columns you actually query on (bypasses the default 32-column position limit
     for nested struct fields like metadata.log_name).

     NOTE: this REPLACES the default first-32-columns behavior — all important query
     columns must be listed explicitly, including the common set shared across all tables.

  2. Sets CLUSTER BY so Delta physically co-locates similar values using a Hilbert curve,
     making multi-predicate queries (time + log_name + user/IP + hostname) fast at scale.
     Max 4 columns recommended — more degrades Hilbert curve resolution.

OPTIMIZE:
  If Databricks Predictive Optimization is enabled on the catalog, leave run_optimize=NO.
  Predictive Optimization schedules OPTIMIZE automatically as data accumulates.
  Only set run_optimize=YES to force an immediate rewrite of existing files
  (e.g. after a bulk backfill or initial table population).

Schema authority:
  Cluster columns are derived from notebooks/ddl/create_ocsf_tables.py and
  .agents/skills/dsl-lite/references/5-gold-tables.md.
  Notable constraints from the skill reference:
  - http_activity and dns_activity do NOT have actor.* or cloud.*
  - System Activity tables (1xxx) use device.* not src_endpoint.*/dst_endpoint.*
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
# MAGIC **Common stats columns (all tables):**
# MAGIC All tables share these fields. They are always listed first in `dataSkippingStatsColumns`
# MAGIC to ensure they are collected even when overriding the default 32-column position behavior.
# MAGIC
# MAGIC | Column | Rationale |
# MAGIC |--------|-----------|
# MAGIC | `time` | Event timestamp — present in virtually every query |
# MAGIC | `class_uid` | OCSF class identifier — used to verify event type |
# MAGIC | `severity_id` | INT enum — efficient range filter for alert triage |
# MAGIC | `metadata.log_name` | Source log name (e.g. ActiveDirectory, Okta, Zeek) |
# MAGIC | `metadata.log_provider` | Vendor name (e.g. Microsoft, Zscaler, Palo Alto) |
# MAGIC | `metadata.reporter.name` | Reporting system name |
# MAGIC
# MAGIC **Per-table additions** follow the OCSF endpoint namespacing rules:
# MAGIC - Network Activity (4xxx): `src_endpoint.*`, `dst_endpoint.*`
# MAGIC - System Activity (1xxx): `device.*` — no endpoint structs
# MAGIC - IAM (3xxx): `user.*`, `actor.user.*`, `src_endpoint.*`
# MAGIC - Findings (2xxx): `device.*`, `finding_info.*`, `severity_id`
# MAGIC - Application Activity (6xxx): `actor.user.*`, `src_endpoint.*`

# COMMAND ----------

COMMON_STATS = [
    "time",
    "class_uid",
    "severity_id",
    "metadata.log_name",
    "metadata.log_provider",
    "metadata.reporter.name",
]

CLUSTER_CONFIG = {

    # ── Identity & Access Management (category_uid: 3) ───────────────────────
    # Primary investigation axes: who (user.name / actor.user.name) + from where (src_endpoint.ip)

    "account_change": {
        # Target user (user.name) + admin who acted (actor.user.name) + source workstation
        "stats_cols":   COMMON_STATS + ["user.name", "actor.user.name", "src_endpoint.ip", "activity_id"],
        "cluster_cols": ["time", "metadata.log_name", "user.name", "src_endpoint.ip"],
    },
    "authentication": {
        # User logging in (user.name) + source IP + MFA flag (low cardinality but key filter)
        "stats_cols":   COMMON_STATS + ["user.name", "src_endpoint.ip", "is_mfa", "logon_type_id", "auth_protocol_id"],
        "cluster_cols": ["time", "metadata.log_name", "user.name", "src_endpoint.ip"],
    },
    "authorize_session": {
        # User requesting access (user.name) + source + action outcome
        "stats_cols":   COMMON_STATS + ["user.name", "actor.user.name", "src_endpoint.ip", "action_id"],
        "cluster_cols": ["time", "metadata.log_name", "user.name", "src_endpoint.ip"],
    },
    "entity_management": {
        # Admin making change (actor.user.name) + source workstation
        # entity.name is the object being managed (repo, org, app)
        "stats_cols":   COMMON_STATS + ["actor.user.name", "src_endpoint.ip", "activity_id"],
        "cluster_cols": ["time", "metadata.log_name", "actor.user.name", "src_endpoint.ip"],
    },
    "group_management": {
        # Group being managed (group.name) + user added/removed (user.name) + admin (actor.user.name)
        "stats_cols":   COMMON_STATS + ["actor.user.name", "user.name", "activity_id"],
        "cluster_cols": ["time", "metadata.log_name", "actor.user.name", "user.name"],
    },
    "user_access": {
        # User being granted/revoked access (user.name) + source workstation
        "stats_cols":   COMMON_STATS + ["user.name", "actor.user.name", "src_endpoint.ip", "action_id"],
        "cluster_cols": ["time", "metadata.log_name", "user.name", "src_endpoint.ip"],
    },

    # ── Network Activity (category_uid: 4) ────────────────────────────────────
    # Primary investigation axes: source/destination IPs, hostname, protocol
    # NOTE: http_activity and dns_activity do NOT have actor.* or cloud.* structs

    "network_activity": {
        # Full flow record — src/dst IPs are the primary pivots
        # Includes actor.* and cloud.* (unlike http/dns)
        "stats_cols":   COMMON_STATS + ["src_endpoint.ip", "dst_endpoint.ip", "dst_endpoint.port", "connection_info.direction_id", "action_id"],
        "cluster_cols": ["time", "src_endpoint.ip", "dst_endpoint.ip", "metadata.log_name"],
    },
    "http_activity": {
        # Web traffic — src IP + dst IP + response code covers majority of threat queries
        # No actor.* — do not add actor.user.name
        "stats_cols":   COMMON_STATS + ["src_endpoint.ip", "dst_endpoint.ip", "http_response.code", "action_id"],
        "cluster_cols": ["time", "src_endpoint.ip", "dst_endpoint.ip", "http_response.code"],
    },
    "dns_activity": {
        # DNS queries — src IP + queried hostname are the core threat hunting pivots
        # No actor.* — do not add actor.user.name
        "stats_cols":   COMMON_STATS + ["src_endpoint.ip", "query.hostname", "rcode_id", "dst_endpoint.ip"],
        "cluster_cols": ["time", "src_endpoint.ip", "query.hostname", "metadata.log_name"],
    },
    "dhcp_activity": {
        # IP assignment — MAC + assigned IP + hostname for device tracking / rogue detection
        "stats_cols":   COMMON_STATS + ["src_endpoint.ip", "src_endpoint.mac", "src_endpoint.hostname", "dst_endpoint.ip"],
        "cluster_cols": ["time", "src_endpoint.ip", "src_endpoint.mac", "metadata.log_name"],
    },
    "ssh_activity": {
        # SSH sessions — src/dst IPs + auth type for lateral movement detection
        "stats_cols":   COMMON_STATS + ["src_endpoint.ip", "dst_endpoint.ip", "dst_endpoint.hostname", "auth_type_id"],
        "cluster_cols": ["time", "src_endpoint.ip", "dst_endpoint.ip", "metadata.log_name"],
    },
    "email_activity": {
        # Email flows — src MTA IP + direction for spam/phishing detection
        "stats_cols":   COMMON_STATS + ["src_endpoint.ip", "dst_endpoint.ip", "direction_id", "action_id"],
        "cluster_cols": ["time", "src_endpoint.ip", "metadata.log_name", "metadata.log_provider"],
    },

    # ── System Activity (category_uid: 1) ─────────────────────────────────────
    # Uses device.* not src_endpoint.*/dst_endpoint.*
    # Primary investigation axes: device.hostname + actor.user.name

    "file_activity": {
        # File system events — hostname + user + file path
        "stats_cols":   COMMON_STATS + ["device.hostname", "actor.user.name", "file.path", "activity_id"],
        "cluster_cols": ["time", "device.hostname", "actor.user.name", "metadata.log_name"],
    },
    "process_activity": {
        # Process launch/inject — hostname + user + process name
        "stats_cols":   COMMON_STATS + ["device.hostname", "actor.user.name", "process.name", "activity_id"],
        "cluster_cols": ["time", "device.hostname", "actor.user.name", "metadata.log_name"],
    },
    "script_activity": {
        # Script execution — hostname + user + script path
        "stats_cols":   COMMON_STATS + ["device.hostname", "actor.user.name", "script.file.path", "activity_id"],
        "cluster_cols": ["time", "device.hostname", "actor.user.name", "metadata.log_name"],
    },
    "scheduled_job_activity": {
        # Scheduled task events — hostname + user (persistence technique)
        "stats_cols":   COMMON_STATS + ["device.hostname", "actor.user.name", "activity_id"],
        "cluster_cols": ["time", "device.hostname", "actor.user.name", "metadata.log_name"],
    },
    "kernel_extension_activity": {
        # Driver/kernel module load — hostname + severity (rare, high-value events)
        "stats_cols":   COMMON_STATS + ["device.hostname", "activity_id"],
        "cluster_cols": ["time", "device.hostname", "metadata.log_name", "severity_id"],
    },

    # ── Findings (category_uid: 2) ────────────────────────────────────────────
    # Primary investigation axes: severity_id + affected device + finding title

    "detection_finding": {
        # Alert/detection — severity + affected host + rule name
        # Has both device.* and src_endpoint.* (unlike vulnerability_finding)
        "stats_cols":   COMMON_STATS + ["device.hostname", "src_endpoint.ip", "finding_info.title", "disposition_id"],
        "cluster_cols": ["time", "severity_id", "device.hostname", "metadata.log_name"],
    },
    "data_security_finding": {
        # DLP finding — severity + affected host + finding title
        "stats_cols":   COMMON_STATS + ["device.hostname", "finding_info.title", "disposition_id", "risk_level_id"],
        "cluster_cols": ["time", "severity_id", "device.hostname", "metadata.log_name"],
    },
    "vulnerability_finding": {
        # Vulnerability scan result — severity + affected host
        "stats_cols":   COMMON_STATS + ["device.hostname", "finding_info.title", "status_id"],
        "cluster_cols": ["time", "severity_id", "device.hostname", "metadata.log_name"],
    },

    # ── Application Activity (category_uid: 6) ────────────────────────────────
    # Primary investigation axes: actor.user.name + src_endpoint.ip

    "api_activity": {
        # API calls — caller identity + source IP + response code
        "stats_cols":   COMMON_STATS + ["actor.user.name", "src_endpoint.ip", "http_response.code", "activity_id"],
        "cluster_cols": ["time", "actor.user.name", "src_endpoint.ip", "metadata.log_name"],
    },
    "datastore_activity": {
        # Database/storage operations — caller + source IP + database name
        "stats_cols":   COMMON_STATS + ["actor.user.name", "src_endpoint.ip", "database.name", "activity_id"],
        "cluster_cols": ["time", "actor.user.name", "src_endpoint.ip", "metadata.log_name"],
    },
    "file_hosting_activity": {
        # Cloud file upload/download — caller + source IP + file path
        "stats_cols":   COMMON_STATS + ["actor.user.name", "src_endpoint.ip", "file.path", "activity_id"],
        "cluster_cols": ["time", "actor.user.name", "src_endpoint.ip", "metadata.log_name"],
    },
}

# COMMAND ----------

# MAGIC %md ## Apply dataSkippingStatsColumns + CLUSTER BY

# COMMAND ----------

errors = []

for table, cfg in CLUSTER_CONFIG.items():
    fq          = f"`{catalog_name}`.`{gold_database}`.{table}"
    stats_csv   = ",".join(cfg["stats_cols"])
    cluster_csv = ", ".join(cfg["cluster_cols"])

    try:
        spark.sql(f"""
            ALTER TABLE {fq}
            SET TBLPROPERTIES ('delta.dataSkippingStatsColumns' = '{stats_csv}')
        """)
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
