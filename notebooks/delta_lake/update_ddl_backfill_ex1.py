# Databricks notebook source
"""
DSL Lite / SAILFISH — DDL Backfills

Applies two historical backfills to existing OCSF gold table rows:

  Step 1 — Backfill connection_info.tcp_flags (all 5 network tables)
    Extracts tcp_flags from the unmapped VARIANT column into the proper
    connection_info.tcp_flags column added by the DDL upgrade.

  Step 2 — Backfill VPC flow logs endpoint direction (network_activity only)
    Corrects ENI metadata placement for v5/v8 rows. AWS VPC Flow Logs fields
    interface_id/instance_id/vpc_id/subnet_id describe the monitored ENI:
      egress  → ENI is the source  → belongs in src_endpoint
      ingress → ENI is the destination → belongs in dst_endpoint
    Historical rows (processed before preset v1.1) always placed ENI metadata
    in src_endpoint regardless of direction. This UPDATE moves it to dst_endpoint
    for true ingress rows (identified via raw_data payload, not derived direction_id).

Full execution order for upgrading an existing customer deployment:
  1. alter_ocsf_tables_ex1.py     — ALTER TABLE: add new DDL columns
  2. comment_ocsf_tables.py       — apply column comments
  3. cluster_ocsf_tables.py       — set dataSkippingStatsColumns + CLUSTER BY
  4. update_ddl_backfill_ex1.py   — (this notebook) backfill historical rows

Both steps are safe to re-run — idempotency guards in each UPDATE ensure already-populated
rows are skipped and no data is overwritten.

────────────────────────────────────────────────────────────────────────────────
PRESET RE-WIRING (required for new records going forward)
────────────────────────────────────────────────────────────────────────────────

After running this backfill, update the preset YAML for each affected pipeline
so new records route tcp_flags to connection_info.tcp_flags instead of unmapped.

Example — AWS VPC Flow Logs (pipelines/examples/aws/vpc_flowlogs/preset.yaml):

  Step A: Add connection_info.tcp_flags in the gold fields block (alongside the
          other connection_info.* fields):

            - name: connection_info.tcp_flags
              from: tcp_flags

  Step B: Remove the 'tcp_flags' entry from the unmapped named_struct expression:

            # Before:
            to_variant_object(named_struct(
              'interface_id',    interface_id,
              'subnet_id',       subnet_id,
              'tcp_flags',       tcp_flags,    # <-- remove this line
              ...
            ))

            # After:
            to_variant_object(named_struct(
              'interface_id',    interface_id,
              'subnet_id',       subnet_id,
              ...
            ))

Note: Historical rows (before this backfill) will have tcp_flags in both
connection_info.tcp_flags (after backfill) and still present in unmapped.
New rows will only have it in connection_info.tcp_flags. This is acceptable —
do not attempt to reconstruct the unmapped VARIANT to remove the key from
historical rows.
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

# MAGIC %md
# MAGIC ## Backfill connection_info.tcp_flags
# MAGIC
# MAGIC Extracts `tcp_flags` from the `unmapped` VARIANT and writes it into the
# MAGIC `connection_info.tcp_flags` column for all existing rows across the 5 network tables.
# MAGIC Only updates rows where `unmapped:tcp_flags IS NOT NULL` and
# MAGIC `connection_info.tcp_flags IS NULL` — safe to re-run.

# COMMAND ----------

NETWORK_TABLES = [
    "dhcp_activity",
    "dns_activity",
    "http_activity",
    "network_activity",
    "ssh_activity",
]

for tbl in NETWORK_TABLES:
    fq = f"`{catalog_name}`.`{gold_database}`.`{tbl}`"
    try:
        spark.sql(f"""
            UPDATE {fq}
            SET connection_info.tcp_flags = TRY_CAST(unmapped:tcp_flags AS INT)
            WHERE TRY_CAST(unmapped:tcp_flags AS INT) IS NOT NULL
              AND connection_info.tcp_flags IS NULL
        """)
        print(f"  ✅ {tbl}")
    except Exception as e:
        print(f"  ⚠️  {tbl}: {e}")

# COMMAND ----------

print("✅ TCP flags backfill complete.")
print("Next step: update preset YAML(s) to re-wire tcp_flags → connection_info.tcp_flags going forward.")
print("See the docstring at the top of this notebook for instructions.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Backfill VPC Flow Logs Endpoint Direction (network_activity only)
# MAGIC
# MAGIC Corrects ENI metadata placement for historical rows in `network_activity`.
# MAGIC
# MAGIC **Why:** `interface_id`, `instance_id`, `vpc_id`, `subnet_id` describe the monitored ENI.
# MAGIC Per AWS docs, `srcaddr` = ENI IP for egress and `dstaddr` = ENI IP for ingress.
# MAGIC Preset v1.1 introduced direction-aware endpoint mapping. Historical rows (pre-v1.1)
# MAGIC always placed all ENI metadata in `src_endpoint` regardless of direction.
# MAGIC
# MAGIC **Two passes:**
# MAGIC - UPDATE 1 — ingress rows: moves ENI fields from `src_endpoint` to `dst_endpoint`.
# MAGIC   Moves `interface_uid`, `instance_uid`, `vpc_uid`, `subnet_uid`, and `zone`.
# MAGIC   Targets rows where raw `flow-direction = ingress`. v2 rows are implicitly excluded
# MAGIC   because the field is absent (NULL), so NULL = 'ingress' is never TRUE.
# MAGIC - UPDATE 2 — egress + NULL-direction rows: backfills `src_endpoint.subnet_uid` which
# MAGIC   was not mapped in the old preset (`interface_uid`/`instance_uid`/`vpc_uid` were already correct)
# MAGIC
# MAGIC **Safety:**
# MAGIC - Delta Lake evaluates all SET expressions against original row values before applying —
# MAGIC   reading `src_endpoint.*` while nulling it in the same statement is atomic and correct.
# MAGIC - Both UPDATEs are idempotent: re-running finds 0 matching rows.
# MAGIC - Uses `flow-direction` from `raw_data:payload` (original bronze field), not the derived
# MAGIC   `connection_info.direction_id` — eliminates ambiguity with IP-heuristic direction rows.
# MAGIC - No re-processing from silver required.
# MAGIC
# MAGIC **Verify raw_data path before running:**
# MAGIC ```sql
# MAGIC SELECT
# MAGIC   parse_json(raw_data::string):payload['flow-direction']::string AS flow_dir,
# MAGIC   COUNT(*) AS cnt
# MAGIC FROM network_activity
# MAGIC GROUP BY 1
# MAGIC ORDER BY cnt DESC
# MAGIC LIMIT 10
# MAGIC ```
# MAGIC Expected: ingress, egress, '-', and NULL. If flow_dir is all NULL,
# MAGIC check raw_data structure before running the UPDATEs.

# COMMAND ----------

fq_network = f"`{catalog_name}`.`{gold_database}`.`network_activity`"

# Pre-v1.1 unmapped fields available for backfill (confirmed via git history):
#   interface_id, subnet_id — were in old unmapped → safe to use unmapped:*
#   instance_id, vpc_id, version, flow_direction, az_id — added in v1.1
#   → NOT in old unmapped for historical rows, must use raw_data:payload instead

# UPDATE 1 — ingress rows
# Moves ENI metadata from src_endpoint → dst_endpoint for true ingress flows.
# Covers interface_uid, instance_uid, vpc_uid, subnet_uid, and zone.
# zone copies from src_endpoint.zone — old preset unconditionally mapped az_id there,
# so the silver-processed value (NULLIF already applied) is available directly.
# Filters on raw flow-direction from raw_data:payload (not derived direction_id)
# to avoid touching IP-heuristic rows (direction_id=1 from IP logic, flow_direction=NULL).
# v2 rows are implicitly excluded: flow-direction field is absent → try_variant_get = NULL
# → NULL = 'ingress' is never TRUE.
try:
    spark.sql(f"""
        UPDATE {fq_network}
        SET
          dst_endpoint.interface_uid = src_endpoint.interface_uid,
          dst_endpoint.instance_uid  = src_endpoint.instance_uid,
          dst_endpoint.vpc_uid       = src_endpoint.vpc_uid,
          dst_endpoint.subnet_uid    = TRY_CAST(unmapped:subnet_id AS STRING),
          dst_endpoint.zone          = src_endpoint.zone,
          src_endpoint.interface_uid = NULL,
          src_endpoint.instance_uid  = NULL,
          src_endpoint.vpc_uid       = NULL,
          src_endpoint.zone          = NULL
        WHERE metadata.log_provider = 'aws'
          AND metadata.log_name = 'vpc_flowlogs'
          AND connection_info.direction_id = 1
          AND parse_json(raw_data::string):payload['flow-direction']::string = 'ingress'
          AND src_endpoint.interface_uid IS NOT NULL
    """)
    print("  ✅ UPDATE 1 complete (ingress rows → dst_endpoint)")
except Exception as e:
    print(f"  ⚠️  UPDATE 1 failed: {e}")

# COMMAND ----------

# UPDATE 2 — egress + NULL-direction rows
# Backfills src_endpoint.subnet_uid, which was not mapped in preset < v1.1.
# interface_uid/instance_uid/vpc_uid were already correct in src_endpoint for these rows.
try:
    spark.sql(f"""
        UPDATE {fq_network}
        SET src_endpoint.subnet_uid = TRY_CAST(unmapped:subnet_id AS STRING)
        WHERE metadata.log_provider = 'aws'
          AND metadata.log_name = 'vpc_flowlogs'
          AND (parse_json(raw_data::string):payload['flow-direction']::string != 'ingress'
            OR parse_json(raw_data::string):payload['flow-direction']::string IS NULL)
          AND TRY_CAST(unmapped:subnet_id AS STRING) IS NOT NULL
          AND src_endpoint.subnet_uid IS NULL
    """)
    print("  ✅ UPDATE 2 complete (egress/NULL rows → src_endpoint.subnet_uid)")
except Exception as e:
    print(f"  ⚠️  UPDATE 2 failed: {e}")

# COMMAND ----------

print("✅ Endpoint direction backfill complete.")
print("New rows processed by preset v1.1+ will have correct ENI placement automatically.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification Queries
# MAGIC
# MAGIC Run these after both backfills to confirm correctness. All `remaining` counts should be 0.

# COMMAND ----------

# MAGIC %md
# MAGIC ### tcp_flags — rows still needing backfill (expect 0 for all tables)

# COMMAND ----------

spark.sql(f"""
    SELECT 'dhcp_activity'    AS tbl, COUNT(*) AS remaining FROM `{catalog_name}`.`{gold_database}`.dhcp_activity    WHERE TRY_CAST(unmapped:tcp_flags AS INT) IS NOT NULL AND connection_info.tcp_flags IS NULL
    UNION ALL
    SELECT 'dns_activity',           COUNT(*) FROM `{catalog_name}`.`{gold_database}`.dns_activity     WHERE TRY_CAST(unmapped:tcp_flags AS INT) IS NOT NULL AND connection_info.tcp_flags IS NULL
    UNION ALL
    SELECT 'http_activity',          COUNT(*) FROM `{catalog_name}`.`{gold_database}`.http_activity    WHERE TRY_CAST(unmapped:tcp_flags AS INT) IS NOT NULL AND connection_info.tcp_flags IS NULL
    UNION ALL
    SELECT 'network_activity',       COUNT(*) FROM `{catalog_name}`.`{gold_database}`.network_activity WHERE TRY_CAST(unmapped:tcp_flags AS INT) IS NOT NULL AND connection_info.tcp_flags IS NULL
    UNION ALL
    SELECT 'ssh_activity',           COUNT(*) FROM `{catalog_name}`.`{gold_database}`.ssh_activity     WHERE TRY_CAST(unmapped:tcp_flags AS INT) IS NOT NULL AND connection_info.tcp_flags IS NULL
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ingress — ENI in dst_endpoint, cleared from src_endpoint (src_interface_uid_remaining expects 0)

# COMMAND ----------

spark.sql(f"""
    SELECT
      parse_json(raw_data::string):payload['flow-direction']::string AS flow_dir,
      COUNT(*)                          AS total,
      COUNT(dst_endpoint.interface_uid) AS dst_interface_uid_populated,
      COUNT(dst_endpoint.subnet_uid)    AS dst_subnet_uid_populated,
      COUNT(src_endpoint.interface_uid) AS src_interface_uid_remaining
    FROM `{catalog_name}`.`{gold_database}`.network_activity
    WHERE metadata.log_provider = 'aws'
      AND metadata.log_name = 'vpc_flowlogs'
      AND parse_json(raw_data::string):payload['flow-direction']::string = 'ingress'
    GROUP BY 1
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Egress — ENI in src_endpoint, subnet_uid backfilled (dst_interface_uid_remaining expects 0)

# COMMAND ----------

spark.sql(f"""
    SELECT
      parse_json(raw_data::string):payload['flow-direction']::string AS flow_dir,
      COUNT(*)                          AS total,
      COUNT(src_endpoint.interface_uid) AS src_interface_uid_populated,
      COUNT(src_endpoint.subnet_uid)    AS src_subnet_uid_populated,
      COUNT(dst_endpoint.interface_uid) AS dst_interface_uid_remaining
    FROM `{catalog_name}`.`{gold_database}`.network_activity
    WHERE metadata.log_provider = 'aws'
      AND metadata.log_name = 'vpc_flowlogs'
      AND parse_json(raw_data::string):payload['flow-direction']::string != 'ingress'
    GROUP BY 1
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Spot check — sample ingress and egress rows
# MAGIC
# MAGIC For **ingress**: `dst_endpoint.interface_uid/instance_uid/vpc_uid/zone` should be populated, `src_endpoint` ENI fields NULL.
# MAGIC For **egress**: `src_endpoint.interface_uid/instance_uid/vpc_uid/subnet_uid/zone` should be populated, `dst_endpoint` ENI fields NULL.

# COMMAND ----------

spark.sql(f"""
    SELECT * FROM (
      SELECT 'ingress' AS direction,
        src_endpoint.ip, src_endpoint.interface_uid, src_endpoint.subnet_uid,
        dst_endpoint.ip, dst_endpoint.interface_uid, dst_endpoint.subnet_uid,
        connection_info.direction_id,
        parse_json(raw_data::string):payload['flow-direction']::string AS flow_dir
      FROM `{catalog_name}`.`{gold_database}`.network_activity
      WHERE metadata.log_provider = 'aws'
        AND metadata.log_name = 'vpc_flowlogs'
        AND time >= current_timestamp() - INTERVAL 7 DAYS
        AND parse_json(raw_data::string):payload['flow-direction']::string = 'ingress'
      LIMIT 5
    )

    UNION ALL

    SELECT * FROM (
      SELECT 'egress',
        src_endpoint.ip, src_endpoint.interface_uid, src_endpoint.subnet_uid,
        dst_endpoint.ip, dst_endpoint.interface_uid, dst_endpoint.subnet_uid,
        connection_info.direction_id,
        parse_json(raw_data::string):payload['flow-direction']::string
      FROM `{catalog_name}`.`{gold_database}`.network_activity
      WHERE metadata.log_provider = 'aws'
        AND metadata.log_name = 'vpc_flowlogs'
        AND time >= current_timestamp() - INTERVAL 7 DAYS
        AND parse_json(raw_data::string):payload['flow-direction']::string = 'egress'
      LIMIT 5
    )
""").display()
