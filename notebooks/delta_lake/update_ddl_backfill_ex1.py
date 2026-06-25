# Databricks notebook source
"""
DSL Lite / SAILFISH — TCP Flags Backfill

Backfills connection_info.tcp_flags from the unmapped VARIANT column for existing
rows in network tables. Run this after custom_ocsf_tables_v1.py has added the
connection_info.tcp_flags column to the schema.

Full execution order for upgrading an existing customer deployment:
  1. custom_ocsf_tables_v1.py     — ALTER TABLE: add connection_info.tcp_flags column
  2. comment_ocsf_tables.py       — apply column comments
  3. cluster_ocsf_tables.py       — set dataSkippingStatsColumns + CLUSTER BY
  4. backfill_tcp_flags.py        — (this notebook) backfill historical rows

Safe to re-run — only updates rows where unmapped:tcp_flags IS NOT NULL and
connection_info.tcp_flags IS NULL, so it will not overwrite already-populated rows.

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
        result = spark.sql(f"""
            UPDATE {fq}
            SET connection_info.tcp_flags = TRY_CAST(unmapped:tcp_flags AS INT)
            WHERE unmapped:tcp_flags IS NOT NULL
              AND connection_info.tcp_flags IS NULL
        """)
        print(f"  ✅ {tbl}")
    except Exception as e:
        print(f"  ⚠️  {tbl}: {e}")

# COMMAND ----------

print("✅ TCP flags backfill complete.")
print("Next step: update preset YAML(s) to re-wire tcp_flags → connection_info.tcp_flags going forward.")
print("See the docstring at the top of this notebook for instructions.")
