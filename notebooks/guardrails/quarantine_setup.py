# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish — Quarantine table setup (schema guardrails)
# MAGIC
# MAGIC Every preset with a **record contract** sends the bronze rows that fail it to **one shared
# MAGIC quarantine table**, the way gold flows append to the shared OCSF tables (a silver transform with
# MAGIC `quarantine: true`; see `docs/sailfish_features/schema-guardrails.md`). This notebook:
# MAGIC
# MAGIC 1. creates the schema and the quarantine table if missing, from the engine's own column list
# MAGIC    (`src/dsl.py` `QUARANTINE_COLUMNS`), and adds any columns a newer engine expects;
# MAGIC 2. (re)creates `<table>_alert`, the one-row view the guardrails SQL alert reads;
# MAGIC 3. deletes rows older than `retention_days`.
# MAGIC
# MAGIC Run it once **before** deploying a preset that has a quarantine transform (the pipelines append to
# MAGIC an existing table). `bundles/guardrails/` runs it daily.
# MAGIC
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `quarantine_catalog` | `sailfish` | Catalog of the shared quarantine table (same as the pipeline bundles' `quarantine_catalog`) |
# MAGIC | `quarantine_database` | `data_ops` | Schema of the table (created if missing) |
# MAGIC | `quarantine_table` | `quarantine` | Table name. The alert view is `<table>_alert` next to it |
# MAGIC | `lookback_hours` | `24` | Window the alert view looks back over. The alert stays triggered while any row is this recent |
# MAGIC | `retention_days` | `30` | Delete rows quarantined longer ago than this. `0` keeps everything |

# COMMAND ----------

import os
import sys

dbutils.widgets.text("quarantine_catalog", "sailfish", "Quarantine catalog")
dbutils.widgets.text("quarantine_database", "data_ops", "Quarantine database")
dbutils.widgets.text("quarantine_table", "quarantine", "Quarantine table")
dbutils.widgets.text("lookback_hours", "24", "Alert lookback (hours)")
dbutils.widgets.text("retention_days", "30", "Retention (days, 0 = keep)")

CATALOG = dbutils.widgets.get("quarantine_catalog").strip().strip("`") or "sailfish"
DATABASE = dbutils.widgets.get("quarantine_database").strip().strip("`") or "data_ops"
TABLE = dbutils.widgets.get("quarantine_table").strip().strip("`") or "quarantine"
LOOKBACK_HOURS = int(dbutils.widgets.get("lookback_hours").strip() or 24)
RETENTION_DAYS = int(dbutils.widgets.get("retention_days").strip() or 30)
if LOOKBACK_HOURS < 1:
    raise ValueError("lookback_hours must be >= 1")
if RETENTION_DAYS < 0:
    raise ValueError("retention_days must be >= 0")


def q(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


SCHEMA_FQN = f"{q(CATALOG)}.{q(DATABASE)}"
TABLE_FQN = f"{SCHEMA_FQN}.{q(TABLE)}"
VIEW_FQN = f"{SCHEMA_FQN}.{q(TABLE + '_alert')}"
DISPLAY = f"{CATALOG}.{DATABASE}.{TABLE}"

# The table's columns come from the engine, so the DDL can't drift from what the pipelines write.
# This notebook lives at notebooks/guardrails/; the engine at src/ (both synced by the bundle).
_src = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if _src not in sys.path:
    sys.path.insert(0, _src)
from dsl import QUARANTINE_COLUMNS  # noqa: E402

print(f"Quarantine table: {DISPLAY}   alert view: {DISPLAY}_alert   lookback: {LOOKBACK_HOURS} h   "
      f"retention: {RETENTION_DAYS or 'keep'} d")

# COMMAND ----------

# ── 1. Schema + table (create, or add missing columns) ───────────────────────

def sql_str(s: str) -> str:
    return s.replace("\\", "\\\\").replace("'", "\\'")


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_FQN} COMMENT 'Sailfish data operations: shared quarantine table and guardrails views'")

cols_ddl = ",\n  ".join(f"{q(n)} {t} COMMENT '{sql_str(c)}'" for n, t, c in QUARANTINE_COLUMNS)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLE_FQN} (
  {cols_ddl}
)
CLUSTER BY (preset, quarantined_time)
COMMENT 'Sailfish shared quarantine: bronze rows that failed a preset record contract, from every pipeline. Written by silver transforms with quarantine: true; never read by gold.'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

existing = {r["col_name"].lower() for r in spark.sql(f"DESCRIBE TABLE {TABLE_FQN}").collect()
            if r["col_name"] and not r["col_name"].startswith("#")}
missing = [(n, t, c) for n, t, c in QUARANTINE_COLUMNS if n.lower() not in existing]
if missing:
    spark.sql(f"ALTER TABLE {TABLE_FQN} ADD COLUMNS (" +
              ", ".join(f"{q(n)} {t} COMMENT '{sql_str(c)}'" for n, t, c in missing) + ")")
    print(f"Added column(s): {', '.join(n for n, _, _ in missing)}")
# Alert window (quarantined_time) + triage by preset. Re-applied each run, so a table created with
# an older key is re-clustered in place (no rewrite; new data follows the new key).
spark.sql(f"ALTER TABLE {TABLE_FQN} CLUSTER BY (preset, quarantined_time)")
print(f"✓ {DISPLAY} ready ({len(QUARANTINE_COLUMNS)} columns, clustered by preset, quarantined_time)")

# COMMAND ----------

# ── 2. Alert view ────────────────────────────────────────────────────────────
# One row: `findings` = rows quarantined in the window (the alert fires when > 0) and `detail` = one
# line per preset / feed / content kind, largest first (at most 20). Content kind says what arrived:
# json_in_csv = JSON read by a CSV preset; variant_scalar = text/CSV read by a JSON preset (data = 2).

KIND = r"""CASE
  WHEN data IS NOT NULL THEN CASE
    WHEN __c0 IS NOT NULL THEN CASE
      WHEN __c0 RLIKE '^[\\[{]' THEN 'json_in_csv'
      WHEN __c0 RLIKE '^<' THEN 'markup_in_csv'
      ELSE 'csv_positional' END
    ELSE CASE substr(to_json(data), 1, 1)
      WHEN '{' THEN 'variant_object'
      WHEN '[' THEN 'variant_array'
      ELSE 'variant_scalar' END END
  WHEN value IS NOT NULL THEN CASE
    WHEN ltrim(value) RLIKE '^[\\[{]' THEN 'text_json'
    WHEN value RLIKE '(^|\\s)(CEF|LEEF):[0-9]' THEN 'text_cef_leef'
    WHEN ltrim(value) RLIKE '^<[0-9]{1,3}>' THEN 'text_syslog'
    WHEN ltrim(value) RLIKE '^<' THEN 'text_markup'
    ELSE 'text' END
  ELSE 'null' END"""

spark.sql(f"""
CREATE OR REPLACE VIEW {VIEW_FQN}
COMMENT 'Sailfish guardrails alert: one row, findings > 0 when any row failed a record contract in the last {LOOKBACK_HOURS} h. Rebuilt by notebooks/guardrails/quarantine_setup.py.'
AS
WITH recent AS (
  SELECT preset, source, sourcetype, file_path, quarantined_time, {KIND} AS content_kind
  FROM (SELECT *, ltrim(try_variant_get(data, '$._c0', 'STRING')) AS __c0
        FROM {TABLE_FQN}
        WHERE quarantined_time >= current_timestamp() - INTERVAL {LOOKBACK_HOURS} HOURS)
), groups AS (
  SELECT preset, source, sourcetype, content_kind, count(*) AS row_count,
         min(quarantined_time) AS first_seen, max(quarantined_time) AS last_seen, max(file_path) AS sample_file
  FROM recent
  GROUP BY ALL
), lines AS (
  SELECT row_count,
         format_string('%s [%s/%s]: %d rows, content %s, %s to %s, e.g. %s',
                       preset, coalesce(source, '?'), coalesce(sourcetype, '?'), row_count, content_kind,
                       date_format(first_seen, 'yyyy-MM-dd HH:mm'), date_format(last_seen, 'yyyy-MM-dd HH:mm'),
                       coalesce(sample_file, '(no file)')) AS line
  FROM groups
)
SELECT
  coalesce(sum(row_count), 0) AS findings,
  CASE WHEN count(*) = 0 THEN 'No rows failed a record contract in the last {LOOKBACK_HOURS} h.'
       ELSE concat(
         concat_ws('\\n', transform(slice(sort_array(collect_list(struct(-row_count AS k, line AS line))), 1, 20), x -> x.line)),
         CASE WHEN count(*) > 20 THEN concat('\\n… and ', count(*) - 20, ' more') ELSE '' END,
         '\\nTriage: SELECT * FROM {sql_str(DISPLAY)} WHERE quarantined_time >= current_timestamp() - INTERVAL {LOOKBACK_HOURS} HOURS')
  END AS detail
FROM lines
""")
print(f"✓ {DISPLAY}_alert rebuilt")

# COMMAND ----------

# ── 3. Retention ─────────────────────────────────────────────────────────────

if RETENTION_DAYS:
    spark.sql(f"DELETE FROM {TABLE_FQN} WHERE quarantined_time < current_timestamp() - INTERVAL {RETENTION_DAYS} DAYS")
    print(f"✓ retention applied: rows quarantined more than {RETENTION_DAYS} days ago deleted")
else:
    print("retention_days = 0: keeping every row")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {VIEW_FQN}"))
