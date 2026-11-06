# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish — Drift Monitor: maintenance (setup, alert views, zero-row files, retention)
# MAGIC
# MAGIC Engine-neutral task, shared by both profiling engines (`sss_drift_monitor.py` and
# MAGIC `sdp_drift_monitor.py`). Both write the same `<ops_schema>.sailfish_*` profile tables.
# MAGIC
# MAGIC - `step = setup`: creates the ops schema and every profile table. The SDP schedule job runs this
# MAGIC   **before** the pipeline, so the pipeline's sinks always have tables to write to.
# MAGIC - `step = refresh` (default): setup, then (re)creates the 13 `alert_*` check views and the 4 `alert_group_*` views the SQL alerts read, snapshots files that
# MAGIC   produced zero bronze rows, and applies retention.
# MAGIC
# MAGIC Every view returns **one row**: `findings` (alert when `> 0`) and `detail` (what changed).
# MAGIC Thresholds live in `drift_lib.THRESHOLDS`. Views are recreated every run, so edits take
# MAGIC effect on the next run. Guide: `docs/sailfish_features/drift-monitoring.md`.
# MAGIC
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `step` | `refresh` | `setup` or `refresh` (see above). |
# MAGIC | `ops_schema` | `sailfish.ops` | `catalog.schema` for the profile tables and alert views. |
# MAGIC | `engine` | _(empty)_ | `setup` only: the engine about to profile (`sdp`); refuses a silent engine switch. |
# MAGIC | `allow_engine_switch` | `false` | Set `true` once when moving this ops schema to another engine (see the guide). |
# MAGIC | `unloaded_files_exclude_regex` | _(empty)_ | File paths expected to produce zero rows (e.g. a shared path where another pipeline owns half the files). |
# MAGIC | `retention_days` | `90` | Profile rows older than this are deleted each run. |

# COMMAND ----------

dbutils.widgets.dropdown("step", "refresh", ["setup", "refresh"], "Step")
dbutils.widgets.text("ops_schema", "sailfish.ops", "Ops catalog.schema")
dbutils.widgets.text("engine", "", "Engine (setup step)")
dbutils.widgets.dropdown("allow_engine_switch", "false", ["false", "true"], "Allow engine switch")
dbutils.widgets.text("unloaded_files_exclude_regex", "", "Unloaded-files exclude regex")
dbutils.widgets.text("retention_days", "90", "Profile retention (days)")

# COMMAND ----------

from datetime import datetime, timedelta, timezone

import drift_lib as dc

STEP = dbutils.widgets.get("step").strip().lower() or "refresh"
OPS = dbutils.widgets.get("ops_schema").strip()
ENGINE = dbutils.widgets.get("engine").strip().lower()
UNLOADED_EXCLUDE_RE = dbutils.widgets.get("unloaded_files_exclude_regex").strip()
RETENTION_DAYS = int(dbutils.widgets.get("retention_days") or 90)
RUN_STARTED_AT = datetime.now(timezone.utc)

dc.setup(spark, OPS)
if ENGINE:
    dc.claim_engine(spark, OPS, ENGINE, dbutils.widgets.get("allow_engine_switch") == "true")
print(f"✅ setup: {OPS} schema and profile tables ready")
if STEP == "setup":
    dbutils.notebook.exit("setup done")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Alert views

# COMMAND ----------

VIEWS = dc.build_views(OPS, UNLOADED_EXCLUDE_RE)
for name, ddl in VIEWS.items():
    spark.sql(ddl)
print(f"✅ {len(VIEWS)} alert views in {OPS}: {', '.join(VIEWS)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Files that produced zero bronze rows
# MAGIC Compares the files each bronze Auto Loader stream committed (`cloud_files_state`) with the
# MAGIC files that actually produced rows (`sailfish_bronze_files`). Catches files a reader silently
# MAGIC drops, e.g. CSV lines read by a JSON pipeline. Supported for **SDP streaming tables**; SSS
# MAGIC bronze tables (plain Delta + checkpoint path) are skipped with a note. If the profiling task
# MAGIC fails, this task doesn't run, so a stale `sailfish_bronze_files` never flags every recent file.
# MAGIC The bronze tables checked are the ones the engine profiled recently (from
# MAGIC `sailfish_bronze_profile`), so this task never needs its own discovery settings.

# COMMAND ----------

_lookback = dc.THRESHOLDS["unloaded_lookback_hours"]
# Bronze tables the engine profiled within the window (table_name = catalog.schema.table).
bronze = []
for r in spark.sql(f"""SELECT DISTINCT table_name FROM {OPS}.sailfish_bronze_profile
                       WHERE ingest_hour >= current_timestamp() - INTERVAL {_lookback + 24} HOURS""").collect():
    parts = r["table_name"].split(".")
    if len(parts) == 3:
        bronze.append(dict(name=r["table_name"], fqn=dc.fqn_sql(*parts)))

_cutoff = (RUN_STARTED_AT - timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
unloaded_skipped = {}   # table -> reason, for unexpected cloud_files_state failures
not_streaming = []      # plain Delta bronze (SSS-written or the sandbox's synthetic tables): expected
for t in bronze:
    tname = dc.sql_str(t["name"])
    try:
        df = spark.sql(f"""
          WITH discovered AS (
            SELECT regexp_replace(path, '^dbfs:', '') AS file_path, commit_time
            FROM cloud_files_state(TABLE({t['fqn']}))
            WHERE commit_time >= current_timestamp() - INTERVAL {_lookback} HOURS
              AND commit_time <  TIMESTAMP '{_cutoff}'),
          landed AS (
            SELECT DISTINCT file_path FROM {OPS}.sailfish_bronze_files
            WHERE table_name = '{tname}'
              AND ingest_hour >= current_timestamp() - INTERVAL {_lookback + 24} HOURS)
          SELECT date_trunc('HOUR', d.commit_time) AS ingest_hour, '{tname}' AS table_name,
                 d.file_path, d.commit_time, current_timestamp() AS checked_at
          FROM discovered d LEFT ANTI JOIN landed l USING (file_path)""")
        # replaceWhere: this table's previous snapshot is replaced (an empty result clears it).
        (df.select(*dc.TABLE_COLS["sailfish_bronze_unloaded_files"]).write.mode("overwrite")
           .option("replaceWhere", f"table_name = '{tname}'")
           .saveAsTable(f"{OPS}.sailfish_bronze_unloaded_files"))
    except Exception as e:
        msg = (str(e).splitlines() or [repr(e)])[0][:200]
        if "NON_STREAMING_TABLE" in msg:
            not_streaming.append(t["name"])
        else:
            unloaded_skipped[t["name"]] = msg

# Drop snapshot rows for bronze tables no longer profiled (dropped / excluded) or whose
# cloud_files_state is now unavailable, so alert_bronze_unloaded_files can clear.
_keep = {t["name"] for t in bronze} - set(unloaded_skipped) - set(not_streaming)
_stale = ("TRUE" if not _keep else
          "table_name IS NULL OR table_name NOT IN (" + ", ".join(f"'{dc.sql_str(n)}'" for n in sorted(_keep)) + ")")
spark.sql(f"DELETE FROM {OPS}.sailfish_bronze_unloaded_files WHERE {_stale}")

if not_streaming:
    print(f"ℹ️  zero-row-files check skipped for {len(not_streaming)} bronze table(s) that are not SDP "
          f"streaming tables (cloud_files_state needs one), e.g. {not_streaming[0]}")
if unloaded_skipped:
    print("⚠️  cloud_files_state failed (multi-flow table, permissions, or older runtime) — skipped:")
    for k, v in unloaded_skipped.items():
        print(f"   {k}: {v}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Retention and summary

# COMMAND ----------

for tbl in dc.PROFILE_TABLES:
    spark.sql(f"DELETE FROM {OPS}.{tbl} WHERE ingest_hour < current_timestamp() - INTERVAL {RETENTION_DAYS} DAYS")
# Old epochs past retention, but always keep each flow's latest one. MERGE, not DELETE: Delta's
# DELETE rejects a multi-column `(flow, created_at) NOT IN (...)` predicate.
spark.sql(f"""
  MERGE INTO {OPS}.{dc.EPOCH_TABLE} AS t
  USING (SELECT flow, max(created_at) AS latest FROM {OPS}.{dc.EPOCH_TABLE} GROUP BY flow) AS s
  ON  t.flow = s.flow
  AND t.created_at < s.latest
  AND t.created_at < current_timestamp() - INTERVAL {RETENTION_DAYS} DAYS
  WHEN MATCHED THEN DELETE""")

summary = spark.sql(" UNION ALL ".join(
    f"SELECT '{v}' AS alert_view, findings, detail FROM {OPS}.{v}" for v in VIEWS))
display(summary)
