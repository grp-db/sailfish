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
# MAGIC   produced zero bronze rows, records monitored tables that no longer exist, and applies retention.
# MAGIC
# MAGIC Every view returns **one row**: `findings` (alert when `> 0`) and `detail` (what changed).
# MAGIC Thresholds default to `drift_lib.THRESHOLDS`; override any of them with the `thresholds` widget
# MAGIC (bundle variable `thresholds`). Views are recreated every run, so changes take effect on the next run.
# MAGIC Guide: `docs/sailfish_features/drift-monitoring.md`.
# MAGIC
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `step` | `refresh` | `setup` or `refresh` (see above). |
# MAGIC | `ops_schema` | `sailfish.ops` | `catalog.schema` for the profile tables and alert views. |
# MAGIC | `engine` | _(empty)_ | `setup` only: the engine about to profile (`sdp`); refuses a silent engine switch. |
# MAGIC | `allow_engine_switch` | `false` | Set `true` once when moving this ops schema to another engine (see the guide). |
# MAGIC | `unloaded_files_exclude_regex` | _(empty)_ | File paths expected to produce zero rows (e.g. a shared path where another pipeline owns half the files). |
# MAGIC | `retention_days` | `90` | Profile rows older than this are deleted each run. |
# MAGIC | `profile_started_at_ms` | _(empty)_ | Set by the job (`{{job.start_time.timestamp_ms}}`): files committed after the profiling step started are not checked yet. Blank = 5 minutes before this task (interactive runs). |
# MAGIC | `thresholds` | _(empty)_ | JSON overrides for `drift_lib.THRESHOLDS`, e.g. `{"silence_hours": 12, "min_new_key_rows": 50}`. |

# COMMAND ----------

dbutils.widgets.dropdown("step", "refresh", ["setup", "refresh"], "Step")
dbutils.widgets.text("ops_schema", "sailfish.ops", "Ops catalog.schema")
dbutils.widgets.text("engine", "", "Engine (setup step)")
dbutils.widgets.dropdown("allow_engine_switch", "false", ["false", "true"], "Allow engine switch")
dbutils.widgets.text("unloaded_files_exclude_regex", "", "Unloaded-files exclude regex")
dbutils.widgets.text("retention_days", "90", "Profile retention (days)")
dbutils.widgets.text("profile_started_at_ms", "", "Profile step start (epoch ms; set by the job)")
dbutils.widgets.text("thresholds", "", "Threshold overrides (JSON)")

# COMMAND ----------

import json
from datetime import datetime, timezone

import drift_lib as dc

STEP = dbutils.widgets.get("step").strip().lower() or "refresh"
OPS = dbutils.widgets.get("ops_schema").strip()
ENGINE = dbutils.widgets.get("engine").strip().lower()
UNLOADED_EXCLUDE_RE = dbutils.widgets.get("unloaded_files_exclude_regex").strip()
RETENTION_DAYS = int(dbutils.widgets.get("retention_days") or 90)
RUN_STARTED_AT = datetime.now(timezone.utc)
_overrides = json.loads(dbutils.widgets.get("thresholds").strip() or "{}")
_unknown = sorted(set(_overrides) - set(dc.THRESHOLDS))
if _unknown:
    raise ValueError(f"thresholds: unknown key(s) {_unknown}; valid keys: {sorted(dc.THRESHOLDS)}")
T = dict(dc.THRESHOLDS, **_overrides)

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

VIEWS = dc.build_views(OPS, UNLOADED_EXCLUDE_RE, T)
for name, ddl in VIEWS.items():
    spark.sql(ddl)
print(f"✅ {len(VIEWS)} alert views in {OPS}: {', '.join(VIEWS)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Files that produced zero bronze rows
# MAGIC Compares the files each bronze Auto Loader stream committed (`cloud_files_state`) with the
# MAGIC files that actually produced rows (`sailfish_bronze_files`). Catches files a reader silently
# MAGIC drops, e.g. CSV lines read by a JSON pipeline. Supported for **SDP streaming tables**; SSS
# MAGIC bronze tables (plain Delta + checkpoint path) are skipped with a note. If `cloud_files_state`
# MAGIC fails on a streaming table (usually privileges: it needs OWNER, or SELECT + MODIFY on DBR 17.2+),
# MAGIC the table is reported as "check could not run" instead of silently passing. If the profiling task
# MAGIC fails, this task doesn't run, so a stale `sailfish_bronze_files` never flags every recent file.
# MAGIC The bronze tables checked are the ones the engine profiled recently (from
# MAGIC `sailfish_bronze_profile`), so this task never needs its own discovery settings.

# COMMAND ----------

_lookback = T["unloaded_lookback_hours"]
# Bronze tables the engine profiled within the window (table_name = catalog.schema.table).
bronze = []
for r in spark.sql(f"""SELECT DISTINCT table_name FROM {OPS}.sailfish_bronze_profile
                       WHERE ingest_hour >= current_timestamp() - INTERVAL {_lookback + 24} HOURS""").collect():
    parts = r["table_name"].split(".")
    if len(parts) == 3:
        bronze.append(dict(name=r["table_name"], fqn=dc.fqn_sql(*parts)))

# Only files committed before the profiling step STARTED are known to have been profiled (each stream
# reads up to its own start). The job passes its start time; an interactive run falls back to 5 minutes
# before this task. Epoch seconds, so the session time zone can't shift the cutoff.
_started_ms = dbutils.widgets.get("profile_started_at_ms").strip()
_cutoff_s = int(_started_ms) // 1000 if _started_ms.isdigit() else int(RUN_STARTED_AT.timestamp()) - 300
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
              AND commit_time <  timestamp_seconds({_cutoff_s})),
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
            continue
        unloaded_skipped[t["name"]] = msg
        # Fail closed: replace this table's snapshot with a "check could not run" marker (commit_time
        # NULL, file_path = the error), which alert_bronze_unloaded_files reports, instead of clearing it.
        try:
            (spark.sql(f"""SELECT date_trunc('HOUR', current_timestamp()) AS ingest_hour, '{tname}' AS table_name,
                                  '{dc.sql_str(msg)}' AS file_path, CAST(NULL AS TIMESTAMP) AS commit_time,
                                  current_timestamp() AS checked_at""")
               .write.mode("overwrite").option("replaceWhere", f"table_name = '{tname}'")
               .saveAsTable(f"{OPS}.sailfish_bronze_unloaded_files"))
        except Exception as e2:
            print(f"⚠️  could not record the failed check for {t['name']}: {str(e2).splitlines()[0][:200]}")

# Drop snapshot rows for bronze tables no longer profiled (dropped / excluded) or that are not SDP
# streaming tables. Tables whose check failed keep their "could not run" marker.
_keep = {t["name"] for t in bronze} - set(not_streaming)
_stale = ("TRUE" if not _keep else
          "table_name IS NULL OR table_name NOT IN (" + ", ".join(f"'{dc.sql_str(n)}'" for n in sorted(_keep)) + ")")
spark.sql(f"DELETE FROM {OPS}.sailfish_bronze_unloaded_files WHERE {_stale}")

if not_streaming:
    print(f"ℹ️  zero-row-files check skipped for {len(not_streaming)} bronze table(s) that are not SDP "
          f"streaming tables (cloud_files_state needs one), e.g. {not_streaming[0]}")
if unloaded_skipped:
    print("⚠️  cloud_files_state failed (it needs OWNER, or SELECT + MODIFY on DBR 17.2+, on the streaming "
          "table; or an older runtime). Reported by alert_bronze_unloaded_files as 'check could not run':")
    for k, v in unloaded_skipped.items():
        print(f"   {k}: {v}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Monitored tables that no longer exist
# MAGIC A dropped or renamed table keeps its profile rows, so the volume check would report it "silent"
# MAGIC until those rows age out. Record the tables that are gone; `alert_feed_volume` skips them.

# COMMAND ----------

retired = []
for r in spark.sql(f"""SELECT DISTINCT table_name FROM {OPS}.sailfish_layer_counts
                       WHERE ingest_hour >= current_timestamp() - INTERVAL {T['rate_baseline_days']} DAYS
                         AND table_name IS NOT NULL""").collect():
    try:
        if not spark.catalog.tableExists(r["table_name"]):
            retired.append(r["table_name"])
    except Exception:
        pass   # a name the catalog API can't parse: assume it still exists (keep alerting on it)
(spark.createDataFrame([(n,) for n in retired], "table_name STRING")
   .selectExpr("table_name", "current_timestamp() AS checked_at")
   .write.mode("overwrite").saveAsTable(f"{OPS}.sailfish_retired_tables"))
if retired:
    print(f"ℹ️  {len(retired)} monitored table(s) no longer exist; the volume check skips them, e.g. {retired[0]}")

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
