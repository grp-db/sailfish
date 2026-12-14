# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish — Drift Monitor sandbox test (sbx)
# MAGIC
# MAGIC Proves the drift monitor end to end **without production data**, for either profiling engine
# MAGIC (`engine` widget): `sss` runs `sss_drift_monitor.py`; `sdp` creates a temporary serverless
# MAGIC pipeline from `sdp_drift_monitor.py` (Databricks SDK) and runs updates. Both then run
# MAGIC `drift_maintenance.py`. It builds a throwaway schema with synthetic Sailfish-shaped bronze /
# MAGIC silver / gold tables (8 days of backdated history), injects drift into one feed, runs the
# MAGIC monitor against that schema only, and asserts every alert view.
# MAGIC
# MAGIC | Feed | Story | Expected |
# MAGIC |---|---|---|
# MAGIC | `demo_vpc` | headerless CSV for 8 days; 12 h ago the provider switches to Firehose JSON-in-CSV (new file shape, new/missing keys, time fallback, 5× volume); silver starts dropping half the rows and loses IPs, and the other half of the JSON rows fail the record contract into `demo_vpc_quarantine`; gold maps to a new class / version with unknown activity and some bad `type_uid` | fires every check, including `alert_quarantine_rows` (`json_in_csv`), and all 4 group alerts |
# MAGIC | `demo_silent` | steady, stops 10 h ago | `alert_feed_volume` = silent (bronze, silver, gold) |
# MAGIC | `demo_okta` | steady JSON for 8 days | **nothing** |
# MAGIC | `demo_young` | steady, only 30 h old, high volume | **nothing** (no false "spike" on a young feed) |
# MAGIC | `demo_reprocessed` | steady, but gold was rewritten just now (`metadata.processed_time` = now) | **nothing**; gold counts still spread over 8 days of file hours (read from the `raw_data` JSON string) |
# MAGIC
# MAGIC It also checks the profiling mechanics: a second run with no new data adds no profile rows, and
# MAGIC a reset (SSS: delete one table's checkpoint; SDP: full refresh) re-profiles instead of silently
# MAGIC dropping the writes.
# MAGIC
# MAGIC `alert_bronze_unloaded_files` needs `cloud_files_state` on an SDP streaming table, so it is skipped
# MAGIC here (plain Delta tables). Everything is created under `<catalog>.<schema>` / `<catalog>.<schema>_ops`
# MAGIC and dropped on the next run (or with `cleanup = yes`).

# COMMAND ----------

dbutils.widgets.text("catalog", "sandbox", "Sandbox catalog (you need CREATE SCHEMA)")
dbutils.widgets.text("schema", "sailfish_drift_sbx", "Throwaway schema")
dbutils.widgets.dropdown("engine", "sss", ["sss", "sdp"], "Profiling engine")
dbutils.widgets.dropdown("cleanup", "no", ["no", "yes"], "Drop everything after the test")

CAT = dbutils.widgets.get("catalog").strip()
SCH = dbutils.widgets.get("schema").strip()
# Safety guard: this notebook DROPs <schema> and <schema>_ops with CASCADE before building.
# Refuse anything that doesn't look like a throwaway drift sandbox schema.
if not CAT or "drift_sbx" not in SCH.lower():
    raise ValueError(f"Refusing to run: schema {SCH!r} must contain 'drift_sbx' "
                     f"(it is dropped with CASCADE), and catalog must be set.")
OPS_SCH = f"{SCH}_ops"
DEMO = f"`{CAT}`.`{SCH}`"
OPS = f"{CAT}.{OPS_SCH}"
CKPT_ROOT = f"/Volumes/{CAT}/{OPS_SCH}/checkpoints/drift_monitor"
ENGINE = dbutils.widgets.get("engine").strip().lower()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Reset and build synthetic tables

# COMMAND ----------

import re
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import pipelines as P

w = WorkspaceClient()
ME = w.current_user.me().user_name
# SDP engine only. Unique per user + catalog + schema, so concurrent sandbox runs never collide.
PIPELINE_NAME = "sailfish_drift_sbx__" + re.sub(r"[^A-Za-z0-9_]", "_", f"{ME}__{CAT}__{SCH}")


def delete_sbx_pipelines():
    """Delete only this user's sandbox pipeline with exactly this name (LIKE is only a prefilter)."""
    for p in w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NAME}'"):
        if p.name == PIPELINE_NAME and p.creator_user_name == ME:
            w.pipelines.delete(p.pipeline_id)


# A previous SDP sandbox pipeline holds checkpoints for tables this run recreates: delete it.
delete_sbx_pipelines()
# No separate checkpoint delete: dropping the ops schema CASCADE removes its checkpoint Volume,
# and a fresh Volume is created below (an rm on a missing schema only printed SCHEMA_NOT_FOUND).
spark.sql(f"DROP SCHEMA IF EXISTS `{CAT}`.`{OPS_SCH}` CASCADE")
spark.sql(f"DROP SCHEMA IF EXISTS {DEMO} CASCADE")
spark.sql(f"CREATE SCHEMA {DEMO}")
spark.sql(f"CREATE SCHEMA `{CAT}`.`{OPS_SCH}`")
spark.sql(f"CREATE VOLUME `{CAT}`.`{OPS_SCH}`.checkpoints")

# feed, hours of history, rows/hour, drift in the last N hours (None = none), no rows in the last N hours
FEEDS = [
    dict(feed="demo_vpc",         hist=192, rate=40,  drift=12,   stop=0,  kind="csv"),
    dict(feed="demo_silent",      hist=192, rate=40,  drift=None, stop=10, kind="json"),
    dict(feed="demo_okta",        hist=192, rate=40,  drift=None, stop=0,  kind="json"),
    dict(feed="demo_young",       hist=30,  rate=200, drift=None, stop=0,  kind="json"),
    dict(feed="demo_reprocessed", hist=192, rate=40,  drift=None, stop=0,  kind="json", regold=True),
]
DRIFT_MULT = 5

CSV_OLD = "named_struct('_c0', '2', " + ", ".join(f"'_c{k}', concat('v{k}_', i)" for k in range(1, 14)) + ")"
CSV_NEW = ("named_struct('_c0', concat('{\"version\":2,\"account_id\":\"', i, '\"'), "
           + ", ".join(f"'_c{k}', concat('v{k}_', i)" for k in list(range(1, 5)) + list(range(14, 21))) + ")")
JSON_EVT = ("named_struct('eventType', 'user.session.start', 'actor', concat('user', i % 7), "
            "'outcome', 'SUCCESS', 'published', CAST(processed_time AS STRING), 'uuid', md5(CAST(i AS STRING)))")


def events(f):
    """One row per synthetic event: hours ago (h), row index (i), processed_time, drifted flag."""
    drift = f["drift"] if f["drift"] is not None else -1
    return spark.sql(f"""
      SELECT h, i, h < {drift} AS drifted,
             current_timestamp() - make_dt_interval(0, h, (i * 7) % 55, 0) AS processed_time
      FROM (SELECT explode(sequence({f['stop']}, {f['hist'] - 1})) AS h)
      LATERAL VIEW explode(sequence(1, IF(h < {drift}, {f['rate'] * DRIFT_MULT}, {f['rate']}))) r AS i""")


for f in FEEDS:
    feed = f["feed"]
    events(f).createOrReplaceTempView("ev")
    if f["kind"] == "csv":
        # separate to_json per branch: IF() cannot mix two structs with different fields
        data = f"parse_json(IF(drifted, to_json({CSV_NEW}), to_json({CSV_OLD})))"
        fpath = ("IF(drifted, "
                 "concat('s3://demo-bucket/firehose/', date_format(processed_time, 'yyyy/MM/dd/HH'), '/stream-1-', "
                 "  date_format(processed_time, 'yyyy-MM-dd-HH'), '-00-00-', "
                 "  regexp_replace(md5(concat('" + feed + "', h)), '^(.{8})(.{4})(.{4})(.{4})(.{12})$', '$1-$2-$3-$4-$5')), "
                 "concat('s3://demo-bucket/AWSLogs/123456789012/vpcflowlogs/us-east-1/', date_format(processed_time, 'yyyy/MM/dd'), "
                 "  '/123456789012_vpcflowlogs_us-east-1_fl-0abc1234_', date_format(processed_time, 'yyyyMMdd'), 'T', "
                 "  date_format(processed_time, 'HH'), '00Z_', md5(concat('" + feed + "', h)), '.log.gz'))")
        time_expr = "IF(drifted, processed_time, processed_time - INTERVAL 3 MINUTES)"
    else:
        data = f"parse_json(to_json({JSON_EVT}))"
        fpath = (f"concat('s3://demo-bucket/{feed}/', date_format(processed_time, 'yyyy/MM/dd/HH'), "
                 f"'/events_', md5(concat('{feed}', h)), '.json')")
        time_expr = "processed_time - INTERVAL 3 MINUTES"

    # Bronze: same columns the engine produces.
    spark.sql(f"""
      CREATE TABLE {DEMO}.`{feed}_bronze` AS
      SELECT uuid() AS dsl_id, {time_expr} AS time, to_date({time_expr}) AS date, 's3' AS source, '{feed}' AS sourcetype,
             {data} AS data,
             named_struct('file_path', {fpath}, 'file_name', regexp_extract({fpath}, '[^/]+$', 0),
                          'file_size', CAST(1024 AS BIGINT),
                          'file_modification_time', processed_time - INTERVAL 5 MINUTES) AS _metadata,
             processed_time, drifted, i
      FROM ev""")

    # Silver: preserve bronze columns + parsed fields. Drifted rows: half dropped, IPs NULL.
    spark.sql(f"""
      CREATE TABLE {DEMO}.`{feed}_silver` AS
      SELECT dsl_id, time, date, source, sourcetype, data, _metadata, processed_time,
             IF(drifted, NULL, concat('10.0.', i % 250, '.1')) AS src_ip,
             IF(drifted, NULL, concat('10.1.', i % 250, '.2')) AS dst_ip,
             'ACCEPT' AS action, CAST(i * 10 AS STRING) AS bytes, drifted, i
      FROM {DEMO}.`{feed}_bronze` WHERE NOT drifted OR i % 2 = 0""")

    # Quarantine (the record-contract pattern, see 3-silver-patterns.md): the drifted rows that silver
    # rejected, kept whole. Only feeds that drift have one; an empty quarantine must stay silent.
    if f["drift"] is not None:
        spark.sql(f"""
          CREATE TABLE {DEMO}.`{feed}_quarantine` AS
          SELECT dsl_id, time, date, source, sourcetype, data, _metadata, processed_time
          FROM {DEMO}.`{feed}_bronze` WHERE drifted AND i % 2 = 1""")

    # Gold: OCSF base columns, raw_data exactly as the presets build it (VARIANT holding a JSON string).
    gold_pt = "current_timestamp()" if f.get("regold") else "processed_time + INTERVAL 2 MINUTES"
    spark.sql(f"""
      {'CREATE TABLE ' + DEMO + '.demo_network_activity AS' if feed == FEEDS[0]['feed'] else 'INSERT INTO ' + DEMO + '.demo_network_activity'}
      SELECT dsl_id, time,
             named_struct('log_name', sourcetype, 'log_provider', 'demo', 'log_version', IF(drifted, '1.4', '1.3'),
                          'processed_time', {gold_pt}) AS metadata,
             IF(drifted, 4002, 4001) AS class_uid,
             IF(drifted, 0, 1) AS activity_id, 1 AS status_id, 1 AS severity_id,
             CAST(IF(drifted AND i % 10 = 0, 0, IF(drifted, 4002, 4001) * 100 + IF(drifted, 0, 1)) AS BIGINT) AS type_uid,
             array(named_struct('name', 'src_endpoint.ip', 'type', 'IP Address', 'value', coalesce(src_ip, '0.0.0.0'))) AS observables,
             named_struct('ip', src_ip, 'port', 443) AS src_endpoint,
             named_struct('ip', dst_ip, 'port', 50000) AS dst_endpoint,
             CAST(to_json(named_struct('payload', data, 'source', source, 'sourcetype', sourcetype, '_metadata', _metadata)) AS VARIANT) AS raw_data,
             to_variant_object(named_struct('bytes', bytes)) AS unmapped
      FROM {DEMO}.`{feed}_silver`""")

for f in FEEDS:
    n = spark.table(f"{DEMO}.`{f['feed']}_bronze`").count()
    print(f"{f['feed']:18s} bronze rows={n}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Run the monitor (scoped to the throwaway schema)

# COMMAND ----------

EXCLUDE = rf"^(?!{re.escape(CAT.lower())}\.{re.escape(SCH.lower())}\.)"
SCOPE = dict(catalogs=CAT, ops_schema=OPS, exclude_table_regex=EXCLUDE, layers="bronze,silver,gold")
_pipeline_id = None
# The synthetic history is 8 days deep. SSS applies the initial lookback by commit time (all
# fresh here), SDP by each row's processed time, so profile 10 days for both to see it all.
LOOKBACK_DAYS = "10"


def _sdp_pipeline_id():
    """Create (once) a temporary serverless pipeline from sdp_drift_monitor.py next to this notebook."""
    global _pipeline_id
    if _pipeline_id is None:
        nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        lib = nb.rsplit("/", 1)[0] + "/sdp_drift_monitor.py"
        lib = lib if lib.startswith("/Workspace") else "/Workspace" + lib
        conf = {f"dsl_lite.drift.{k}": v for k, v in SCOPE.items()}
        conf["dsl_lite.drift.initial_lookback_days"] = LOOKBACK_DAYS
        _pipeline_id = w.pipelines.create(
            name=PIPELINE_NAME, catalog=CAT, schema=OPS_SCH, serverless=True, continuous=False,
            development=True, configuration=conf,
            libraries=[P.PipelineLibrary(file=P.FileLibrary(path=lib))]).pipeline_id
        print(f"created SDP sandbox pipeline {PIPELINE_NAME} ({_pipeline_id}) from {lib}")
    return _pipeline_id


def _run_pipeline(full_refresh=False, timeout_min=45):
    pid = _sdp_pipeline_id()
    upd = w.pipelines.start_update(pid, full_refresh=full_refresh).update_id
    deadline = time.time() + timeout_min * 60
    while True:
        state = w.pipelines.get_update(pid, upd).update.state.value
        if state == "COMPLETED":
            return
        if state in ("FAILED", "CANCELED"):
            raise RuntimeError(f"SDP sandbox pipeline update {upd} ended {state}; see the pipeline event log")
        if time.time() > deadline:
            w.pipelines.stop(pid)
            raise TimeoutError(f"SDP sandbox pipeline update {upd} still {state} after {timeout_min} min; stopped it")
        time.sleep(15)


def run_monitor(full_refresh=False):
    """One monitor run, as the bundle's job would do it for the selected engine."""
    if ENGINE == "sss":
        dbutils.notebook.run("./sss_drift_monitor", 3600,
                             dict(SCOPE, checkpoint_root=CKPT_ROOT, initial_lookback_days=LOOKBACK_DAYS))
    else:
        dbutils.notebook.run("./drift_maintenance", 600, dict(step="setup", ops_schema=OPS, engine="sdp"))
        _run_pipeline(full_refresh)
    dbutils.notebook.run("./drift_maintenance", 1800, dict(step="refresh", ops_schema=OPS))


def layer_rows(layer, table_suffix):
    return spark.sql(f"""SELECT coalesce(sum(row_count), 0) AS n FROM {OPS}.sailfish_layer_counts
                         WHERE layer = '{layer}' AND table_name LIKE '%.{table_suffix}'""").first()["n"]


run_monitor()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Assert alert views

# COMMAND ----------

# view → substrings that must ALL appear in `detail` ([] = must not fire)
EXPECT = {
    "alert_bronze_new_file_shape":   ["demo_vpc_bronze"],
    "alert_bronze_new_content_kind": ["json_in_csv"],
    "alert_bronze_new_keys":         ["demo_vpc_bronze", "_c14"],
    "alert_bronze_missing_keys":     ["demo_vpc_bronze", "keys disappeared"],
    "alert_bronze_parse_quality":    ["demo_vpc_bronze", "time fell back"],
    "alert_bronze_unloaded_files":   [],          # plain Delta: cloud_files_state unavailable → skipped
    "alert_feed_volume":             ["demo_vpc_bronze", "spike", "demo_silent", "silent"],
    "alert_layer_ratio_shift":       ["demo_vpc"],
    "alert_null_rate_jump":          ["demo_vpc_silver", "src_ip", "demo_network_activity", "src_endpoint.ip"],
    "alert_gold_quality":            ["demo_vpc", "activity_id unknown", "type_uid"],
    "alert_gold_new_class_uid":      ["demo_vpc", "4002"],
    "alert_gold_new_log_version":    ["demo_vpc", "1.4"],
    "alert_quarantine_rows":         ["demo_vpc_quarantine", "json_in_csv"],
    # The 4 group views the SQL alerts read: each must carry its member checks' tagged detail.
    "alert_group_pollution":         ["[quarantine_rows]", "[bronze_new_content_kind]", "[bronze_new_keys]"],
    "alert_group_parse_quality":     ["[null_rate_jump]", "[gold_quality]", "[bronze_parse_quality]"],
    "alert_group_flow":              ["[feed_volume]", "[layer_ratio_shift]"],
    "alert_group_info":              ["[gold_new_class_uid]", "[gold_new_log_version]"],
}
CONTROLS = ["demo_okta", "demo_young", "demo_reprocessed"]   # must never appear in any detail

results, failed = [], []
for view, needles in EXPECT.items():
    row = spark.sql(f"SELECT findings, detail FROM {OPS}.{view}").first()
    findings, detail = row["findings"], row["detail"] or ""
    problems = []
    if needles and findings == 0:
        problems.append("did not fire")
    problems += [f"missing '{n}'" for n in needles if n not in detail]
    if not needles and findings:
        problems.append(f"fired unexpectedly ({findings})")
    problems += [f"control '{c}' fired" for c in CONTROLS if c in detail]
    if view not in ("alert_feed_volume", "alert_group_flow") and "demo_silent" in detail:
        problems.append("control 'demo_silent' fired")
    status = "PASS" if not problems else "FAIL"
    results.append((view, status, findings, "; ".join(problems), detail[:400]))
    if problems:
        failed.append(view)

# Mechanism: gold row counts are bucketed by the file time read from the raw_data JSON string,
# so the "reprocessed just now" gold rows still spread over ~8 days of hours.
gold_hours = spark.sql(f"""SELECT count(DISTINCT ingest_hour) AS n FROM {OPS}.sailfish_layer_counts
                           WHERE layer = 'gold' AND log_name = 'demo_reprocessed'""").first()["n"]
ok = gold_hours >= 150
results.append(("mechanism: gold file-time bucketing", "PASS" if ok else "FAIL", gold_hours,
                 "" if ok else f"gold demo_reprocessed spans {gold_hours} hours (expected ~192)", ""))
if not ok:
    failed.append("gold file-time bucketing")

# Controls must actually have been profiled, or "never appears in any detail" proves nothing.
for c in CONTROLS:
    n = layer_rows("bronze", f"{c}_bronze")
    results.append((f"control profiled: {c}", "PASS" if n > 0 else "FAIL", n,
                    "" if n > 0 else "no bronze rows profiled (discovery / scope regression?)", ""))
    if n == 0:
        failed.append(f"control {c} not profiled")

# Mechanism: per-file random ids in file names (CloudTrail's UniqueString, ALB's random string) collapse
# to one shape per producer, so alert_bronze_new_file_shape doesn't fire on every new file.
from pyspark.sql import functions as F

import drift_lib as dc
_names = [
    ("cloudtrail", "111122223333_CloudTrail_us-east-2_20150801T0210Z_Mu0KsOhtH1ar15ZZ.json.gz"),
    ("cloudtrail", "111122223333_CloudTrail_us-east-2_20150801T0215Z_X2pLqT8vZ0aB4cDe.json.gz"),
    ("cloudtrail", "111122223333_CloudTrail_us-east-2_20150801T0220Z_7hGtKq0PzR3sW9yU.json.gz"),
    ("alb", "123456789012_elasticloadbalancing_us-east-2_app.my-lb.1234567890abcdef_20140215T2340Z_172.160.001.192_20sg8hgm.log.gz"),
    ("alb", "123456789012_elasticloadbalancing_us-east-2_app.my-lb.1234567890abcdef_20140215T2345Z_172.160.001.192_5ux7wqab.log.gz"),
    ("alb", "123456789012_elasticloadbalancing_us-east-2_app.my-lb.1234567890abcdef_20140215T2350Z_172.160.001.192_abcdwxyz.log.gz"),
    ("vpc", "123456789012_vpcflowlogs_us-east-1_fl-1234abcd_20180620T1620Z_fe123456.log.gz"),
    ("vpc", "123456789012_vpcflowlogs_us-east-1_fl-1234abcd_20180620T1625Z_0a1b2c3d.log.gz"),
    ("firehose", "stream-1-2019-01-01-00-00-00-0f8fad5b-d9cb-469f-a165-70867728950e"),
    ("firehose", "stream-1-2019-01-01-01-00-00-1b4e28ba-2fa1-11d2-883f-0016d3cca427"),
]
_shapes = {r["producer"]: r["shapes"] for r in spark.createDataFrame(_names, "producer STRING, file_name STRING")
           .selectExpr("producer", f"{dc.NAME_SHAPE} AS shape")
           .groupBy("producer").agg(F.countDistinct("shape").alias("shapes")).collect()}
_bad = {p: n for p, n in _shapes.items() if n != 1}
results.append(("mechanism: one file-name shape per producer", "PASS" if not _bad else "FAIL", len(_bad),
                "" if not _bad else f"producers with several shapes: {_bad}", ""))
if _bad:
    failed.append("file-name shape normalization")

display(spark.createDataFrame(results, "check STRING, status STRING, findings BIGINT, problems STRING, detail STRING"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Incremental + checkpoint-reset mechanics

# COMMAND ----------

before = layer_rows("bronze", "demo_okta_bronze")

# a) Re-run with no new data: profiles must not grow (each row is read once).
run_monitor()
after_rerun = layer_rows("bronze", "demo_okta_bronze")

# b) Reset: the fresh stream re-profiles the table. With a fixed txnAppId its writes would be silently
#    deduplicated against the old stream's batch ids and the count would not move.
#    SSS: delete one table's checkpoint. SDP: full refresh (every flow restarts at batch 0).
if ENGINE == "sss":
    okta_key = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{CAT}.{SCH}.demo_okta_bronze".lower())
    dbutils.fs.rm(f"{CKPT_ROOT}/bronze/{okta_key}", True)
    run_monitor()
else:
    run_monitor(full_refresh=True)
after_reset = layer_rows("bronze", "demo_okta_bronze")

# before > 0 guards both checks: with nothing profiled they would pass as 0 == 0.
mech = [
    ("incremental: rerun adds nothing", before > 0 and after_rerun == before, f"{before} → {after_rerun}"),
    ("checkpoint reset re-profiles (not dropped)", before > 0 and after_reset == 2 * before,
     f"{before} → {after_reset} (expect {2 * before})"),
]
for name, ok, info in mech:
    print(f"{'PASS' if ok else 'FAIL'}  {name}: {info}")
    if not ok:
        failed.append(name)

# COMMAND ----------

if dbutils.widgets.get("cleanup") == "yes":
    delete_sbx_pipelines()
    dbutils.fs.rm(CKPT_ROOT, True)
    spark.sql(f"DROP SCHEMA IF EXISTS `{CAT}`.`{OPS_SCH}` CASCADE")
    spark.sql(f"DROP SCHEMA IF EXISTS {DEMO} CASCADE")

if failed:
    raise AssertionError(f"{len(failed)} check(s) failed: {', '.join(failed)}")
print("✅ all drift-monitor sandbox checks passed")
