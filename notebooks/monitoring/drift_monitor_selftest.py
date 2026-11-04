# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish — Drift Monitor self-test
# MAGIC
# MAGIC Proves `drift_monitor.py` end to end **without production data**. It builds a throwaway schema with
# MAGIC synthetic Sailfish-shaped bronze / silver / gold tables (8 days of backdated history), injects
# MAGIC drift into one feed, runs the monitor against that schema only, and asserts every alert view.
# MAGIC
# MAGIC | Feed | Story | Expected |
# MAGIC |---|---|---|
# MAGIC | `demo_vpc` | headerless CSV for 8 days; 12 h ago the provider switches to Firehose JSON-in-CSV (new file shape, new/missing keys, time fallback, 5× volume); silver starts dropping half the rows and loses IPs; gold maps to a new class / version with unknown activity and some bad `type_uid` | fires every check |
# MAGIC | `demo_silent` | steady, stops 10 h ago | `alert_feed_volume` = silent (bronze, silver, gold) |
# MAGIC | `demo_okta` | steady JSON for 8 days | **nothing** |
# MAGIC | `demo_young` | steady, only 30 h old, high volume | **nothing** (no false "spike" on a young feed) |
# MAGIC | `demo_reprocessed` | steady, but gold was rewritten just now (`metadata.processed_time` = now) | **nothing**; gold counts still spread over 8 days of file hours (read from the `raw_data` JSON string) |
# MAGIC
# MAGIC It also checks the profiling mechanics: a second run with no new data adds no profile rows, and
# MAGIC resetting one checkpoint re-profiles the table instead of silently dropping its writes.
# MAGIC
# MAGIC `alert_bronze_unloaded_files` needs `cloud_files_state` on an SDP streaming table, so it is skipped
# MAGIC here (plain Delta tables). Everything is created under `<catalog>.<schema>` / `<catalog>.<schema>_ops`
# MAGIC and dropped on the next run (or with `cleanup = yes`).

# COMMAND ----------

dbutils.widgets.text("catalog", "sandbox", "Sandbox catalog (you need CREATE SCHEMA)")
dbutils.widgets.text("schema", "sailfish_drift_selftest", "Throwaway schema")
dbutils.widgets.dropdown("cleanup", "no", ["no", "yes"], "Drop everything after the test")

CAT = dbutils.widgets.get("catalog").strip()
SCH = dbutils.widgets.get("schema").strip()
# Safety guard: this notebook DROPs <schema> and <schema>_ops with CASCADE before building.
# Refuse anything that doesn't look like a throwaway self-test schema.
if not CAT or "selftest" not in SCH.lower():
    raise ValueError(f"Refusing to run: schema {SCH!r} must contain 'selftest' "
                     f"(it is dropped with CASCADE), and catalog must be set.")
OPS_SCH = f"{SCH}_ops"
DEMO = f"`{CAT}`.`{SCH}`"
OPS = f"{CAT}.{OPS_SCH}"
CKPT_ROOT = f"/Volumes/{CAT}/{OPS_SCH}/checkpoints/drift_monitor"
MONITOR = "./drift_monitor"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Reset and build synthetic tables

# COMMAND ----------

import re

try:
    dbutils.fs.rm(CKPT_ROOT, True)
except Exception:
    pass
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
        time = "IF(drifted, processed_time, processed_time - INTERVAL 3 MINUTES)"
    else:
        data = f"parse_json(to_json({JSON_EVT}))"
        fpath = (f"concat('s3://demo-bucket/{feed}/', date_format(processed_time, 'yyyy/MM/dd/HH'), "
                 f"'/events_', md5(concat('{feed}', h)), '.json')")
        time = "processed_time - INTERVAL 3 MINUTES"

    # Bronze: same columns the engine produces.
    spark.sql(f"""
      CREATE TABLE {DEMO}.`{feed}_bronze` AS
      SELECT uuid() AS dsl_id, {time} AS time, to_date({time}) AS date, 's3' AS source, '{feed}' AS sourcetype,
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

PARAMS = dict(
    catalogs=CAT,
    ops_schema=OPS,
    checkpoint_root=CKPT_ROOT,
    exclude_table_regex=rf"^(?!{re.escape(CAT.lower())}\.{re.escape(SCH.lower())}\.)",
    layers="bronze,silver,gold",
)


def run_monitor():
    dbutils.notebook.run(MONITOR, 3600, PARAMS)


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
    if view != "alert_feed_volume" and "demo_silent" in detail:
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

display(spark.createDataFrame(results, "check STRING, status STRING, findings BIGINT, problems STRING, detail STRING"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Incremental + checkpoint-reset mechanics

# COMMAND ----------

before = layer_rows("bronze", "demo_okta_bronze")

# a) Re-run with no new data: profiles must not grow (each row is read once).
run_monitor()
after_rerun = layer_rows("bronze", "demo_okta_bronze")

# b) Reset one table's checkpoint: the fresh stream re-profiles the table. With a fixed txnAppId its
#    writes would be silently deduplicated against the old stream's batch ids and the count would not move.
okta_key = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{CAT}.{SCH}.demo_okta_bronze".lower())
dbutils.fs.rm(f"{CKPT_ROOT}/bronze/{okta_key}", True)
run_monitor()
after_reset = layer_rows("bronze", "demo_okta_bronze")

mech = [
    ("incremental: rerun adds nothing", after_rerun == before, f"{before} → {after_rerun}"),
    ("checkpoint reset re-profiles (not dropped)", after_reset == 2 * before, f"{before} → {after_reset} (expect {2 * before})"),
]
for name, ok, info in mech:
    print(f"{'PASS' if ok else 'FAIL'}  {name}: {info}")
    if not ok:
        failed.append(name)

# COMMAND ----------

if dbutils.widgets.get("cleanup") == "yes":
    dbutils.fs.rm(CKPT_ROOT, True)
    spark.sql(f"DROP SCHEMA IF EXISTS `{CAT}`.`{OPS_SCH}` CASCADE")
    spark.sql(f"DROP SCHEMA IF EXISTS {DEMO} CASCADE")

if failed:
    raise AssertionError(f"{len(failed)} check(s) failed: {', '.join(failed)}")
print("✅ all drift-monitor self-test checks passed")
