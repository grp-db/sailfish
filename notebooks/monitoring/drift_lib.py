"""Shared code for the Sailfish drift monitor (both profiling engines).

Imported by notebooks/monitoring/sss_drift_monitor.py (SSS), sdp_drift_monitor.py (SDP) and
drift_maintenance.py. A plain Python module (no notebook header) so notebooks and the SDP
pipeline can `import drift_lib` from the same folder.

Both engines run the SAME per-batch handlers (make_handler): SSS through
`writeStream.foreachBatch`, SDP through `@dp.foreach_batch_sink`. They write the same plain Delta
profile tables, created by setup(), so the alert views and dashboard don't depend on the engine.
"""

import re
import uuid
import zlib

from pyspark.sql import functions as F


def sql_str(s: str) -> str:
    """Escape a Python string for use inside a single-quoted SQL literal."""
    return s.replace("\\", "\\\\").replace("'", "\\'")


def q(name: str) -> str:
    """Backtick-quote one identifier part."""
    return "`" + name.replace("`", "``") + "`"


def fqn_sql(cat: str, sch: str, tbl: str) -> str:
    return f"{q(cat)}.{q(sch)}.{q(tbl)}"


def split_ops(ops: str):
    if ops.count(".") != 1:
        raise ValueError(f"ops_schema must be catalog.schema, got {ops!r}")
    return tuple(ops.split("."))


# ── Thresholds (alert views) ───────────────────────────────────────────────────
THRESHOLDS = dict(
    recent_hours=24,          # "recent" window for every alert
    baseline_days=30,         # baseline for new file shape / content kind / keys / class / version
    rate_baseline_days=7,     # baseline for rate, ratio and volume checks
    min_rows=100,             # ignore (table, sourcetype) pairs with fewer recent rows than this
    min_new_key_rows=10,      # a new key must appear in at least this many sampled rows
    key_present_pct=95,       # "missing key": present in >= this % of baseline rows ...
    key_gone_pct=50,          # ... and now in < this % of recent rows
    rate_jump_pts=5,          # bronze parse-quality / gold quality: alert when a rate rises by >= N points
    null_jump_pts=20,         # silver/gold column null rate: alert when it rises by >= N points
    volume_window_hours=6,    # volume check window
    silence_hours=6,          # no rows for this long (with a non-trivial baseline) = silent
    spike_factor=3.0,         # recent window > N x baseline window
    drop_factor=0.3,          # recent window < N x baseline window
    min_window_rows=100,      # volume check ignores feeds whose baseline window is smaller
    ratio_shift=0.2,          # silver/bronze or gold/bronze ratio moved by >= 20% relative
    unloaded_lookback_hours=48,
    min_unloaded_files=1,
    min_quarantine_rows=1,    # any quarantined row is pollution worth a look
)


# ── Profile tables ─────────────────────────────────────────────────────────────
PROFILE_DDL = {
    "sailfish_bronze_profile": """
        ingest_hour TIMESTAMP, table_name STRING, source STRING, sourcetype STRING,
        dir_shape STRING, name_shape STRING, file_ext STRING, content_kind STRING,
        row_count BIGINT, null_raw_rows BIGINT, null_time_rows BIGINT,
        time_fallback_rows BIGINT, future_time_rows BIGINT, sample_file STRING,
        batch_id BIGINT, profiled_at TIMESTAMP""",
    "sailfish_bronze_keys": """
        ingest_hour TIMESTAMP, table_name STRING, sourcetype STRING, key STRING,
        row_count BIGINT, sample_fraction DOUBLE, batch_id BIGINT, profiled_at TIMESTAMP""",
    "sailfish_bronze_files": """
        ingest_hour TIMESTAMP, table_name STRING, sourcetype STRING, file_path STRING,
        row_count BIGINT, batch_id BIGINT, profiled_at TIMESTAMP""",
    "sailfish_bronze_unloaded_files": """
        ingest_hour TIMESTAMP, table_name STRING, file_path STRING, commit_time TIMESTAMP,
        checked_at TIMESTAMP""",
    "sailfish_quarantine_profile": """
        ingest_hour TIMESTAMP, table_name STRING, sourcetype STRING, content_kind STRING,
        row_count BIGINT, sample_file STRING, batch_id BIGINT, profiled_at TIMESTAMP,
        source STRING""",
    # log_name = bronze/silver sourcetype or gold metadata.log_name (per-table checks, dashboard);
    # source + sourcetype identify the feed across layers (gold reads them from raw_data), because a
    # sourcetype alone is not unique across presets (e.g. azure + gcp 'firewall').
    "sailfish_layer_counts": """
        ingest_hour TIMESTAMP, layer STRING, table_name STRING, log_name STRING,
        row_count BIGINT, batch_id BIGINT, profiled_at TIMESTAMP,
        source STRING, sourcetype STRING""",
    "sailfish_null_profile": """
        ingest_hour TIMESTAMP, layer STRING, table_name STRING, log_name STRING,
        column_name STRING, row_count BIGINT, null_rows BIGINT,
        batch_id BIGINT, profiled_at TIMESTAMP""",
    "sailfish_gold_quality": """
        ingest_hour TIMESTAMP, table_name STRING, log_name STRING, log_version STRING,
        class_uid INT, row_count BIGINT, activity_unknown_rows BIGINT,
        status_unknown_rows BIGINT, severity_unknown_rows BIGINT,
        type_uid_mismatch_rows BIGINT, empty_observables_rows BIGINT,
        null_time_rows BIGINT, future_time_rows BIGINT, null_dsl_id_rows BIGINT,
        batch_id BIGINT, profiled_at TIMESTAMP""",
    # Monitored tables that no longer exist (snapshot, rewritten by drift_maintenance.py), so the
    # volume check stops reporting a dropped or retired table as "silent".
    "sailfish_retired_tables": """
        table_name STRING, checked_at TIMESTAMP""",
}
TABLE_COLS = {t: [c.strip().split()[0] for c in cols.split(",") if c.strip()] for t, cols in PROFILE_DDL.items()}
SNAPSHOT_TABLES = {"sailfish_bronze_unloaded_files", "sailfish_retired_tables"}   # rewritten each run
PROFILE_TABLES = [t for t in PROFILE_DDL if t not in SNAPSHOT_TABLES]
EPOCH_TABLE = "sailfish_drift_epochs"     # SDP: txnAppId epoch per flow (see sdp_app_id)
ENGINE_TABLE = "sailfish_drift_engine"    # which profiling engine owns this ops schema (see claim_engine)


def setup(spark, ops: str, checkpoint_root: str = None):
    """Create the ops schema, every profile table (plain Delta) and the SDP epoch table; optionally
    the SSS checkpoint Volume. Idempotent; runs before either engine profiles anything."""
    cat, sch = split_ops(ops)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {q(cat)}.{q(sch)}")
    for tbl, cols in PROFILE_DDL.items():
        cluster = "CLUSTER BY (ingest_hour)" if "ingest_hour" in TABLE_COLS[tbl] else ""
        spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.{tbl} ({cols}) {cluster}")
        # Columns added to PROFILE_DDL after an ops schema was created (CREATE IF NOT EXISTS never adds
        # them, and the idempotent appends select every declared column). Profile tables have no
        # VARIANT columns, so reading the client-side schema is safe here.
        have = {c.lower() for c in spark.table(f"{ops}.{tbl}").columns}
        add = [c.strip() for c in cols.split(",") if c.strip() and c.split()[0].lower() not in have]
        if add:
            spark.sql(f"ALTER TABLE {ops}.{tbl} ADD COLUMNS ({', '.join(add)})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.{EPOCH_TABLE} "
              f"(flow STRING, epoch STRING, first_batch_done BOOLEAN, created_at TIMESTAMP)")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ops}.{ENGINE_TABLE} (engine STRING, set_at TIMESTAMP)")
    vol = re.match(r"^/Volumes/([^/]+)/([^/]+)/([^/]+)(?:/|$)", checkpoint_root or "")
    if vol:
        # Best effort: without CREATE privileges an existing Volume still works, and a missing one
        # fails clearly on the first checkpoint write.
        try:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {q(vol[1])}.{q(vol[2])}")
            spark.sql(f"CREATE VOLUME IF NOT EXISTS {q(vol[1])}.{q(vol[2])}.{q(vol[3])}")
        except Exception as e:
            print(f"ℹ️  could not create checkpoint volume {vol[1]}.{vol[2]}.{vol[3]}: {str(e).splitlines()[0][:200]}")


def append(df, ops: str, tbl: str, app_id: str, batch_id: int):
    """Idempotent append (txnAppId/txnVersion): a retried micro-batch is not written twice."""
    (df.select(*TABLE_COLS[tbl]).write.mode("append")
       .option("txnAppId", f"{app_id}:{tbl}").option("txnVersion", batch_id)
       .saveAsTable(f"{ops}.{tbl}"))


def claim_engine(spark, ops: str, engine: str, allow_switch: bool = False):
    """Record which engine profiles this ops schema, and refuse a silent switch. A new engine starts
    with fresh checkpoints and re-reads initial_lookback_days into the same tables, so those hours
    would be counted twice (false spike / ratio alerts). Clear the profile tables or use a new ops
    schema, then rerun with allow_engine_switch=true."""
    row = spark.sql(f"SELECT engine FROM {ops}.{ENGINE_TABLE} ORDER BY set_at DESC LIMIT 1").first()
    if row and row["engine"] != engine and not allow_switch:
        raise RuntimeError(
            f"{ops} is profiled by the {row['engine']!r} engine; refusing to start {engine!r}. Switching "
            f"re-reads initial_lookback_days and double-counts those hours. Clear the sailfish_* profile "
            f"tables (or use a new ops schema), then rerun with allow_engine_switch=true.")
    if not row or row["engine"] != engine:
        spark.sql(f"INSERT INTO {ops}.{ENGINE_TABLE} VALUES ('{sql_str(engine)}', current_timestamp())")


def starting_options(spark, fqn: str, lookback_days: int) -> dict:
    """Where a NEW stream on `fqn` starts: lookback_days ago, or the latest version when the table
    has had no commit since then (a startingTimestamp after the last commit is an error). Both
    engines use this, so a first read skips old files instead of scanning and filtering history."""
    cut = spark.sql(f"SELECT current_timestamp() - INTERVAL {int(lookback_days)} DAYS AS c, "
                    f"date_format(current_timestamp() - INTERVAL {int(lookback_days)} DAYS, "
                    f"'yyyy-MM-dd HH:mm:ss') AS s").first()
    try:
        last = spark.sql(f"DESCRIBE HISTORY {fqn} LIMIT 1").first()
    except Exception as e:
        print(f"ℹ️  DESCRIBE HISTORY {fqn} failed ({str(e).splitlines()[0][:120]}); starting at the lookback")
        return {"startingTimestamp": cut["s"]}
    if last is None or last["timestamp"] < cut["c"]:
        return {"startingVersion": "latest"}
    return {"startingTimestamp": cut["s"]}


_EPOCHS = {}   # flow -> epoch, cached for the life of the sink process (saves a query per batch)


def sdp_app_id(spark, ops: str, flow: str, batch_id: int) -> str:
    """txnAppId base for an SDP flow. A full refresh restarts batch_id at 0 under the same flow name,
    so batch 0 mints a new epoch, unless the newest epoch's batch 0 never finished, which makes this
    a retry of that batch: reuse it so the appends that already landed are deduplicated.

    first_batch_done means "this epoch is past batch 0". An epoch minted on a later batch (no epoch row:
    a new ops schema, or a cleared epoch table) is created with it set, and any later batch sets it
    (a batch > 0 only starts once batch 0 is committed). Otherwise a later full refresh would reuse
    that epoch and Delta would skip every refreshed batch up to the old batch id as a duplicate.
    Known limit: a replay of batch 0 after sdp_batch_done ran is written again (rare: needs a failure
    between the sink returning and the batch commit)."""
    if batch_id > 0 and flow in _EPOCHS:
        return f"{flow}:{_EPOCHS[flow]}"
    fq = sql_str(flow)
    row = spark.sql(f"SELECT epoch, first_batch_done FROM {ops}.{EPOCH_TABLE} WHERE flow = '{fq}' "
                    f"ORDER BY created_at DESC LIMIT 1").first()
    if row and (batch_id > 0 or not row["first_batch_done"]):
        epoch = row["epoch"]
        if batch_id > 0 and not row["first_batch_done"]:
            spark.sql(f"UPDATE {ops}.{EPOCH_TABLE} SET first_batch_done = true "
                      f"WHERE flow = '{fq}' AND epoch = '{epoch}'")
    else:
        epoch = uuid.uuid4().hex
        spark.sql(f"INSERT INTO {ops}.{EPOCH_TABLE} VALUES "
                  f"('{fq}', '{epoch}', {'true' if batch_id > 0 else 'false'}, current_timestamp())")
    _EPOCHS[flow] = epoch
    return f"{flow}:{epoch}"


def sdp_batch_done(spark, ops: str, flow: str, batch_id: int):
    """Mark the flow's current epoch as past batch 0 (after all of batch 0's appends succeeded)."""
    if batch_id == 0 and flow in _EPOCHS:
        spark.sql(f"UPDATE {ops}.{EPOCH_TABLE} SET first_batch_done = true "
                  f"WHERE flow = '{sql_str(flow)}' AND epoch = '{_EPOCHS[flow]}'")


def flow_key(t) -> str:
    """Stable, identifier-safe key for one monitored table (SDP sink / flow names)."""
    base = re.sub(r"[^A-Za-z0-9_]", "_", t["tbl"])[:120]
    return f"drift_{t['layer']}_{base}_{zlib.crc32(t['name'].encode()) % 1000000:06d}"


# ── Alert views ────────────────────────────────────────────────────────────────
# The 13 check views are the keys build_views() creates; the 4 SQL alerts read these group views
# (each sums its checks' findings and joins their detail). Every check belongs to exactly one group.
VIEW_GROUPS = {
    "alert_group_pollution": ["alert_quarantine_rows", "alert_bronze_new_content_kind",
                              "alert_bronze_new_file_shape", "alert_bronze_new_keys",
                              "alert_bronze_unloaded_files"],
    "alert_group_parse_quality": ["alert_bronze_missing_keys", "alert_bronze_parse_quality",
                                  "alert_null_rate_jump", "alert_gold_quality"],
    "alert_group_flow": ["alert_feed_volume", "alert_layer_ratio_shift"],
    "alert_group_info": ["alert_gold_new_class_uid", "alert_gold_new_log_version"],
}


def build_views(ops: str, unloaded_exclude_re: str = "", T: dict = None) -> dict:
    """CREATE OR REPLACE VIEW statements (name -> SQL) for the 13 check views, then the 4 group views
    built on them (VIEW_GROUPS). Every view returns one row: findings (alert when > 0) and detail."""
    T = dict(THRESHOLDS, **(T or {}))
    NOW = "current_timestamp()"
    R = f"ingest_hour >= {NOW} - INTERVAL {T['recent_hours']} HOURS"
    BASE_NEW = (f"ingest_hour < {NOW} - INTERVAL {T['recent_hours']} HOURS "
                f"AND ingest_hour >= {NOW} - INTERVAL {T['baseline_days']} DAYS")
    RATE_WINDOW = f"ingest_hour >= {NOW} - INTERVAL {T['rate_baseline_days']} DAYS"

    def one_row(detail_fmt: str, detail_args: str, where: str = "TRUE") -> str:
        return f"""
    SELECT count(*) AS findings,
           coalesce(array_join(slice(collect_list(format_string('{detail_fmt}', {detail_args})), 1, 25), '\\n'), '') AS detail
    FROM hits WHERE {where}"""


    def new_values_view(view, src, group_cols, value_cols, detail_fmt, detail_args, sample_expr="CAST(NULL AS STRING)"):
        """Values of `value_cols` seen in the recent window but never in the baseline, for groups
        that DO have a baseline (so a brand-new pipeline does not fire on its first day)."""
        g = ", ".join(group_cols)
        allc = ", ".join(group_cols + value_cols)
        norm = ", ".join(f"coalesce(CAST({c} AS STRING), '(null)') AS {c}" for c in group_cols + value_cols)
        return f"""
    CREATE OR REPLACE VIEW {ops}.{view} AS
    WITH src AS (SELECT {norm}, ingest_hour, row_count, {sample_expr} AS sample FROM {ops}.{src}),
    recent AS (SELECT {allc}, sum(row_count) AS rows_, max(sample) AS sample FROM src WHERE {R} GROUP BY ALL),
    baseline AS (SELECT DISTINCT {allc} FROM src WHERE {BASE_NEW}),
    known AS (SELECT DISTINCT {g} FROM baseline),
    hits AS (
      SELECT x.* FROM (SELECT r.* FROM recent r LEFT ANTI JOIN baseline b USING ({allc})) x
      LEFT SEMI JOIN known k USING ({g}))
    {one_row(detail_fmt, detail_args)}"""


    VIEWS = {}

    # ── Bronze: arrival / format drift ─────────────────────────────────────────────
    VIEWS["alert_bronze_new_file_shape"] = new_values_view(
        "alert_bronze_new_file_shape", "sailfish_bronze_profile",
        ["table_name", "sourcetype"], ["dir_shape", "name_shape", "file_ext"],
        "%s [%s]: new file shape %s/%s (ext %s) rows=%d e.g. %s",
        "table_name, sourcetype, dir_shape, name_shape, file_ext, rows_, sample",
        sample_expr="sample_file")

    VIEWS["alert_bronze_new_content_kind"] = new_values_view(
        "alert_bronze_new_content_kind", "sailfish_bronze_profile",
        ["table_name", "sourcetype"], ["content_kind"],
        "%s [%s]: new content kind %s rows=%d e.g. %s",
        "table_name, sourcetype, content_kind, rows_, sample",
        sample_expr="sample_file")

    # Key profiles count SAMPLED rows (key_sample_fraction); scale back to estimated real rows so the
    # row thresholds below mean the same thing at any sample fraction.
    UNSAMPLED = "row_count / coalesce(nullif(sample_fraction, 0), 1)"
    VIEWS["alert_bronze_new_keys"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_bronze_new_keys AS
    WITH recent AS (
      SELECT table_name, sourcetype, key, CAST(round(sum({UNSAMPLED})) AS BIGINT) AS rows_
      FROM {ops}.sailfish_bronze_keys WHERE {R} AND key <> '__rows__' GROUP BY ALL),
    baseline AS (
      SELECT DISTINCT table_name, sourcetype, key FROM {ops}.sailfish_bronze_keys WHERE {BASE_NEW}),
    known AS (SELECT DISTINCT table_name, sourcetype FROM baseline),
    new_keys AS (
      SELECT x.* FROM (SELECT r.* FROM recent r LEFT ANTI JOIN baseline b USING (table_name, sourcetype, key)) x
      LEFT SEMI JOIN known k USING (table_name, sourcetype)
      WHERE x.rows_ >= {T['min_new_key_rows']}),
    hits AS (
      SELECT table_name, sourcetype, count(*) AS n, sum(rows_) AS rows_,
             array_join(slice(sort_array(collect_list(key)), 1, 10), ', ') AS examples
      FROM new_keys GROUP BY ALL)
    {one_row('%s [%s]: %d new top-level keys (~%d rows) e.g. %s', 'table_name, sourcetype, n, rows_, examples')}"""

    VIEWS["alert_bronze_missing_keys"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_bronze_missing_keys AS
    WITH k AS (
      SELECT table_name, sourcetype, key,
             sum(IF({R}, {UNSAMPLED}, 0)) AS recent_rows,
             sum(IF(NOT ({R}), {UNSAMPLED}, 0)) AS base_rows
      FROM {ops}.sailfish_bronze_keys WHERE {RATE_WINDOW} GROUP BY ALL),
    t AS (SELECT table_name, sourcetype, recent_rows AS recent_total, base_rows AS base_total FROM k WHERE key = '__rows__'),
    gone AS (
      SELECT k.table_name, k.sourcetype, k.key,
             100 * try_divide(k.base_rows, t.base_total) AS base_pct,
             100 * try_divide(k.recent_rows, t.recent_total) AS recent_pct
      FROM k JOIN t USING (table_name, sourcetype)
      WHERE k.key <> '__rows__' AND t.recent_total >= {T['min_rows']}),
    hits AS (
      SELECT table_name, sourcetype, count(*) AS n,
             array_join(slice(collect_list(format_string('%s %.0f%%→%.0f%%', key, base_pct, recent_pct)), 1, 10), ', ') AS examples
      FROM gone WHERE base_pct >= {T['key_present_pct']} AND recent_pct < {T['key_gone_pct']}
      GROUP BY ALL)
    {one_row('%s [%s]: %d keys disappeared: %s', 'table_name, sourcetype, n, examples')}"""


    def rate_pair(col: str, alias: str) -> str:
        return (f"100 * try_divide(sum(IF({R}, {col}, 0)), sum(IF({R}, row_count, 0))) AS r_{alias}, "
                f"100 * try_divide(sum(IF(NOT ({R}), {col}, 0)), sum(IF(NOT ({R}), row_count, 0))) AS b_{alias}")


    def jump(alias: str, label: str, pts) -> str:
        return (f"IF(r_{alias} - b_{alias} >= {pts}, "
                f"format_string('{label} %.1f%%→%.1f%%', b_{alias}, r_{alias}), NULL)")


    VIEWS["alert_bronze_parse_quality"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_bronze_parse_quality AS
    WITH m AS (
      SELECT table_name, sourcetype, sum(IF({R}, row_count, 0)) AS r_rows,
             {rate_pair('null_raw_rows', 'null')},
             {rate_pair('null_time_rows', 'ntime')},
             {rate_pair('time_fallback_rows', 'fb')},
             {rate_pair('future_time_rows', 'fut')}
      FROM {ops}.sailfish_bronze_profile WHERE {RATE_WINDOW} GROUP BY ALL),
    hits AS (
      SELECT table_name, sourcetype, concat_ws('; ',
               {jump('null', 'null payload', T['rate_jump_pts'])},
               {jump('ntime', 'null time', T['rate_jump_pts'])},
               {jump('fb', 'time fell back to ingest/file time', T['rate_jump_pts'])},
               {jump('fut', 'time > 1h in future', T['rate_jump_pts'])}) AS issues
      FROM m WHERE r_rows >= {T['min_rows']})
    {one_row('%s [%s]: %s', 'table_name, sourcetype, issues', where="issues <> ''")}"""

    _unloaded_excl = (f"file_path NOT RLIKE '{sql_str(unloaded_exclude_re)}'" if unloaded_exclude_re else "TRUE")
    # Rows with a NULL commit_time are drift_maintenance.py's "check could not run" markers (file_path
    # holds the error): reported rather than dropped, so a missing privilege can't switch this check off.
    VIEWS["alert_bronze_unloaded_files"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_bronze_unloaded_files AS
    WITH hits AS (
      SELECT table_name,
             format_string('%s: %d files were ingested by Auto Loader but produced no bronze rows, e.g. %s',
                           table_name, count(*), array_join(slice(collect_list(file_path), 1, 5), ', ')) AS msg
      FROM {ops}.sailfish_bronze_unloaded_files WHERE commit_time IS NOT NULL AND {_unloaded_excl}
      GROUP BY table_name HAVING count(*) >= {T['min_unloaded_files']}
      UNION ALL
      SELECT table_name, format_string('%s: zero-row-files check could not run (%s)', table_name, max(file_path)) AS msg
      FROM {ops}.sailfish_bronze_unloaded_files WHERE commit_time IS NULL
      GROUP BY table_name)
    {one_row('%s', 'msg')}"""

    # ── Cross-layer ────────────────────────────────────────────────────────────────
    # Volume: the last volume_window_hours vs the SAME clock window on previous days, so overnight
    # lulls, business-hours-only tables and weekends are compared with themselves, not a flat average.
    # With a week of history: silent / drop compare with that window on the same weekday last week
    # (drop also needs yesterday's window to agree unless it was empty, so one odd day last week can't
    # fire it). With less: silent / drop need that window to have had rows on every previous day and use
    # the quietest one. spike compares with the busiest day. A table needs one full day plus a window of
    # history. Tables that no longer exist (sailfish_retired_tables) are skipped.
    _W, _D = T["volume_window_hours"], T["rate_baseline_days"]
    _WS, _WEEK = _W * 3600, 7
    VIEWS["alert_feed_volume"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_feed_volume AS
    WITH s AS (
      SELECT layer, table_name, log_name, ingest_hour, row_count,
             unix_timestamp({NOW}) - unix_timestamp(ingest_hour) AS age_s
      FROM {ops}.sailfish_layer_counts LEFT ANTI JOIN {ops}.sailfish_retired_tables USING (table_name)
      -- one extra hour: hour buckets start before the current minute, and the window
      -- rate_baseline_days ago (same weekday last week) must be fully covered
      WHERE ingest_hour >= {NOW} - INTERVAL {_D} DAYS - INTERVAL {_W + 1} HOURS
        AND layer <> 'quarantine'),   -- quarantine is alerted on by alert_quarantine_rows
    h0 AS (   -- when the profile history of each table starts (for a sparse table the oldest row in s can be recent)
      SELECT layer, table_name, log_name, min(ingest_hour) AS first_hour
      FROM {ops}.sailfish_layer_counts WHERE layer <> 'quarantine' GROUP BY ALL),
    f AS (
      SELECT layer, table_name, log_name, max(ingest_hour) AS last_hour,
             sum(IF(age_s < {_WS}, row_count, 0)) AS recent,
             -- previous days whose clock window is fully covered by history
             least({_D}, floor((unix_timestamp({NOW}) - unix_timestamp(min(first_hour)) - {_WS}) / 86400)) AS days,
             floor(min(age_s) / 86400) AS quiet_days                      -- whole days since the last row
      FROM s JOIN h0 USING (layer, table_name, log_name) GROUP BY ALL),
    d AS (   -- rows in the same clock window k days ago
      SELECT layer, table_name, log_name, CAST(floor(age_s / 86400) AS INT) AS k, sum(row_count) AS rows_
      FROM s WHERE age_s >= 86400 AND age_s % 86400 < {_WS}
      GROUP BY ALL),
    x AS (
      SELECT layer, table_name, log_name, count(*) AS slot_days, min(rows_) AS lo, max(rows_) AS hi,
             count_if(d.k > f.quiet_days) AS pre_days, min(IF(d.k > f.quiet_days, rows_, NULL)) AS pre_lo,
             max(IF(d.k = 1, rows_, NULL)) AS w1, max(IF(d.k = {_WEEK}, rows_, NULL)) AS w7
      FROM d JOIN f USING (layer, table_name, log_name)
      WHERE d.k <= f.days
      GROUP BY ALL),
    b AS (
      SELECT layer, table_name, log_name, last_hour, recent, days, quiet_days,
             coalesce(slot_days, 0) AS slot_days, lo, hi, coalesce(pre_days, 0) AS pre_days, pre_lo,
             coalesce(w1, 0) AS w1, coalesce(w7, 0) AS w7
      FROM f LEFT JOIN x USING (layer, table_name, log_name)
      WHERE days >= 1),
    hits AS (
      SELECT *, CASE
          WHEN last_hour < {NOW} - INTERVAL {T['silence_hours']} HOURS AND (
                 (days >= {_WEEK} AND w7 >= {T['min_window_rows']})
              OR (days < {_WEEK} AND days > quiet_days AND pre_days >= days - quiet_days
                  AND pre_lo >= {T['min_window_rows']})) THEN 'silent'
          WHEN hi >= {T['min_window_rows']} AND recent > {T['spike_factor']} * hi THEN 'spike'
          WHEN (days >= {_WEEK} AND w7 >= {T['min_window_rows']} AND recent < {T['drop_factor']} * w7
                AND (w1 < {T['min_window_rows']} OR recent < {T['drop_factor']} * w1))
            OR (days < {_WEEK} AND slot_days >= days AND lo >= {T['min_window_rows']}
                AND recent < {T['drop_factor']} * lo) THEN 'drop' END AS issue
      FROM b)
    {one_row(f'%s %s [%s]: %s (last row hour %s, last {_W}h=%d; same {_W}h yesterday=%d, a week ago=%d, busiest day=%d)',
             'layer, table_name, log_name, issue, CAST(last_hour AS STRING), recent, w1, w7, coalesce(hi, 0)',
             where="issue IS NOT NULL")}"""

    # Feed key across layers: source/sourcetype (gold reads both from raw_data), not log_name, because a
    # sourcetype isn't unique across presets (azure + gcp 'firewall') and a gold metadata.log_name can
    # differ from its bronze sourcetype. Rows profiled before these columns existed key on log_name.
    FEED = "concat(coalesce(source, ''), '/', coalesce(sourcetype, log_name))"
    VIEWS["alert_layer_ratio_shift"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_layer_ratio_shift AS
    WITH c AS (
      SELECT layer, {FEED} AS feed,
             sum(IF({R}, row_count, 0)) AS r, sum(IF(NOT ({R}), row_count, 0)) AS b
      FROM {ops}.sailfish_layer_counts
      WHERE {RATE_WINDOW} AND ingest_hour < {NOW} - INTERVAL 2 HOURS
      GROUP BY ALL),
    p AS (
      SELECT feed,
             sum(IF(layer = 'bronze', r, 0)) AS br, sum(IF(layer = 'bronze', b, 0)) AS bb,
             sum(IF(layer = 'silver', r, 0)) AS sr, sum(IF(layer = 'silver', b, 0)) AS sb,
             sum(IF(layer = 'gold',   r, 0)) AS gr, sum(IF(layer = 'gold',   b, 0)) AS gb
      FROM c GROUP BY 1),
    m AS (
      SELECT feed, br,
             try_divide(sr, br) AS r_silver, try_divide(sb, bb) AS b_silver,
             try_divide(gr, br) AS r_gold,   try_divide(gb, bb) AS b_gold
      FROM p WHERE br >= {T['min_rows']} AND bb >= {T['min_rows']}),
    hits AS (
      SELECT * FROM m
      WHERE (b_silver > 0 AND abs(try_divide(r_silver, b_silver) - 1) >= {T['ratio_shift']})
         OR (b_gold   > 0 AND abs(try_divide(r_gold,   b_gold)   - 1) >= {T['ratio_shift']}))
    {one_row('%s: silver/bronze %.2f→%.2f, gold/bronze %.2f→%.2f (recent bronze rows %d)',
             'feed, b_silver, r_silver, b_gold, r_gold, br')}"""

    VIEWS["alert_null_rate_jump"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_null_rate_jump AS
    WITH a AS (
      SELECT layer, table_name, log_name, column_name,
             sum(IF({R}, row_count, 0)) AS r_rows, sum(IF({R}, null_rows, 0)) AS r_null,
             sum(IF(NOT ({R}), row_count, 0)) AS b_rows, sum(IF(NOT ({R}), null_rows, 0)) AS b_null
      FROM {ops}.sailfish_null_profile WHERE {RATE_WINDOW} GROUP BY ALL),
    j AS (
      SELECT *, 100 * try_divide(b_null, b_rows) AS b_pct, 100 * try_divide(r_null, r_rows) AS r_pct
      FROM a WHERE r_rows >= {T['min_rows']} AND b_rows >= {T['min_rows']}),
    hits AS (
      SELECT layer, table_name, log_name, count(*) AS n,
             array_join(slice(collect_list(format_string('%s %.0f%%→%.0f%%', column_name, b_pct, r_pct)), 1, 8), ', ') AS cols
      FROM j WHERE r_pct - b_pct >= {T['null_jump_pts']} GROUP BY ALL)
    {one_row('%s %s [%s]: %d columns became more null: %s', 'layer, table_name, log_name, n, cols')}"""

    # ── Gold: OCSF semantic quality ────────────────────────────────────────────────
    VIEWS["alert_gold_quality"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_gold_quality AS
    WITH m AS (
      SELECT table_name, log_name, sum(IF({R}, row_count, 0)) AS r_rows,
             {rate_pair('activity_unknown_rows', 'act')},
             {rate_pair('status_unknown_rows', 'sta')},
             {rate_pair('severity_unknown_rows', 'sev')},
             {rate_pair('empty_observables_rows', 'obs')},
             {rate_pair('future_time_rows', 'fut')},
             sum(IF({R}, type_uid_mismatch_rows, 0)) AS r_type,
             sum(IF({R}, null_time_rows, 0)) AS r_ntime,
             sum(IF({R}, null_dsl_id_rows, 0)) AS r_ndsl
      FROM {ops}.sailfish_gold_quality WHERE {RATE_WINDOW} GROUP BY ALL),
    hits AS (
      SELECT table_name, log_name, concat_ws('; ',
               {jump('act', 'activity_id unknown/other', T['rate_jump_pts'])},
               {jump('sta', 'status_id unknown', T['rate_jump_pts'])},
               {jump('sev', 'severity_id unknown', T['rate_jump_pts'])},
               {jump('obs', 'observables empty', T['rate_jump_pts'])},
               {jump('fut', 'time > 1h in future', T['rate_jump_pts'])},
               IF(r_type  > 0, format_string('type_uid != class_uid*100+activity_id rows=%d', r_type), NULL),
               IF(r_ntime > 0, format_string('null time rows=%d', r_ntime), NULL),
               IF(r_ndsl  > 0, format_string('null dsl_id rows=%d', r_ndsl), NULL)) AS issues
      FROM m WHERE r_rows > 0)
    {one_row('%s [%s]: %s', 'table_name, log_name, issues', where="issues <> ''")}"""

    VIEWS["alert_gold_new_class_uid"] = new_values_view(
        "alert_gold_new_class_uid", "sailfish_gold_quality",
        ["table_name", "log_name"], ["class_uid"],
        "%s [%s]: new class_uid %s rows=%d (wrong gold target?)",
        "table_name, log_name, class_uid, rows_")

    VIEWS["alert_gold_new_log_version"] = new_values_view(
        "alert_gold_new_log_version", "sailfish_gold_quality",
        ["table_name", "log_name"], ["log_version"],
        "%s [%s]: new metadata.log_version %s rows=%d (expected after a preset deploy)",
        "table_name, log_name, log_version, rows_")

    # ── Quarantine: rows that failed a preset's record contract (the shared quarantine table) ──────
    # Share of bronze: bronze rows of the same feed (source + sourcetype; a sourcetype alone isn't unique
    # across presets) on the same clock as the quarantine profile (processing time, from
    # sailfish_bronze_profile), so a backfill of old files can't show ~0% or >100%.
    VIEWS["alert_quarantine_rows"] = f"""
    CREATE OR REPLACE VIEW {ops}.alert_quarantine_rows AS
    WITH q AS (
      SELECT table_name, source, sourcetype, content_kind, sum(row_count) AS rows_, max(sample_file) AS sample
      FROM {ops}.sailfish_quarantine_profile WHERE {R} GROUP BY ALL),
    b AS (
      SELECT source, sourcetype, sum(row_count) AS bronze_rows
      FROM {ops}.sailfish_bronze_profile WHERE {R} GROUP BY ALL),
    hits AS (
      SELECT q.table_name, q.sourcetype, sum(q.rows_) AS rows_,
             coalesce(100 * try_divide(sum(q.rows_), max(b.bronze_rows)), 0.0) AS pct,
             array_join(collect_list(concat(q.content_kind, '=', CAST(q.rows_ AS STRING))), ', ') AS kinds,
             max(q.sample) AS sample
      FROM q LEFT JOIN b ON b.sourcetype = q.sourcetype AND b.source <=> q.source
      GROUP BY q.table_name, q.sourcetype
      HAVING sum(q.rows_) >= {T['min_quarantine_rows']})
    {one_row(f"%s [%s]: %d rows quarantined in {T['recent_hours']}h (~%.1f%% of bronze; content %s) e.g. %s",
             'table_name, sourcetype, rows_, pct, kinds, sample')}"""

    # ── Group views (what the 4 SQL alerts read) ─────────────────────────────────────────────────
    for group, members in VIEW_GROUPS.items():
        union = "\n      UNION ALL ".join(
            f"SELECT '{m.replace('alert_', '', 1)}' AS chk, findings, detail FROM {ops}.{m}" for m in members)
        VIEWS[group] = f"""
    CREATE OR REPLACE VIEW {ops}.{group} AS
    SELECT CAST(coalesce(sum(findings), 0) AS BIGINT) AS findings,
           coalesce(concat_ws('\n', collect_list(IF(findings > 0, concat('[', chk, '] ', detail), NULL))), '') AS detail
    FROM (
      {union})"""

    return VIEWS


# ── Discovery ──────────────────────────────────────────────────────────────────
def discover(spark, ops: str, catalogs=(), layers=("bronze", "silver", "gold"),
             bronze_re=r"_bronze$", silver_re=r"_silver$", exclude_re=None,
             quarantine_re=r"(^|_)quarantine$") -> list:
    """Sailfish tables by column signature (no hand-maintained list). Returns dicts with layer,
    cat, sch, tbl, fqn, name, cols (lower-case names) and columns [(name, full_data_type)]."""
    OPS_CATALOG, OPS_SCHEMA = split_ops(ops)
    CATALOGS, LAYERS = list(catalogs), set(layers)
    BRONZE_RE = re.compile(bronze_re or r"_bronze$", re.I)
    SILVER_RE = re.compile(silver_re or r"_silver$", re.I)
    # Matches the shared quarantine table (default sailfish.data_ops.quarantine, written by every preset's
    # `quarantine: true` transform) and any legacy / sandbox <name>_quarantine table.
    QUARANTINE_RE = re.compile(quarantine_re or r"(^|_)quarantine$", re.I)
    # Quarantine is monitored whenever silver is (or "quarantine" is listed).
    if "silver" in LAYERS:
        LAYERS.add("quarantine")
    EXCLUDE_RE = re.compile(exclude_re, re.I) if exclude_re else None
    _cat_filter = ""
    if CATALOGS:
        # information_schema stores identifiers lower-case; a 'Sailfish' setting must still match.
        _cat_filter = "AND c.table_catalog IN (" + ", ".join(f"'{sql_str(x.lower())}'" for x in CATALOGS) + ")"
    _rows = spark.sql(f"""
      SELECT c.table_catalog, c.table_schema, c.table_name, collect_set(lower(c.column_name)) AS cols,
             collect_list(named_struct('pos', c.ordinal_position, 'name', c.column_name,
                                       'type', coalesce(c.full_data_type, c.data_type))) AS typed
      FROM system.information_schema.columns c
      JOIN system.information_schema.tables t
        ON  t.table_catalog = c.table_catalog AND t.table_schema = c.table_schema AND t.table_name = c.table_name
      WHERE c.table_schema <> 'information_schema'
        AND t.table_type IN ('MANAGED', 'EXTERNAL', 'STREAMING_TABLE')
        AND NOT (c.table_catalog = '{sql_str(OPS_CATALOG)}' AND c.table_schema = '{sql_str(OPS_SCHEMA)}')
        {_cat_filter}
      GROUP BY ALL
    """).collect()

    BRONZE_SILVER_REQ = {"dsl_id", "time", "sourcetype", "processed_time"}
    GOLD_REQ = {"dsl_id", "time", "metadata", "class_uid", "activity_id", "status_id",
                "severity_id", "type_uid", "observables"}

    targets = []   # dicts: layer, cat, sch, tbl, fqn, name, cols, columns
    for r in _rows:
        cols = set(r["cols"])
        name = f"{r['table_catalog']}.{r['table_schema']}.{r['table_name']}"
        if EXCLUDE_RE and EXCLUDE_RE.search(name):
            continue
        layer = None
        if GOLD_REQ <= cols:
            layer = "gold"
        elif BRONZE_SILVER_REQ <= cols:
            if BRONZE_RE.search(r["table_name"]):
                layer = "bronze"
            elif SILVER_RE.search(r["table_name"]):
                layer = "silver"
            elif QUARANTINE_RE.search(r["table_name"]):
                layer = "quarantine"
        if layer and layer in LAYERS:
            targets.append(dict(layer=layer, cat=r["table_catalog"], sch=r["table_schema"], tbl=r["table_name"],
                                fqn=fqn_sql(r["table_catalog"], r["table_schema"], r["table_name"]),
                                name=name, cols=cols,
                                columns=[(c["name"], c["type"]) for c in sorted(r["typed"], key=lambda c: c["pos"])]))
    return targets


def check_discovered(targets, catalogs=(), min_tables: int = 1):
    """Fail loudly when discovery finds too little. system.information_schema lists only what the run
    identity can access, so a missing grant or a misspelled catalog would otherwise profile nothing
    while every check reports zero findings and the job stays green."""
    found = {t["cat"].lower() for t in targets}
    missing = sorted({c.lower() for c in catalogs} - found)
    if missing:
        print(f"⚠️  no Sailfish tables found in catalog(s) {', '.join(missing)}: check the name and the run "
              f"identity's USE CATALOG / USE SCHEMA / SELECT grants")
    if len(targets) < min_tables:
        raise RuntimeError(
            f"drift monitor discovered {len(targets)} Sailfish table(s), fewer than min_tables={min_tables}. "
            f"Check the run identity's grants (system.information_schema lists only tables it can access) "
            f"and the catalogs setting ({', '.join(catalogs) or 'all visible'}); set min_tables=0 to allow "
            f"an empty run.")


# ── Profiling expressions ──────────────────────────────────────────────────────
# File-name / directory normalization: UUIDs → <uuid>, hex runs containing a letter → <hex>, digits → #.
# Firehose (`stream-1-YYYY-MM-DD-HH-MM-SS-<uuid>`) and native S3 delivery (`<acct>_vpcflowlogs_<region>_…`)
# collapse to different, stable shapes, so a new producer shows up as a new shape.
def _chain(x: str, *rules: str) -> str:
    """Nest regexp_replace calls; each rule is "'<regex>', '<replacement>'" (SQL string literals)."""
    for rule in rules:
        x = f"regexp_replace({x}, {rule})"
    return x


_UUID = "'(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', '<uuid>'"
_HEX = "'(?i)(?=[0-9a-f]*[a-f])[0-9a-f]{6,}', '<hex>'"
_DIGITS = "'[0-9]+', '#'"
# File names only: the LAST "_"-separated token before the extension becomes <id> when it looks random
# (has a digit, mixes case, or is 8+ characters; 6+ characters in any case). Per-file random ids
# (CloudTrail's 16-character UniqueString, ALB's 8-character random string, a trailing hash) would
# otherwise make every file a new shape. A lone <uuid>, short tokens (e.g. GCS _S0) and names without
# "_" keep their shape. Runs on the raw token, before the hex and digit rules hide its digits.
_T = "[A-Za-z0-9<>]"
_ID = (rf"'_(?={_T}*[0-9]|{_T}*[a-z]{_T}*[A-Z]|{_T}*[A-Z]{_T}*[a-z]|{_T}{{8}}){_T}{{6,}}"
       r"((\\.[A-Za-z][A-Za-z0-9]{0,7}){0,2})$', '_<id>$1'")
DIR_SHAPE = _chain(r"regexp_extract(coalesce(file_path, ''), '^(.*)/[^/]*$', 1)", _UUID, _HEX, _DIGITS)
NAME_SHAPE = _chain("coalesce(file_name, '')", _UUID, _ID, _HEX, _DIGITS)
FILE_EXT = r"""coalesce(nullif(regexp_extract(coalesce(file_name, ''), '((\\.[A-Za-z][A-Za-z0-9]{0,7}){1,2})$', 1), ''), '(none)')"""

# Content kind: what the raw payload looks like, independent of the preset.
# Expects `__c0` = ltrim(try_variant_get(data, '$._c0', 'STRING')), projected once beforehand; the
# simple CASE evaluates to_json(data) once and only for non-positional rows.
KIND_VARIANT = r"""CASE
  WHEN data IS NULL THEN 'null'
  WHEN __c0 IS NOT NULL THEN CASE
    WHEN __c0 RLIKE '^[\\[{]' THEN 'json_in_csv'
    WHEN __c0 RLIKE '^<' THEN 'markup_in_csv'
    ELSE 'csv_positional' END
  ELSE CASE substr(to_json(data), 1, 1)
    WHEN '{' THEN 'variant_object'
    WHEN '[' THEN 'variant_array'
    ELSE 'variant_scalar' END END"""
KIND_TEXT = r"""CASE
  WHEN value IS NULL THEN 'null'
  WHEN ltrim(value) RLIKE '^[\\[{]' THEN 'text_json'
  WHEN value RLIKE '(^|\\s)(CEF|LEEF):[0-9]' THEN 'text_cef_leef'
  WHEN ltrim(value) RLIKE '^<[0-9]{1,3}>' THEN 'text_syslog'
  WHEN ltrim(value) RLIKE '^<' THEN 'text_markup'
  ELSE 'text' END"""

# Row counts (sailfish_layer_counts → volume + layer-ratio checks) are bucketed by the source FILE's
# modification time in every layer, so a gold row lands in the same hour as the bronze row it came
# from, even when gold runs late or is reprocessed. Falls back to processing time for rows with no
# file (Kafka / Event Hub, presets whose raw_data omits _metadata).
# Gold raw_data is CAST(to_json(named_struct(..., '_metadata', _metadata)) AS VARIANT): a VARIANT
# holding a JSON *string*, so a variant path lookup returns NULL. Read the JSON text instead
# (CAST(... AS STRING) also yields JSON text if a preset stores a real VARIANT object).
GOLD_FILE_TIME = ("try_cast(get_json_object(CAST(raw_data AS STRING), "
                  "'$._metadata.file_modification_time') AS TIMESTAMP)")
# The feed a gold row came from, as bronze/silver name it (every preset's raw_data carries both).
GOLD_SOURCE = "get_json_object(CAST(raw_data AS STRING), '$.source')"
GOLD_SOURCETYPE = "get_json_object(CAST(raw_data AS STRING), '$.sourcetype')"

SILVER_CARRY = {"data", "value", "_metadata", "time", "date", "processed_time", "dsl_id",
                "source", "sourcetype", "_rescued_data"}
GOLD_SKIP = {"raw_data", "unmapped", "enrichments", "observables", "dsl_id", "time"}


# Column types come from information_schema `full_data_type` strings, NOT from
# spark.table(...).schema: on some serverless client versions, fetching a schema that contains
# VARIANT fails client-side with "[UNSUPPORTED_OPERATION] data type  is not supported", and every
# Sailfish bronze/gold table has VARIANT columns.


def _top_level_positions(s: str, sep: str):
    """Indexes of `sep` outside <...>, (...), backticks and single quotes."""
    out, depth, tick, quote = [], 0, False, False
    for i, ch in enumerate(s):
        if ch == "`" and not quote:
            tick = not tick
        elif ch == "'" and not tick:
            quote = not quote
        elif not tick and not quote:
            if ch in "<(":
                depth += 1
            elif ch in ">)":
                depth -= 1
            elif ch == sep and depth == 0:
                out.append(i)
    return out


def _split_top(s: str, sep: str):
    cuts = [-1] + _top_level_positions(s, sep) + [len(s)]
    return [s[a + 1:b] for a, b in zip(cuts, cuts[1:])]


def parse_type(s: str):
    """Type string → ('struct', [(name, type), ...]) | ('array',) | ('map',) | ('variant',) | ('prim',)."""
    s = (s or "").strip()
    low = s.lower()
    if low.startswith("struct<"):
        depth, end = 0, len(s) - 1
        for i, ch in enumerate(s):          # matching '>' (ignore trailing NOT NULL / COMMENT)
            if ch == "<":
                depth += 1
            elif ch == ">":
                depth -= 1
                if depth == 0:
                    end = i
                    break
        fields = []
        for part in _split_top(s[7:end], ","):
            if not part.strip():
                continue
            part = part.strip()
            colon = _top_level_positions(part, ":")[0]     # first ':' splits name from type
            name, typ = part[:colon], part[colon + 1:]
            name = name.strip()
            if name.startswith("`") and name.endswith("`"):
                name = name[1:-1].replace("``", "`")
            fields.append((name, parse_type(typ)))
        return ("struct", fields)
    if low.startswith("array<"):
        return ("array",)
    if low.startswith("map<"):
        return ("map",)
    if low.startswith("variant"):
        return ("variant",)
    return ("prim",)


def leaf_paths(fields, prefix=(), depth=1, max_depth=3):
    """(display_name, sql_expr) for struct leaves up to max_depth; arrays/maps/variants skipped.
    `fields` = [(name, parsed_type), ...]."""
    for fname, ft in fields:
        path = prefix + (fname,)
        if ft[0] == "struct":
            if depth < max_depth:
                yield from leaf_paths(ft[1], path, depth + 1, max_depth)
            else:
                yield ".".join(path), ".".join(q(p) for p in path)
        elif ft[0] in ("array", "map", "variant"):
            continue
        else:
            yield ".".join(path), ".".join(q(p) for p in path)


def null_profile(batch, hour_expr, logname_expr, paths, layer, table_name):
    """Long-format null counts: one row per (hour, log_name, column)."""
    if not paths:
        return None
    flags = batch.selectExpr(f"{hour_expr} AS ingest_hour", f"{logname_expr} AS log_name",
                             *[f"({expr}) IS NULL AS n{i}" for i, (_, expr) in enumerate(paths)])
    agg = flags.groupBy("ingest_hour", "log_name").agg(
        F.count(F.lit(1)).alias("row_count"),
        *[F.expr(f"count_if(n{i})").alias(f"n{i}") for i in range(len(paths))])
    stack_args = ", ".join(f"'{sql_str(name)}', n{i}" for i, (name, _) in enumerate(paths))
    return agg.selectExpr("ingest_hour", "log_name", "row_count",
                          f"stack({len(paths)}, {stack_args}) AS (column_name, null_rows)") \
              .selectExpr("*", f"'{layer}' AS layer", f"'{sql_str(table_name)}' AS table_name")


def stamp(df, batch_id):
    return df.selectExpr("*", f"CAST({batch_id} AS BIGINT) AS batch_id", "current_timestamp() AS profiled_at")


# ── Per-batch handlers (shared by SSS foreachBatch and SDP foreach_batch_sink) ─
def make_bronze_handler(t, ops: str, app_fn, key_sample_fraction: float = 1.0):
    cols, name = t["cols"], t["name"]
    has_meta = "_metadata" in cols
    if "data" in cols:
        kind, raw_null = KIND_VARIANT, "data IS NULL"
    elif "value" in cols:
        kind, raw_null = KIND_TEXT, "value IS NULL"
    else:
        kind, raw_null = "'unknown'", "FALSE"
    src_col = "CAST(source AS STRING)" if "source" in cols else "CAST(NULL AS STRING)"
    tname = sql_str(name)
    frac = key_sample_fraction

    def handle(batch, batch_id):
        app = app_fn(batch, batch_id)
        src_df = (batch.selectExpr("*", "ltrim(try_variant_get(data, '$._c0', 'STRING')) AS __c0")
                  if "data" in cols else batch)
        base = src_df.selectExpr(
            "date_trunc('HOUR', processed_time) AS ingest_hour",
            f"{src_col} AS source",
            "CAST(sourcetype AS STRING) AS sourcetype",
            ("regexp_replace(_metadata.file_path, '^dbfs:', '') AS file_path" if has_meta else "CAST(NULL AS STRING) AS file_path"),
            ("_metadata.file_name AS file_name" if has_meta else "CAST(NULL AS STRING) AS file_name"),
            ("_metadata.file_modification_time AS file_mod_time" if has_meta else "CAST(NULL AS TIMESTAMP) AS file_mod_time"),
            f"({raw_null}) AS raw_is_null",
            f"({kind}) AS content_kind",
            "time", "processed_time",
            ("date_trunc('HOUR', coalesce(_metadata.file_modification_time, processed_time)) AS count_hour"
             if has_meta else "date_trunc('HOUR', processed_time) AS count_hour"))
        prof = (base.selectExpr("*", f"{DIR_SHAPE} AS dir_shape", f"{NAME_SHAPE} AS name_shape", f"{FILE_EXT} AS file_ext")
                .groupBy("ingest_hour", "source", "sourcetype", "dir_shape", "name_shape", "file_ext", "content_kind")
                .agg(F.count(F.lit(1)).alias("row_count"),
                     F.expr("count_if(raw_is_null)").alias("null_raw_rows"),
                     F.expr("count_if(time IS NULL)").alias("null_time_rows"),
                     F.expr("count_if(time = processed_time OR time = file_mod_time)").alias("time_fallback_rows"),
                     F.expr("count_if(time > processed_time + INTERVAL 1 HOUR)").alias("future_time_rows"),
                     F.max("file_path").alias("sample_file"))
                .selectExpr("*", f"'{tname}' AS table_name"))
        append(stamp(prof, batch_id), ops, "sailfish_bronze_profile", app, batch_id)

        files = (base.where("file_path IS NOT NULL")
                 .groupBy("sourcetype", "file_path")
                 .agg(F.min("ingest_hour").alias("ingest_hour"), F.count(F.lit(1)).alias("row_count"))
                 .selectExpr("*", f"'{tname}' AS table_name"))
        append(stamp(files, batch_id), ops, "sailfish_bronze_files", app, batch_id)

        counts = (base.groupBy(F.col("count_hour").alias("ingest_hour"), F.col("sourcetype").alias("log_name"), "source")
                  .agg(F.count(F.lit(1)).alias("row_count"))
                  .selectExpr("*", "log_name AS sourcetype", "'bronze' AS layer", f"'{tname}' AS table_name"))
        append(stamp(counts, batch_id), ops, "sailfish_layer_counts", app, batch_id)

        if "data" in cols:
            src = batch.sample(fraction=frac, seed=42) if frac < 1.0 else batch
            keys = (src.selectExpr("date_trunc('HOUR', processed_time) AS ingest_hour",
                                   "CAST(sourcetype AS STRING) AS sourcetype",
                                   "array_union(coalesce(json_object_keys(to_json(data)), CAST(array() AS ARRAY<STRING>)), array('__rows__')) AS ks")
                    .selectExpr("ingest_hour", "sourcetype", "explode(ks) AS key")
                    .groupBy("ingest_hour", "sourcetype", "key").agg(F.count(F.lit(1)).alias("row_count"))
                    .selectExpr("*", f"'{tname}' AS table_name", f"CAST({frac} AS DOUBLE) AS sample_fraction"))
            append(stamp(keys, batch_id), ops, "sailfish_bronze_keys", app, batch_id)

    return handle


def make_silver_handler(t, columns, ops: str, app_fn):
    name = t["name"]
    tname = sql_str(name)
    paths = [(n, q(n)) for n, ty in columns if n.lower() not in SILVER_CARRY and ty[0] != "variant"]
    meta = next((ty for n, ty in columns if n.lower() == "_metadata"), None)
    has_file_time = (meta is not None and meta[0] == "struct"
                     and "file_modification_time" in {f.lower() for f, _ in meta[1]})
    count_hour = ("date_trunc('HOUR', coalesce(_metadata.file_modification_time, processed_time))"
                  if has_file_time else "date_trunc('HOUR', processed_time)")
    src_col = ("CAST(source AS STRING)" if any(n.lower() == "source" for n, _ in columns)
               else "CAST(NULL AS STRING)")

    def handle(batch, batch_id):
        app = app_fn(batch, batch_id)
        hour = "date_trunc('HOUR', processed_time)"
        counts = (batch.selectExpr(f"{count_hour} AS ingest_hour", "CAST(sourcetype AS STRING) AS log_name",
                                   f"{src_col} AS source")
                  .groupBy("ingest_hour", "log_name", "source").agg(F.count(F.lit(1)).alias("row_count"))
                  .selectExpr("*", "log_name AS sourcetype", "'silver' AS layer", f"'{tname}' AS table_name"))
        append(stamp(counts, batch_id), ops, "sailfish_layer_counts", app, batch_id)
        nulls = null_profile(batch, hour, "CAST(sourcetype AS STRING)", paths, "silver", name)
        if nulls is not None:
            append(stamp(nulls, batch_id), ops, "sailfish_null_profile", app, batch_id)

    return handle


def make_gold_handler(t, columns, ops: str, app_fn):
    name = t["name"]
    tname = sql_str(name)
    paths = list(leaf_paths([(n, ty) for n, ty in columns if n.lower() not in GOLD_SKIP]))
    hour = "date_trunc('HOUR', coalesce(metadata.processed_time, current_timestamp()))"
    log_name = "coalesce(metadata.log_name, '(null)')"
    has_raw = any(n.lower() == "raw_data" for n, _ in columns)
    count_hour = (f"date_trunc('HOUR', coalesce({GOLD_FILE_TIME}, metadata.processed_time, current_timestamp()))"
                  if has_raw else hour)
    feed_cols = ([f"{GOLD_SOURCE} AS source", f"{GOLD_SOURCETYPE} AS sourcetype"] if has_raw
                 else ["CAST(NULL AS STRING) AS source", "CAST(NULL AS STRING) AS sourcetype"])

    def handle(batch, batch_id):
        app = app_fn(batch, batch_id)
        qual = (batch.selectExpr(
                    f"{hour} AS ingest_hour", f"{log_name} AS log_name",
                    "coalesce(metadata.log_version, '(null)') AS log_version",
                    "CAST(class_uid AS INT) AS class_uid",
                    "(activity_id IS NULL OR activity_id IN (0, 99)) AS act_unk",
                    "(status_id IS NULL OR status_id = 0) AS sta_unk",
                    "(severity_id IS NULL OR severity_id = 0) AS sev_unk",
                    "(CAST(type_uid AS BIGINT) IS DISTINCT FROM CAST(class_uid AS BIGINT) * 100 + activity_id) AS type_bad",
                    "(observables IS NULL OR size(observables) = 0) AS obs_empty",
                    "(time IS NULL) AS time_null",
                    "(time > coalesce(metadata.processed_time, current_timestamp()) + INTERVAL 1 HOUR) AS time_future",
                    "(dsl_id IS NULL) AS dsl_null")
                .groupBy("ingest_hour", "log_name", "log_version", "class_uid")
                .agg(F.count(F.lit(1)).alias("row_count"),
                     F.expr("count_if(act_unk)").alias("activity_unknown_rows"),
                     F.expr("count_if(sta_unk)").alias("status_unknown_rows"),
                     F.expr("count_if(sev_unk)").alias("severity_unknown_rows"),
                     F.expr("count_if(type_bad)").alias("type_uid_mismatch_rows"),
                     F.expr("count_if(obs_empty)").alias("empty_observables_rows"),
                     F.expr("count_if(time_null)").alias("null_time_rows"),
                     F.expr("count_if(time_future)").alias("future_time_rows"),
                     F.expr("count_if(dsl_null)").alias("null_dsl_id_rows"))
                .selectExpr("*", f"'{tname}' AS table_name"))
        append(stamp(qual, batch_id), ops, "sailfish_gold_quality", app, batch_id)

        counts = (batch.selectExpr(f"{count_hour} AS ingest_hour", f"{log_name} AS log_name", *feed_cols)
                  .groupBy("ingest_hour", "log_name", "source", "sourcetype").agg(F.count(F.lit(1)).alias("row_count"))
                  .selectExpr("*", "'gold' AS layer", f"'{tname}' AS table_name"))
        append(stamp(counts, batch_id), ops, "sailfish_layer_counts", app, batch_id)

        nulls = null_profile(batch, hour, log_name, paths, "gold", name)
        if nulls is not None:
            append(stamp(nulls, batch_id), ops, "sailfish_null_profile", app, batch_id)

    return handle



def make_quarantine_handler(t, ops: str, app_fn):
    """Rows a preset's record contract rejected: count them, and record what they look like
    (content kind) and where they came from (a sample file), for triage. Handles the shared quarantine
    table (both `data` and `value` columns, top-level `file_path`) and per-preset quarantine tables."""
    cols, name = t["cols"], t["name"]
    tname = sql_str(name)
    has_meta = "_metadata" in cols
    if "data" in cols and "value" in cols:   # shared quarantine table: JSON and text presets side by side
        kind = f"CASE WHEN data IS NOT NULL THEN ({KIND_VARIANT}) WHEN value IS NOT NULL THEN ({KIND_TEXT}) ELSE 'null' END"
    elif "data" in cols:
        kind = KIND_VARIANT
    elif "value" in cols:
        kind = KIND_TEXT
    else:
        kind = "'unknown'"
    if has_meta:
        file_path = "regexp_replace(_metadata.file_path, '^dbfs:', '')"
    elif "file_path" in cols:
        file_path = "CAST(file_path AS STRING)"
    else:
        file_path = "CAST(NULL AS STRING)"
    src_col = "CAST(source AS STRING)" if "source" in cols else "CAST(NULL AS STRING)"

    def handle(batch, batch_id):
        app = app_fn(batch, batch_id)
        src_df = (batch.selectExpr("*", "ltrim(try_variant_get(data, '$._c0', 'STRING')) AS __c0")
                  if "data" in cols else batch)
        base = src_df.selectExpr(
            "date_trunc('HOUR', processed_time) AS ingest_hour",
            "CAST(sourcetype AS STRING) AS sourcetype",
            f"{src_col} AS source",
            f"({kind}) AS content_kind",
            f"{file_path} AS file_path")
        prof = (base.groupBy("ingest_hour", "source", "sourcetype", "content_kind")
                .agg(F.count(F.lit(1)).alias("row_count"), F.max("file_path").alias("sample_file"))
                .selectExpr("*", f"'{tname}' AS table_name"))
        append(stamp(prof, batch_id), ops, "sailfish_quarantine_profile", app, batch_id)
        counts = (base.groupBy("ingest_hour", F.col("sourcetype").alias("log_name"), "source")
                  .agg(F.count(F.lit(1)).alias("row_count"))
                  .selectExpr("*", "log_name AS sourcetype", "'quarantine' AS layer", f"'{tname}' AS table_name"))
        append(stamp(counts, batch_id), ops, "sailfish_layer_counts", app, batch_id)

    return handle


def make_handler(t, ops: str, app_fn, key_sample_fraction: float = 1.0):
    """Per-batch handler for one discovered table. app_fn(batch_df, batch_id) -> txnAppId base."""
    columns = [(n, parse_type(ty)) for n, ty in t["columns"]]
    if t["layer"] == "bronze":
        return make_bronze_handler(t, ops, app_fn, key_sample_fraction)
    if t["layer"] == "silver":
        return make_silver_handler(t, columns, ops, app_fn)
    if t["layer"] == "quarantine":
        return make_quarantine_handler(t, ops, app_fn)
    return make_gold_handler(t, columns, ops, app_fn)
