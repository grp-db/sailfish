# Sailfish — Drift Monitoring

Lakehouse-wide alerting for **format, schema and parse drift**: a provider switching a feed from CSV to JSON, a new log type mixed into an existing path, a renamed field, a parser that quietly stops matching. Sailfish bronze stores the raw payload as VARIANT, so none of these fail a pipeline. Rows keep landing in the wrong shape, and silver/gold fill with NULLs. This monitor turns those changes into alerts.

Related: [Architecture](architecture.md) · [Checkpoint Management](checkpoint-management.md) · [Best Practices — Operate](../best-practices.md)

## Contents

- [Why not bronze only](#why-not-bronze-only)
- [How it works](#how-it-works)
- [Profiling engine: SSS or SDP](#profiling-engine-sss-or-sdp)
- [Signals](#signals)
- [Alerts](#alerts)
- [Deploy](#deploy)
- [Tuning and known noise](#tuning-and-known-noise)
- [Verify on first run](#verify-on-first-run)

## Why not bronze only

Bronze is the earliest and most generic place to catch drift. Every bronze table has the same columns (`data`/`value`, `_metadata`, `time`, `processed_time`, `sourcetype`), whatever the preset, so most checks live there. But bronze can only show that the payload *looks different*. It can't show that parsing or mapping *broke*. Silver and gold each add one check that stays generic across all presets:

| Layer | Generic because… | Checks |
|---|---|---|
| **Bronze** | identical columns in every bronze table | file shape, content kind, top-level keys, null payload, time fallback, zero-row files, volume |
| **Silver** | silver keeps `sourcetype` and bronze's `processed_time` | bronze→silver row ratio; per-column null rate, compared with each column's own baseline |
| **Gold** | all 26 OCSF tables (including `base_event`) share the base columns (`activity_id`, `status_id`, `severity_id`, `class_uid`, `type_uid`, `observables`, `metadata`) | gold/bronze ratio; per-leaf null rate; unknown-enum rates; `type_uid` consistency; new `class_uid` / `log_version` per `log_name` |

Nothing is configured per preset. New pipelines are found automatically.

## How it works

The monitor runs hourly (`bundles/monitoring/`) with either profiling engine: the SDP pipeline `notebooks/monitoring/sdp_drift_monitor.py` (default) or the SSS job `notebooks/monitoring/sss_drift_monitor.py`. Both run the same code from `notebooks/monitoring/drift_lib.py`:

1. **Setup**: creates the ops schema and the `sailfish_*` profile tables (plain Delta) if missing.
2. **Discover**: scans `system.information_schema` for tables with a Sailfish column signature. Bronze/silver need `dsl_id, time, sourcetype, processed_time` plus a name ending `_bronze` / `_silver` (configurable). Gold needs the OCSF base columns. A run that finds fewer than `min_tables` tables (bundle variable, default 1) fails, because `information_schema` lists only what the run identity can access: missing grants or a misspelled catalog would otherwise make the monitor watch nothing while reporting no findings.
3. **Profile**: one incremental stream per table runs a per-batch handler that reduces new rows to small hourly aggregates. Every appended row is read once. Writes are idempotent (`txnAppId`/`txnVersion`). Streams use `skipChangeCommits`, so cleanup `DELETE`s don't break them. The flip side: a commit that also removes files (`MERGE`, `UPDATE`, overwrite / `replaceWhere`) is skipped, so rows it writes are not profiled. Sailfish's own writers only append.
4. **Alert views** (`notebooks/monitoring/drift_maintenance.py`, the job's last task): recreates the `<ops_schema>.alert_*` views, snapshots files that produced zero bronze rows, records monitored tables that no longer exist, and applies retention. Each view returns **one row**: `findings` (alert when `> 0`) and `detail` (what changed, with examples).

## Profiling engine: SSS or SDP

Both engines run the same per-batch handlers and write the same profile tables, so the alert views, SQL alerts and dashboard don't depend on the engine. Choose one in the `include:` list of `bundles/monitoring/databricks.yml`.

| | SDP (`resources/sdp.yml`, default, recommended) | SSS (`resources/sss.yml`) |
|---|---|---|
| Runs as | serverless triggered pipeline (`sdp_drift_monitor.py`), one flow per table into a `foreach_batch_sink`; hourly job: `setup` → `run_pipeline` → `alert_views` | hourly serverless job: `profile` (`sss_drift_monitor.py`, one `availableNow` `foreachBatch` query per table) → `alert_views` |
| Checkpoints | managed by SDP (no Volume) | per table, under `checkpoint_root` (Volume, created if missing) |
| Freshness | profiles are current after each run (no watermark, no streaming state) | same |
| Ops | pipeline graph, event log (`sailfish_drift_monitor_event_log`), managed retries | job run output |
| Reset | full refresh of the pipeline; batch 0 mints a new epoch in `sailfish_drift_epochs` (a retried batch 0 reuses it), so the re-read is written, not deduplicated | delete a table's checkpoint folder (a new epoch is minted) |
| First read of a new table | commits within `initial_lookback_days` (`startingTimestamp`; `startingVersion latest` for a dormant table) | same |

Notes:
- **Switching engines** reuses the same tables, but the new engine starts with fresh checkpoints and re-reads `initial_lookback_days`, so those hours would be counted twice. The ops schema records its engine (`sailfish_drift_engine`) and the other engine refuses to start there. Clear the `sailfish_*` profile tables (or use a new ops schema), then run once with `allow_engine_switch=true`: `databricks bundle run sailfish_drift_monitor_sdp_schedule -t <target> --notebook-params allow_engine_switch=true` (SSS: `sailfish_drift_monitor_sss`).
- **`foreach_batch_sink`** is a Lakeflow pipelines feature. Confirm it's available on your workspace's serverless pipelines; if not, use the SSS engine.
- **Flow count:** one flow per monitored table (same as SSS's one stream per table). Each SDP update runs one `DESCRIBE HISTORY` per table to pick a new flow's starting point.
- **Dependencies:** standard library plus what ships with Databricks (`pyspark`, `databricks-sdk` for the sandbox test). `pyspark.cloudpickle` ships `drift_lib` along with the per-batch functions, so serverless workers don't have to import it.
- **Sandbox test:** `drift_monitor_sbx.py` covers both engines (`engine` widget). The SDP mode creates and deletes a temporary pipeline.

| Profile table | Grain | Feeds |
|---|---|---|
| `sailfish_bronze_profile` | hour × table × sourcetype × dir/name/ext shape × content kind | file shape, content kind, parse quality |
| `sailfish_bronze_keys` | hour × table × sourcetype × top-level key (plus a `__rows__` total) | new / missing keys |
| `sailfish_bronze_files` | file × table | zero-row files |
| `sailfish_bronze_unloaded_files` | current snapshot | zero-row files (and "check could not run" markers) |
| `sailfish_layer_counts` | **source-file** hour × layer × table × log_name, with the feed's `source` / `sourcetype` | volume, ratios |
| `sailfish_retired_tables` | current snapshot | monitored tables that no longer exist (the volume check skips them) |
| `sailfish_null_profile` | hour × layer × table × log_name × column | null-rate jump |
| `sailfish_gold_quality` | hour × gold table × log_name × log_version × class_uid | gold quality, new class / version |

## Signals

| Signal | Source | What it catches |
|---|---|---|
| Directory shape | `_metadata.file_path`, digits → `#` | new prefix / partition scheme; a new feed dropped under an existing root |
| File name shape | `_metadata.file_name`, UUID → `<uuid>`, a random-looking last `_` token → `<id>`, hex → `<hex>`, digits → `#` | a new producer. Firehose (`<stream>-#-#-…-<uuid>`) and native S3 delivery (`#_vpcflowlogs_<region>_…`) collapse to different stable shapes, so this works even when files have **no extension**. Per-file random ids (CloudTrail's UniqueString, ALB's random string) collapse to `<id>`, so they don't make every file "new" |
| Extension | `_metadata.file_name` | `.json.gz` / `.parquet` appearing in a `.log.gz` feed |
| Content kind | first token / first character of the payload | JSON or XML read by a CSV reader (`json_in_csv`); syslog vs CEF vs JSON on text feeds |
| Top-level keys | `json_object_keys(to_json(data))` | new keys = new format or log type; missing keys = renamed or dropped fields. Headerless CSV shows up as `_c14…_c112` appearing |
| Time fallback | `time = processed_time` or `= file_modification_time` | the timestamp field stopped parsing and the preset fell back to ingest/file time |
| Zero-row files | `cloud_files_state` vs files that produced rows | files a reader drops silently, e.g. CSV lines through a JSON pipeline. Bronze row queries can't see these |
| Ratios / null rates / enums | silver + gold profiles | parse and mapping breakage that reaches analysts |
| Volume | rows per window vs baseline | silent feeds, floods, something new mixed in |

**Content-kind signatures of a wrong reader:** `json_in_csv` (or `markup_in_csv`) means JSON or XML is being read by a **CSV** preset. `variant_scalar` in a feed that's normally `variant_object` means text or CSV is being read by a **JSON** preset (the JSON reader turns a CSV line into its leading value, e.g. `data = 2`). See [Schema Guardrails](schema-guardrails.md).

**Example: VPC flow logs switching from headerless CSV to CloudWatch JSON.** At least six independent alerts would have fired: new file name shape, new content kind (`json_in_csv`), new keys (`_c14…`), time fallback jump, gold null-rate jump on `src_endpoint.ip`/`dst_endpoint.ip`, and a silver/bronze ratio shift once the silver filter started dropping junk rows.

## Alerts

There are **13 checks**, each a view returning one row (`findings`, `detail`). They're grouped into **4 SQL alerts**, so you get one email stream per kind of problem, with each detail line tagged `[check]`:

| SQL alert | Group view | Checks |
|---|---|---|
| **Pollution**: bad data arriving | `alert_group_pollution` | quarantine rows, new content kind, new file shape, new keys, zero-row files |
| **Parse quality**: parsers or mappings going blind | `alert_group_parse_quality` | missing keys, bronze parse quality, null-rate jump, gold quality |
| **Flow**: feeds stopping, flooding, or losing rows | `alert_group_flow` | feed volume, layer ratio shift |
| **Info**: expected after a deploy | `alert_group_info` | new class_uid, new log_version |

| View | Fires when | Baseline |
|---|---|---|
| `alert_quarantine_rows` | any rows landed in the shared quarantine table (`sailfish.data_ops.quarantine` by default) (failed the preset's [record contract](schema-guardrails.md)); detail shows rows, share of bronze, content kind and a sample file | current (24 h) |
| `alert_bronze_new_file_shape` | a (dir, name, ext) shape appears that the table/sourcetype hasn't seen | 30 d |
| `alert_bronze_new_content_kind` | a new content kind appears (e.g. `json_in_csv`) | 30 d |
| `alert_bronze_new_keys` | new top-level keys in ≥ 10 rows (sampled counts are scaled back up by `key_sample_fraction`) | 30 d |
| `alert_bronze_missing_keys` | a key in ≥ 95 % of baseline rows drops below 50 % | 7 d |
| `alert_bronze_parse_quality` | null payload / null time / time fallback / future time rate rises ≥ 5 pts | 7 d |
| `alert_bronze_unloaded_files` | files committed by Auto Loader produced zero rows, or the check could not run for a bronze streaming table (e.g. missing privileges) | current |
| `alert_feed_volume` | a table is silent ≥ 6 h, or its last 6 h is < 0.3× or > 3× the same 6 h on previous days (silent / drop compare with the same weekday last week once the table has a week of history) | same clock window, 7 d |
| `alert_layer_ratio_shift` | a feed's (`source` + `sourcetype`) silver/bronze or gold/bronze ratio moves ≥ 20 % (relative) | 7 d |
| `alert_null_rate_jump` | a silver column or gold leaf becomes ≥ 20 pts more null | 7 d |
| `alert_gold_quality` | unknown activity/status/severity, empty observables, or future time rate rises ≥ 5 pts; any `type_uid` mismatch, null `time` or null `dsl_id` | 7 d |
| `alert_gold_new_class_uid` | a `log_name` writes a new `class_uid` to a gold table (wrong target class) | 30 d |
| `alert_gold_new_log_version` | a new `metadata.log_version` appears (informational: confirms a deploy) | 30 d |

The shared quarantine table ([Schema Guardrails](schema-guardrails.md); matched by name `quarantine`, or any legacy `*_quarantine` table) is discovered automatically whenever silver is monitored. It's profiled for row count, content kind and sample file only, and left out of the volume check (a quarantine emptying out is good news, not a silent feed). `bundles/guardrails/` already alerts on it on its own; this check is the same signal inside the drift monitor's Pollution group.

"Never seen before" checks skip groups with no baseline, so a brand-new pipeline doesn't fire on its first day. Thresholds default to `THRESHOLDS` in `notebooks/monitoring/drift_lib.py`; override any of them without editing code through the bundle variable `thresholds` (JSON, e.g. `--var 'thresholds={"silence_hours": 12, "min_new_key_rows": 50}'`). Views are recreated each run, so a change takes effect on the next run.

Query any view directly to investigate:

```sql
SELECT * FROM sailfish.ops.alert_bronze_new_keys;
-- drill down
SELECT * FROM sailfish.ops.sailfish_bronze_profile
WHERE sourcetype = 'vpc_flowlogs' AND ingest_hour >= current_timestamp() - INTERVAL 2 DAYS
ORDER BY ingest_hour DESC;
```

## Deploy

```bash
cd bundles/monitoring
databricks bundle validate -t prd --var warehouse_id=<id> --var alert_email=secops@example.com
databricks bundle deploy   -t prd --var warehouse_id=<id> --var alert_email=secops@example.com
databricks bundle run sailfish_drift_monitor_sdp_schedule -t prd   # first run: creates tables + views
# SSS engine instead (resources/sss.yml in include): databricks bundle run sailfish_drift_monitor_sss -t prd
```

- **Run the job once before the first alert evaluation.** The alerts query views the job creates.
- **Ops location:** set `ops_catalog` and `ops_schema_name` (defaults `sailfish` / `ops`). In `dev`, like the pipeline bundles, the schema is your user short name (`sailfish.<you>`), with checkpoints under `/Volumes/sailfish/<you>/checkpoints/`. They are separate variables because the dashboard needs them separately. The job, alerts and dashboard all use them.
- **Dashboard:** the bundle also deploys **Sailfish - Drift Monitoring** (`notebooks/monitoring/drift_monitoring.lvdash.json`) on `warehouse_id`. It has an alert-status overview, per-feed volume and silver/gold-per-bronze ratios, content kind / file shapes / key presence, parse rates, null-rate changes and gold OCSF quality, with global feed and time filters. To demo it without production drift, run `notebooks/monitoring/drift_monitor_sbx.py` with `engine = sdp` (the engine the bundle includes by default; an ops schema remembers its engine), then deploy with `--var ops_catalog=<sandbox catalog> --var ops_schema_name=sailfish_drift_sbx_ops --var catalogs=<sandbox catalog>`. The sandbox has already filled that ops schema, so you don't need to run the job. When you're done, rerun the sandbox with `cleanup = yes`: its `demo_*` tables are built to fire every alert, and any monitor that scans their catalog will pick them up. The six OCSF dashboards are a separate bundle; see [Dashboards](../../bundles/README.md#dashboards).
- **Prerequisites:** the `checkpoint_root` Volume is created if missing (this needs `CREATE VOLUME`; otherwise create it yourself). The run identity (a service principal is recommended) needs `SELECT` on every monitored catalog, `USE`/`CREATE` on the ops schema, and read on `system.information_schema`. The zero-row-files check reads `cloud_files_state` on bronze streaming tables, which needs `OWNER` (DBR 17.1 and below) or `SELECT` + `MODIFY` (DBR 17.2+ and Databricks SQL) on them; without it, those tables are reported as "check could not run" rather than skipped.
- **First run cost:** each newly discovered table reads back `initial_lookback_days` (default 3, kept below Delta's 7-day default file retention) of history, then only new rows. Lower `key_sample_fraction` for very high-volume feeds (the key checks scale their row thresholds back up, so they mean the same thing at any fraction).
- **Compute:** serverless by default. For classic compute, add a job cluster as in `bundles/templates/sss.yml`.
- **Paused targets:** `dev` and `stg` pause both the job trigger and every alert schedule (`alert_pause_status`). If you unpause one, unpause the other too, or alerts on stale profiles will report every feed as silent.
- **Notifications:** each alert notifies once per incident and again when it clears. Job failures email `alert_email`, because a broken monitor would otherwise look like "no drift".

## Tuning and known noise

- **Shared / mixed paths:** when two pipelines read the same path and each discards the other's files (e.g. VPC CSV + CloudWatch JSON), the JSON pipeline legitimately loads zero rows from CSV files. Add the path to `unloaded_files_exclude_regex`.
- **Optional-field JSON (CloudTrail, Entra):** sparse top-level keys can trigger `alert_bronze_new_keys` the first time a rare key appears. That's correct, but noisy early on. Raise `min_new_key_rows`, or let the 30-day baseline fill.
- **Batch-scheduled pipelines:** a pipeline that runs every few hours shows bursty hourly volume. Raise `silence_hours` / `volume_window_hours` above the schedule interval.
- **Legitimate NULLs:** VPC `NODATA` records have NULL IPs. Null-rate and quality checks compare each column against its *own* baseline, so a steady legitimate NULL rate doesn't fire.
- **Day/night and weekly patterns:** the volume check compares each table with the same clock window on previous days, and with the same weekday last week once it has a week of history, so overnight lulls, business-hours-only tables and quiet weekends don't fire, while an outage on a weekday still does. A table younger than a week must have had rows in that window on every previous day before silent / drop can fire.
- **Clocks:** gold quality and the gold null profile use gold's own `metadata.processed_time`; row counts don't (next note). A gold reprocess therefore doesn't show up as a gold volume spike or ratio shift. Watch for duplicates after replays anyway — see [Checkpoint Management](checkpoint-management.md).
- **Row-count hour = source file time:** `sailfish_layer_counts` buckets bronze, silver and gold by `_metadata.file_modification_time` (gold reads it from the `raw_data` JSON string), with a fallback to processing time when there is no file. A late or reprocessed gold run lands in the same hours as its bronze rows, so it doesn't trip the ratio or volume checks. The flip side: a backfill of old files lands in old hours and doesn't show up as a volume spike. Quarantine counts and the other profiles use bronze `processed_time`, so quarantined backfills still alert and backfilled data is still checked for parse and null drift.
- **Feeds across layers:** the ratio check and the quarantine share match layers by feed, `source` + `sourcetype` (gold reads both from `raw_data`), so two presets that share a sourcetype (e.g. Azure and GCP `firewall`) stay separate, and a gold `metadata.log_name` that differs from the bronze `sourcetype` still matches. Profile rows written before these columns existed key on `log_name` alone, so after upgrading, the ratio check re-baselines within a day.
- **Dropped or renamed tables:** their profile rows stay until retention. The maintenance task records tables that no longer exist (`sailfish_retired_tables`), and the volume check stops reporting them as silent.
- **Deploys:** a preset change that alters silver columns or gold mappings fires the null-rate and key checks once. Expect `alert_gold_new_log_version` alongside them. Upgrading the monitor itself can fire `alert_bronze_new_file_shape` once per feed whose name shape changed (random trailing ids now collapse to `<id>`: CloudTrail, ALB, VPC native S3).

## Verify on first run

These parts depend on runtime features that haven't been run against a live workspace yet:

- Streaming reads of SDP **streaming tables** from a job or pipeline (`spark.readStream.table`). SDP-managed tables need a recent runtime or serverless.
- SDP engine: `@dp.foreach_batch_sink` on serverless pipelines, and `import drift_lib` from the pipeline's source folder.
- `cloud_files_state(TABLE(<streaming_table>))` and its `commit_time` column. Plain Delta bronze (SSS-written) is skipped with a printed note. A streaming table where the call fails (privileges, older runtime) is reported by `alert_bronze_unloaded_files` as "check could not run"; the other checks still run.
- `cloud_files_state` paths vs `_metadata.file_path`: both are normalized by stripping `dbfs:`. If `alert_bronze_unloaded_files` flags every file, the two path forms still differ.
- Alert `custom_description` uses `{{#QUERY_RESULT_ROWS}}{{detail}}{{/QUERY_RESULT_ROWS}}`. If your workspace's alert template variables differ, the alert still fires; only the email body loses the detail.
