# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish — Drift Monitor (SSS)
# MAGIC
# MAGIC Profiling engine for the lakehouse-wide drift monitor, using **Spark Structured Streaming**.
# MAGIC The SDP alternative is `sdp_drift_monitor.py`. Both run the same per-batch handlers from
# MAGIC `drift_lib.py` and write the same `<ops_schema>.sailfish_*` profile tables.
# MAGIC
# MAGIC 1. **Setup**: creates the ops schema, the profile tables and the checkpoint Volume if missing.
# MAGIC 2. **Discover** tables by column signature: bronze/silver = `dsl_id, time, sourcetype, processed_time`
# MAGIC    + name regex; gold = the OCSF base columns.
# MAGIC 3. **Profile incrementally**: one `availableNow` stream per table (own checkpoint) appends small
# MAGIC    hourly aggregates. Each row is read once.
# MAGIC
# MAGIC The alert views, zero-row-files check and retention run next, in `drift_maintenance.py`
# MAGIC (the job's second task). Guide: `docs/sailfish_features/drift-monitoring.md`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widget reference
# MAGIC
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `catalogs` | _(empty)_ | Comma-separated catalogs to scan. Blank = every catalog visible to the run identity. |
# MAGIC | `ops_schema` | `sailfish.ops` | `catalog.schema` for profile tables (created if missing). Excluded from discovery. |
# MAGIC | `checkpoint_root` | `/Volumes/sailfish/ops/checkpoints/drift_monitor` | Volume path for the per-table stream checkpoints (created if missing). |
# MAGIC | `layers` | `bronze,silver,gold` | Layers to profile this run. |
# MAGIC | `bronze_table_regex` | `_bronze$` | Name pattern that marks a bronze table (all starter/example presets follow it). |
# MAGIC | `silver_table_regex` | `_silver$` | Name pattern that marks a silver table. |
# MAGIC | `exclude_table_regex` | _(empty)_ | Skip matching `catalog.schema.table` names (e.g. sandboxes). |
# MAGIC | `initial_lookback_days` | `3` | How far back a **new** table's first profile run reads. Delta applies it until the table's stream has recorded progress, then ignores it. Keep it below the tables' Delta file retention (`delta.deletedFileRetentionDuration`, default 7 days) or the first read can hit vacuumed files. |
# MAGIC | `key_sample_fraction` | `1.0` | Fraction of bronze rows used for the key profile (lower it for very high-volume feeds; the key checks scale their row thresholds back up). |
# MAGIC | `max_parallel` | `8` | Profile streams running at the same time. |
# MAGIC | `allow_engine_switch` | `false` | Set `true` once when moving this ops schema from the SDP engine to SSS (see the guide). |
# MAGIC | `min_tables` | `1` | Fail the run when discovery finds fewer tables (missing grants or a misspelled catalog would otherwise profile nothing, silently). `0` allows an empty run. |

# COMMAND ----------

dbutils.widgets.text("catalogs", "", "Catalogs to scan (comma-separated; blank = all)")
dbutils.widgets.text("ops_schema", "sailfish.ops", "Ops catalog.schema")
dbutils.widgets.text("checkpoint_root", "/Volumes/sailfish/ops/checkpoints/drift_monitor", "Checkpoint root (Volume path)")
dbutils.widgets.text("layers", "bronze,silver,gold", "Layers to profile")
dbutils.widgets.text("bronze_table_regex", "_bronze$", "Bronze table name regex")
dbutils.widgets.text("silver_table_regex", "_silver$", "Silver table name regex")
dbutils.widgets.text("exclude_table_regex", "", "Exclude table regex")
dbutils.widgets.text("initial_lookback_days", "3", "Initial lookback (days)")
dbutils.widgets.text("key_sample_fraction", "1.0", "Key profile sample fraction")
dbutils.widgets.text("max_parallel", "8", "Max parallel streams")
dbutils.widgets.dropdown("allow_engine_switch", "false", ["false", "true"], "Allow engine switch")
dbutils.widgets.text("min_tables", "1", "Fail if fewer tables are discovered")

# COMMAND ----------

import os
import re
import uuid

import drift_lib as dc

try:
    # On serverless, foreachBatch functions are serialized and run in a separate worker. The handlers
    # live in drift_lib, so ship that module's code with them (by value) instead of requiring the
    # worker to import it from this folder. cloudpickle is PySpark's own bundled copy.
    from pyspark import cloudpickle
    cloudpickle.register_pickle_by_value(dc)
except Exception as e:
    print(f"ℹ️  cloudpickle.register_pickle_by_value unavailable: {e}")

CATALOGS = [c.strip() for c in dbutils.widgets.get("catalogs").split(",") if c.strip()]
OPS = dbutils.widgets.get("ops_schema").strip()
CHECKPOINT_ROOT = dbutils.widgets.get("checkpoint_root").strip().rstrip("/")
LAYERS = {l.strip().lower() for l in dbutils.widgets.get("layers").split(",") if l.strip()}
INITIAL_LOOKBACK_DAYS = int(dbutils.widgets.get("initial_lookback_days") or 3)
KEY_SAMPLE_FRACTION = float(dbutils.widgets.get("key_sample_fraction") or 1.0)
MAX_PARALLEL = int(dbutils.widgets.get("max_parallel") or 8)
MIN_TABLES = int(dbutils.widgets.get("min_tables").strip() or 1)

dc.setup(spark, OPS, CHECKPOINT_ROOT)
dc.claim_engine(spark, OPS, "sss", dbutils.widgets.get("allow_engine_switch") == "true")
targets = dc.discover(spark, OPS, CATALOGS, LAYERS,
                      dbutils.widgets.get("bronze_table_regex").strip(),
                      dbutils.widgets.get("silver_table_regex").strip(),
                      dbutils.widgets.get("exclude_table_regex").strip() or None)
print(f"ops_schema={OPS}  checkpoint_root={CHECKPOINT_ROOT}  layers={sorted(LAYERS)}  catalogs={CATALOGS or 'ALL'}")
for layer in ("bronze", "silver", "quarantine", "gold"):
    names = sorted(t["name"] for t in targets if t["layer"] == layer)
    print(f"{layer:10s} {len(names):3d}  " + ", ".join(names))
dc.check_discovered(targets, CATALOGS, MIN_TABLES)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run profile streams

# COMMAND ----------

def _exists(path: str) -> bool:
    # UC Volumes are FUSE-mounted at /Volumes: a plain stat avoids the warning dbutils.fs.ls logs for
    # every missing path (expected on a table's first run or after a reset).
    if path.startswith("/Volumes/"):
        return os.path.exists(path)
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:
        return False


def checkpoint_epoch(ckpt: str, epoch_file: str) -> str:
    """Id for one checkpoint generation, used in txnAppId. A new id is minted whenever the checkpoint
    directory doesn't exist yet (first run or reset), so a reset stream's batch_id 0 isn't deduplicated
    against the previous stream's txnVersions. Driver only: foreachBatch functions can't use dbutils
    (unavailable in the serverless batch worker)."""
    if _exists(ckpt) and _exists(epoch_file):
        return dbutils.fs.head(epoch_file, 256).strip()
    epoch = uuid.uuid4().hex
    dbutils.fs.put(epoch_file, epoch, overwrite=True)
    return epoch


def checkpoint_key(t) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", t["name"])


def start(t):
    """Start one availableNow profile stream (returns immediately; it runs in the background)."""
    ckpt = f"{CHECKPOINT_ROOT}/{t['layer']}/{checkpoint_key(t)}"
    epoch = checkpoint_epoch(ckpt, f"{CHECKPOINT_ROOT}/_epochs/{t['layer']}/{checkpoint_key(t)}")
    app = f"{t['layer']}:{t['name']}:{epoch}"
    handler = dc.make_handler(t, OPS, lambda batch, batch_id: app, KEY_SAMPLE_FRACTION)
    reader = spark.readStream.option("skipChangeCommits", "true")
    # Passed on every run, as the SDP engine does: Delta applies starting options only until the stream
    # has recorded progress. Gating them on the checkpoint folder was wrong, because Spark writes the
    # folder at query start: a run that commits nothing (a dormant table started at
    # startingVersion=latest) would make the next run read the whole table.
    for k, v in dc.starting_options(spark, t["fqn"], INITIAL_LOOKBACK_DAYS).items():
        reader = reader.option(k, v)
    return (reader.table(t["fqn"]).writeStream
            .foreachBatch(handler)
            .option("checkpointLocation", ckpt)
            .queryName(f"drift_{t['layer']}_{checkpoint_key(t)}"[:120])
            .trigger(availableNow=True)
            .start())


# Streams run in the background, so no threads: keep up to max_parallel running and wait for any to end.
failures, done = {}, 0
pending, running = list(targets), {}
while pending or running:
    while pending and len(running) < MAX_PARALLEL:
        t = pending.pop(0)
        try:
            running[t["name"]] = (t, start(t))
        except Exception as e:
            key = f"{t['layer']}:{t['name']}"
            failures[key] = (str(e).splitlines() or [repr(e)])[0][:300]
            print(f"  ✗ {key}: {failures[key]}")
    if not running:
        break
    try:
        spark.streams.awaitAnyTermination()
    except Exception:
        pass   # a failed query; reported below from query.exception()
    spark.streams.resetTerminated()
    for name, (t, query) in list(running.items()):
        if query.isActive:
            continue
        del running[name]
        err = query.exception()
        key = f"{t['layer']}:{t['name']}"
        if err:
            failures[key] = (str(err).splitlines() or [repr(err)])[0][:300]
            print(f"  ✗ {key}: {failures[key]}")
        else:
            done += 1
            print(f"  ✓ {t['layer']:6s} {t['name']}")

print(f"Profiled {done}/{len(targets)} tables")

if failures:
    # Fail the task so job-failure notifications fire (a silently broken monitor would look like
    # "no drift"). The alert-views task then doesn't run, so a stale sailfish_bronze_files can't
    # flag every recent file as unloaded.
    raise RuntimeError(f"{len(failures)} profile stream(s) failed:\n" +
                       "\n".join(f"  {k}: {v}" for k, v in failures.items()))
