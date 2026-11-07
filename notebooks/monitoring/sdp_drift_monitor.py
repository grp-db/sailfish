"""Sailfish drift monitor — SDP profiling engine (alternative to sss_drift_monitor.py).

A serverless triggered Lakeflow pipeline that discovers every Sailfish bronze / silver / OCSF gold
table and, per table, adds one append flow into a `foreach_batch_sink`. The sink runs the SAME
per-batch handler the SSS engine uses (drift_lib.make_handler), so both engines write identical
rows to the same plain Delta profile tables. There is no watermark, no streaming state and no lag:
each update profiles exactly the rows added since the last one. SDP manages the checkpoints, so
there's no checkpoint Volume.

Job order (bundles/monitoring/resources/sdp.yml): drift_maintenance.py step=setup (creates the ops
schema + profile tables) -> this pipeline -> drift_maintenance.py step=refresh.

Pipeline configuration (all optional, prefix `dsl_lite.drift.`):
  catalogs, ops_schema (catalog.schema), layers, bronze_table_regex, silver_table_regex,
  exclude_table_regex, initial_lookback_days (3), key_sample_fraction (1.0),
  min_tables (1: fail the update when discovery finds fewer tables; 0 allows an empty run).

Idempotency: writes use txnAppId/txnVersion. A full refresh restarts batch ids at 0, so the
txnAppId carries an epoch that batch 0 renews (drift_lib.sdp_app_id); a retried batch 0 reuses
its epoch. A full refresh doesn't truncate the profile tables (the pipeline doesn't own them);
profiles for the re-read lookback window are written again.

A new flow starts initial_lookback_days back (startingTimestamp), or at the latest version for a
dormant table, the same rule as the SSS engine (drift_lib.starting_options). That costs one
DESCRIBE HISTORY per table per update; the option only takes effect for a flow's first read.
"""

from pyspark import pipelines as dp

import drift_lib as dc

try:
    # The sink function is serialized and run outside this file's process; ship drift_lib's code
    # with it (by value) so that side doesn't need to import drift_lib from this folder.
    # cloudpickle is PySpark's own bundled copy, not an extra dependency.
    from pyspark import cloudpickle
    cloudpickle.register_pickle_by_value(dc)
except Exception as e:  # pragma: no cover
    print(f"drift monitor (SDP): cloudpickle.register_pickle_by_value unavailable: {e}")


def _conf(key: str, default: str = "") -> str:
    v = spark.conf.get(f"dsl_lite.drift.{key}", default)
    return default if v is None else str(v).strip()


CATALOGS = [c.strip() for c in _conf("catalogs").split(",") if c.strip()]
OPS = _conf("ops_schema", "sailfish.ops") or "sailfish.ops"
LAYERS = {l.strip().lower() for l in (_conf("layers", "bronze,silver,gold") or "bronze,silver,gold").split(",") if l.strip()}
INITIAL_LOOKBACK_DAYS = int(_conf("initial_lookback_days", "3") or 3)
KEY_SAMPLE_FRACTION = float(_conf("key_sample_fraction", "1.0") or 1.0)
MIN_TABLES = int(_conf("min_tables", "1") or 1)
dc.split_ops(OPS)   # validate early


def register(t):
    """One foreach_batch_sink + one append flow for a discovered table."""
    key, ops = dc.flow_key(t), OPS
    options = dc.starting_options(spark, t["fqn"], INITIAL_LOOKBACK_DAYS)   # first read only

    def app_fn(batch, batch_id):
        return dc.sdp_app_id(batch.sparkSession, ops, key, batch_id)

    handler = dc.make_handler(t, ops, app_fn, KEY_SAMPLE_FRACTION)

    def sink(batch, batch_id):
        handler(batch, batch_id)
        dc.sdp_batch_done(batch.sparkSession, ops, key, batch_id)

    def flow():
        reader = spark.readStream.option("skipChangeCommits", "true")
        for k, v in options.items():
            reader = reader.option(k, v)
        return reader.table(t["fqn"])

    dp.foreach_batch_sink(name=f"{key}_sink")(sink)
    dp.append_flow(target=f"{key}_sink", name=f"{key}_flow")(flow)


@dp.materialized_view(name="sailfish_drift_sdp_heartbeat",
                      comment="Last update of the drift monitor SDP pipeline (one row). Keeps the "
                              "pipeline valid even when discovery finds no tables.")
def heartbeat():
    return spark.sql("SELECT current_timestamp() AS last_update")


targets = dc.discover(spark, OPS, CATALOGS, LAYERS,
                      _conf("bronze_table_regex", r"_bronze$"), _conf("silver_table_regex", r"_silver$"),
                      _conf("exclude_table_regex") or None)
dc.check_discovered(targets, CATALOGS, MIN_TABLES)
for _t in targets:
    register(_t)
print(f"drift monitor (SDP): {len(targets)} tables -> {len(targets)} flows "
      f"(bronze {sum(t['layer'] == 'bronze' for t in targets)}, silver {sum(t['layer'] == 'silver' for t in targets)}, "
      f"quarantine {sum(t['layer'] == 'quarantine' for t in targets)}, gold {sum(t['layer'] == 'gold' for t in targets)})")
