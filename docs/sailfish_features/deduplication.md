# Sailfish — Bronze to Silver De-duplication

Cloud log delivery is at-least-once: the same file or event can land in bronze more than once (a
re-sent S3 object, a retried Event Hub batch, a vendor that re-exports a window). Bronze keeps every
copy. A silver transform's optional `dedup` block drops the repeats before they reach silver and
gold.

Related: [Checkpoint Management — Turning On Bronze to Silver Dedup](checkpoint-management.md#turning-on-bronze-to-silver-dedup) · [Best Practices — identity & de-duplication](../best-practices.md#identity--de-duplication)

## Contents

- [How it works](#how-it-works)
- [Configuration](#configuration)
- [Choosing the key](#choosing-the-key)
- [Choosing `within`](#choosing-within)
- [What it does not catch](#what-it-does-not-catch)
- [Turning it on for a running pipeline](#turning-it-on-for-a-running-pipeline)
- [Testing in the explorer](#testing-in-the-explorer)

---

## How it works

```
bronze  ──►  lookups  ──►  filter  ──►  dedup (key, within)  ──►  fields  ──►  silver  ──►  gold
```

- The engine (`src/dsl.py`, `apply_dedup`) de-duplicates after the transform's lookups and `filter`,
  so its state only holds rows this transform keeps, and a copy that fails the record contract can't
  claim the key of a valid copy. Key expressions see bronze and lookup columns, not the transform's
  `fields`.
- It is Spark's `dropDuplicatesWithinWatermark`, watermarked on **`processed_time`** (bronze ingest
  time): a row whose key was already seen within `within` is dropped. Across micro-batches the first
  copy silver reads wins; Spark doesn't specify which copy survives within one micro-batch.
- **Why ingest time and not event `time`:** a watermark on event time drops *late* events as "too
  late", and security logs routinely arrive hours or days after they happened. On ingest time an
  event's age doesn't matter, only when bronze received it.
- **A NULL or empty key never matches.** A row whose key (any key, for a list) is NULL or `''` is
  always kept: a missing UID or an unparsed `time` can't make distinct events look the same. Each
  such row still takes a state entry for the window.
- **History replays in ingest order.** A new silver transform, or a silver full refresh, starts by
  reading the rows already in bronze. By default Delta reads those files in modification order, which
  isn't ingest order once bronze has been clustered or optimized, and a row more than `within` behind
  rows already read would be dropped as late. With `dedup` set, the engine reads bronze with the
  Databricks Delta option `withEventTimeOrder`, which replays that history in `processed_time` order.
- Dropped rows stay in bronze. Nothing is written anywhere else.
- Opt-in, per silver transform. Not allowed on a `quarantine: true` transform: the quarantine keeps
  every copy it rejects.

---

## Configuration

```yaml
silver:
  transform:
    - name: okta_system_log_silver
      clusterBy: [time]
      dedup:
        key: try_variant_get(data, '$.uuid', 'STRING')   # SQL on bronze/lookup columns, or a list
        within: 24 hours                                 # '<N> second|minute|hour|day|week[s]'
      fields:
        ...
```

| Key | Required | Meaning |
|-----|----------|---------|
| `key` | yes | One SQL expression, or a list. With a list, a row is a duplicate only when **every** expression matches; each is compared on its own, never hashed together. A NULL or empty key never matches. The key can't be VARIANT or MAP (cast it, e.g. with `try_variant_get(..., 'STRING')`). |
| `within` | yes | How long a key is remembered, on bronze ingest time; a whole number of at least 1 and a unit. See [Choosing `within`](#choosing-within). |

`vault/validate_preset.py` checks the shape, the `within` format, that each key is well formed and
references a column, that the keys aren't only bookkeeping columns shared by many events (`time`,
`date`, `processed_time`, `source`, `sourcetype`, `_metadata`), that a key using `dsl_id` has a
`bronze.eventId`, and that no quarantine transform has `dedup`. The engine also rejects a VARIANT or
MAP key at pipeline start.

---

## Choosing the key

There is no default. The key is a claim that "two rows with this value are the same event", and a
wrong claim silently drops distinct events, so it is written in the preset where a reviewer sees it.

| Source | `key` | Notes |
|--------|-------|-------|
| Native event UID | the UID expression, usually the same as `bronze.eventId`, e.g. `try_variant_get(data, '$.uuid', 'STRING')` | Exact match on the vendor's id; the common case (CloudTrail `eventID`, Okta `uuid`, GuardDuty `id`, GitHub `id`, ...) |
| No UID, text / syslog | `sha2(value, 256)` | Only if a byte-identical repeat is always a redelivery for this source |
| No UID, JSON | `sha2(to_json(data), 256)` | Same condition. VARIANT stores object keys sorted, so a copy with its keys in another order gives the same JSON |
| No UID and byte-identical events are legitimate | leave `dedup` off | e.g. second-granularity syslog that repeats the same line within one second |

- **Key on the UID itself rather than `dsl_id`.** `dsl_id` is `time` plus the last 11 digits of a
  hash of `bronze.eventId` (about 36 bits): two events with the same `time` can share it (at 5,000
  events per second on whole-second timestamps, about ten a day), and a preset whose bronze `time`
  falls back to `CURRENT_TIMESTAMP()` gives each copy a different `dsl_id`. Without
  `bronze.eventId`, `dsl_id` ends in a random suffix and de-duplicates nothing; the validator rejects
  that.
- **`sha2`, not `xxhash64`.** A 64-bit hash can collide across billions of rows, and a collision
  drops a real event. `unhex(sha2(value, 256))` keeps the same digest in 32 bytes of state instead of
  64 characters.
- The UID must be truly unique per event (see the `eventId` table in
  `.agents/skills/sailfish/SKILL.md`). A repeatable field such as a flow 5-tuple or a batch id
  collapses distinct events.
- A lookup that matches several rows for one event yields several rows with the same key, and dedup
  keeps one of them. Keep lookup keys unique, or add the lookup column to the key.

---

## Choosing `within`

Size `within` to the source's redelivery window, the longest gap you expect between two copies of
one event. That's usually hours, and a day or two for sources that re-export.

- **A key is remembered for at least `within`.** Spark forgets a key once the watermark (the newest
  `processed_time` seen, minus `within`) passes the first copy's `processed_time` plus `within`, so
  in practice a key lives until bronze ingest time has moved on by about 2× `within`. The watermark
  only moves when new rows arrive: on a quiet feed, a repeat after a long gap can still be dropped.
- **A row ingested more than `within` behind rows already processed is dropped as late.** With one
  bronze input that can't happen in steady state. With several inputs it can: one input's
  micro-batch that runs (or stalls) longer than `within` while the others keep committing lands
  behind the watermark. Keep `within` well above your longest bronze batch: hours, not minutes. The
  validator notes any `within` under an hour.
- **State grows with the key rate times about 2× `within`.** A replay keeps every key ingested
  within about 2× `within` of each other, so a history that bronze took in one burst (a large first
  load) replays with all of its keys in state.
- **A longer window is not free for payload-hash keys:** it also collapses more legitimately identical
  events (see the last row of the key table).

---

## What it does not catch

- **A copy arriving after the window.** It passes through. With a stable `dsl_id`
  (`bronze.eventId` set), catch those downstream with an insert-only `MERGE` (`WHEN NOT MATCHED THEN
  INSERT` on `dsl_id`); see "Identity & de-duplication" in [best-practices.md](../best-practices.md).
  A payload-hash key has no stable id to merge on.
- **Intentional replays.** A silver full refresh or a gold checkpoint reset replays history into
  append-only gold. That is a reprocess, not a redelivery, and it's handled by the
  [`log_version` procedures](checkpoint-management.md).
- **Duplicates across presets or pipelines.** State is per silver transform.
- **Rejected rows.** A quarantine transform reads bronze without `dedup`, so a redelivered bad file is
  quarantined, and counted by the quarantine alert, once per copy.

---

## Turning it on for a running pipeline

Dedup adds a stateful operator to the bronze → silver stream. A checkpoint records its stateful
operators, and Spark documents adding, removing or changing them between restarts as **not allowed**:
the restarted query "is likely to fail with unpredictable errors" ([Spark: recovery semantics after
changes in a streaming query](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#recovery-semantics-after-changes-in-a-streaming-query)),
or it may run without the state it expects. Changing the number or type of dedup columns falls under
the same rule.

- **New preset or new silver transform:** nothing to do; the first run starts with empty state and
  replays bronze in ingest order.
- **Existing silver transform:** add `dedup` together with a `metadata.log_version` bump and a silver
  full refresh (SDP), or a silver truncate and checkpoint reset (SSS), following
  [Turning On Bronze to Silver Dedup](checkpoint-management.md#turning-on-bronze-to-silver-dedup). The
  same applies to removing `dedup` or changing its `key`. Check the refreshed silver table before
  deleting the old version from gold: every key that passes the transform's `filter` in bronze must
  be in silver (the query is in that section).

---

## Testing in the explorer

`notebooks/explorer/preset_explorer.py` (and the profiler's E2E sample run) checks the `dedup` block
like the pipeline does, applies it to the rows it reads (the sample, or the whole table for a
transform with a fully qualified `input`), and prints how many rows it dropped. It evaluates the keys
on `data` as VARIANT, as the pipeline does. That input is a single batch, so the explorer drops
**every** repeat of a key and keeps an arbitrary copy; the pipeline drops only repeats within the
window.
