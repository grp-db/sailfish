# Sailfish — Cybersecurity Data Engineering Best Practices

Conventions for laying out raw logs, identifying how a vendor delivers them, organizing
the resulting tables in Unity Catalog, and running the pipelines so the lakehouse stays
trustworthy at scale. These are the patterns Sailfish's presets and examples already
follow — captured here as a standard so new sources land consistently.

Related: [Architecture Reference](sailfish_features/architecture.md) ·
[Advanced Configuration](sailfish_features/advanced-configuration.md) ·
[Bronze Layer Patterns](../.agents/skills/sailfish/references/2-bronze-patterns.md)

---

## 1. Landing-zone file layout

The **landing zone** is the cloud object storage where your raw log files arrive —
**Amazon S3, Azure ADLS Gen2, or Google Cloud Storage** — before anything touches
Databricks. It's the "raw files" source that Auto Loader reads from; Sailfish surfaces it
to the pipeline through a Unity Catalog **Volume** (or an external location) pointing at
that bucket/container. How those files are organized in the bucket directly determines
ingestion performance and correctness, so it's worth getting right before the first
pipeline runs. These rules keep ingestion fast and unambiguous.

The path convention is `/Volumes/<catalog>/<source>/raw/<source>/<sourcetype>/[date]/` —
the landing Volume lives in the **source schema** (schema = source, matching §3), and the
`<source>/<sourcetype>` path under `raw` names the stream. This is the convention the
[Getting Started guide](getting-started.md) uses (`sailfish.okta.raw` →
`/Volumes/sailfish/okta/raw/okta/system_log/`).

### 1.1 One sourcetype per prefix — never mix log types in the same folder

Each bronze table is fed by one Auto Loader stream that assumes a **single format and a
single payload shape**. Mixing sourcetypes under one prefix breaks that assumption: the
`source`/`sourcetype` literals in `preTransform` are per-table, and a CSV file dropped
into a JSON prefix (or a different schema) will corrupt parsing or fail the stream.

Give every `source` → `sourcetype` its own prefix:

```
/Volumes/sailfish/aws/raw/aws/       ← catalog=sailfish, schema=aws (the source)
├── vpc_flowlogs/                    ← one Auto Loader stream → aws_vpc_flowlogs_bronze
├── cloudtrail/                      ← separate stream       → aws_cloudtrail_bronze
└── elb_alb_access/                  ← separate stream       → aws_elb_alb_access_bronze

/Volumes/sailfish/cisco/raw/cisco/
└── ios/                             → cisco_ios_bronze

/Volumes/sailfish/zscaler/raw/zscaler/
└── zia/                             → zscaler_zia_bronze
```

> A single vendor log **split across regions/accounts** (same sourcetype, same format)
> is the one case where multiple prefixes feed **one** bronze table — use the
> `autoloader.inputs` list for that. All paths must share format and payload structure.
> See [Bronze Patterns → Multiple input paths](../.agents/skills/sailfish/references/2-bronze-patterns.md).

### 1.2 Partition each prefix by date (`year/month/day`)

Under each sourcetype prefix, partition incoming files by event/delivery date. Either
Hive-style (`year=YYYY/month=MM/day=DD`) or plain (`YYYY/MM/DD`) works — use whatever
the delivery mechanism emits; the benefit below comes from the date-based directory
split, not the key names:

```
# Hive-style (self-describing partition keys)
/Volumes/sailfish/aws/raw/aws/vpc_flowlogs/
└── year=2026/
    └── month=09/
        └── day=15/
            ├── part-0001.json.gz
            └── part-0002.json.gz

# Plain date path (common vendor default, e.g. AWS CloudTrail S3 delivery)
s3://<bucket>/<source>/<sourcetype>/
└── 2026/
    └── 09/
        └── 15/
            └── part-0001.json.gz
```

Hive-style keys let engines auto-discover partitions and let you filter by
`year=/month=/day=` in a glob; plain date paths are simpler and are what most vendors
emit by default. Sailfish reads the raw files with Auto Loader either way — the landing
partitions are not the bronze Delta table's partitioning.

Why this matters for Auto Loader:

- **Lexicographic ordering for incremental listing.** Auto Loader's directory-listing
  mode discovers new files fastest when paths sort lexicographically — new data always
  sorts *after* what it has already seen, so it can resume from the last position
  instead of re-listing the whole prefix. `year/month/day` (or `YYYY/MM/DD`) paths sort
  in chronological = lexical order for free; pair them with lexically sortable filenames
  (ISO timestamps, zero-padded parts) for the same benefit at the file level.
- **Bounded per-directory file counts.** Flat prefixes with millions of files make each
  list slow. Date partitions keep any single directory small and let incremental
  listing skip folders it has already fully processed.
- **Cheap backfills and replays.** You can point a one-off ingest at
  `.../vpc_flowlogs/year=2026/month=09/` to reprocess a specific window without
  rescanning the entire history.
- **Predictable lifecycle rules.** Object-store expiration / tiering policies map
  cleanly onto date paths.

> Most vendors (AWS S3 delivery, Azure diagnostic export, Cribl) already emit a
> date-partitioned key structure — preserve it rather than flattening it. This landing
> layout is separate from the **bronze Delta table**, which Sailfish clusters by `time`
> (`CLUSTER BY (time)`) and carries a `date DATE` column; see the architecture doc.

### 1.3 When streams *are* mixed in one path — split them by filename glob

Some vendors — or a forwarder/replication job in front of them — deliver several distinct
log types into the **same** bucket/feed path, distinguished only by a token in the
filename. (AWS natively separates CloudTrail management, digest, and Insights events into
*separate* path prefixes — prefer those with per-source input paths per §1.1 — but a feed
that collapses them into one prefix is the case this section handles.) The filename tokens
still tell them apart:

```
/Volumes/sailfish/aws/raw/aws/cloudtrail/year=2026/month=09/day=15/
├── ..._CloudTrail_us-east-1_20260915T0000Z_a1b2.json.gz          ← management events
├── ..._CloudTrail-Digest_us-east-1_20260915T0000Z_c3d4.json.gz   ← digest (integrity)
└── ..._CloudTrail-Insight_us-east-1_20260915T0000Z_e5f6.json.gz  ← Insights events
```

These are different schemas and must not land in one bronze table. When you can't
control the delivery layout, use the filename token to route each type with an Auto
Loader **glob filter**, and give each its own input path → its own bronze table
(per-input-path routing in Sailfish):

```yaml
# preset A — management events only (exclude Digest/Insight)
autoloader:
  cloudFiles:
    pathGlobFilter: "*_CloudTrail_*.json.gz"
  inputs:
    - /Volumes/sailfish/aws/raw/aws/cloudtrail/
bronze:
  name: aws_cloudtrail_bronze
```

```yaml
# preset B — Insights events only
autoloader:
  cloudFiles:
    pathGlobFilter: "*_CloudTrail-Insight_*.json.gz"
  inputs:
    - /Volumes/sailfish/aws/raw/aws/cloudtrail/
bronze:
  name: aws_cloudtrail_insight_bronze
```

Rules for this pattern:

- **A predictable filename token is required.** If the types aren't distinguishable by
  path or filename, they can't be separated at ingest — push the vendor to tag them, or
  route on a payload field in silver instead.
- **Every file under the prefix must still be claimed by exactly one glob** — otherwise
  Auto Loader either ignores files or two streams double-ingest the same file.
- Digest/integrity files are usually **not** ingested as events — exclude them with the
  glob rather than parsing them.

This is the controlled exception to §1.1: the streams are still logically one-per-bronze
table; the glob is what enforces the separation the folder layout couldn't.

**When there's no path or filename token** — the types are distinguishable only by a
**payload field** (Cribl's `sourcetype`/`index` label inside `_raw`, Azure's `category`
field) — you have two options:

- **Pre-split upstream** into separate per-sourcetype paths before ingest, then treat
  each as a normal prefix (§1.1). Costs an extra job + storage, but gives clean lineage,
  independent checkpoints, and lexically-ordered per-source folders. Prefer this when you
  own the producer or want strong isolation.
- **In-pipeline router**: one "raw" bronze ingests everything, then fan out in silver
  with multiple `transform` entries filtered on the discriminator field, each normalizing
  to its OCSF class. Fewer moving parts, but one bronze mixes schemas (one shared
  checkpoint, harder schema evolution). Prefer this when you can't control the producer
  and want fewer components.

---

## 2. Identify the log-delivery method

Before writing a preset, determine **how the vendor hands you the payload** — this
decides the bronze config, not the vendor name. Same vendor, different delivery = a
different pattern.

| Delivery method | What the payload looks like | Bronze handling |
|---|---|---|
| **JSON / JSON Lines** | One JSON object per line/file | `loadAsSingleVariant: true` → `data VARIANT` |
| **AWS VPC Flow Logs — with header** | Space-delimited CSV, header row, variable v2–v10 columns | `format: csv`, `header: "true"`, `loadAsSingleVariant: true` → `data` keyed by header name; silver uses `try_variant_get(data, '$.col-name', …)` |
| **Headerless positional CSV** (e.g. AWS ELB/ALB access) | Delimited text, fixed field order, **no** header | `format: csv`, `header: "false"`, `loadAsSingleVariant: true` → `data` keyed positionally `_c0, _c1, …`; silver uses bracket notation `"$['_c8']"` |
| **Azure via Event Hubs (Avro capture)** | Avro envelope; JSON event nested in a binary `Body` field, often wrapped in a `Records[]` array | `format: avro`, `bodyField: Body` (engine runs `parse_json(CAST(Body AS STRING))`); multi-pass to unwrap `Records[]` |
| **Azure Log Analytics export** | Already-flattened JSON columns (schema differs from the raw diagnostic form) | JSON pattern, but map the **flattened** field names in silver — do not assume the diagnostic-settings shape |
| **Azure Diagnostic Settings → storage** | JSON with a top-level `records` / `Records` array per file | Multi-pass `preTransform` to explode the `Records[]` array (same pattern as CloudTrail) |
| **AWS CloudTrail** | JSON file with a top-level `Records` array | Multi-pass `preTransform` — unwrap `Records[]` into one row per event |
| **Cribl** | JSON records where a `sourcetype`/`index` label identifies the real payload inside `_raw` | Route on the label; parse the `_raw` payload according to the identified sourcetype (path-based or field-based routing to the right silver logic) |
| **Syslog / plain text** | One raw line per event | omit `loadAsSingleVariant` and `bodyField` → `value STRING`; silver uses `REGEXP_EXTRACT` |

Key rules of thumb (see [Bronze Patterns → loadAsSingleVariant / bodyField decision](../.agents/skills/sailfish/references/2-bronze-patterns.md)):

- **Never** set `loadAsSingleVariant: true` for text/syslog — the `value` column won't exist.
- **Never** combine `loadAsSingleVariant: true` with `bodyField` — they conflict.
- The header-vs-headerless CSV split is the single most common misclassification for
  AWS logs — confirm whether the vendor emits a header row before choosing.

### 2.1 Converge delivery-method variants — one table set per log type, not per format

The same log type often arrives via **multiple delivery methods**: VPC Flow Logs with a
header vs headerless, CloudTrail as a `Records[]` array vs already-exploded, Azure logs
via Event Hub (Avro) vs Log Analytics (flattened) vs Diagnostic Settings (storage JSON).

**Do not build a separate pipeline / table set per delivery method.** That fragments one
log type across tables and forces every downstream query to `UNION` them — an ongoing
burden for customers. Instead, converge all variants into **one unified OCSF gold table
set**, pushing the convergence as early as the readers allow:

| Variants differ by… | Converge at | How |
|---|---|---|
| Same format + payload shape (e.g. VPC header vs headerless; CloudTrail array vs exploded) | **Bronze** | One bronze via multiple `autoloader.inputs` and/or multi-pass `preTransform` → one silver → one gold. A true single pipeline. |
| Genuinely different formats (e.g. Avro vs JSON vs CSV) | **Silver → Gold** | One format-specific bronze+silver *leg* per variant, each normalizing to an **identical silver schema**, all writing the **same** OCSF gold table(s). |

Why this works: **bronze is one Auto Loader reader-config per table**, so different
*formats* genuinely need their own ingest leg — you can't union Avro and CSV into one
bronze. But gold tables are cross-vendor, cross-pipeline **Delta Sinks**, so any number
of legs land in one unified table. Use the
[Multiple Silvers into One OCSF Table](../.agents/skills/sailfish/references/8-preset-patterns.md)
pattern (`flow_name` for per-flow uniqueness) to point several silver legs at the same
gold `name`.

**Normalize the format differences at silver**, so every variant produces the identical
silver schema. Then adding a new delivery format later is one new bronze+silver leg with
**zero** changes to gold or any downstream query.

---

## 3. Unity Catalog data management

A three-level naming standard that maps directly onto the medallion layers and the OCSF
`metadata` fields.

### 3.1 Catalog, schema, table

| Level | Convention | Examples |
|---|---|---|
| **Catalog** | Per **program** (and optionally per environment) | `sailfish`, or `sailfish_dev` / `sailfish_prod` |
| **Schema** (bronze + silver) | The **source / vendor log name** | `aws`, `azure`, `zscaler`, `cisco`, `palo_alto`, `okta` |
| **Table** (bronze + silver) | `<source>_<sourcetype>_<layer>` | `cisco_ios_bronze`, `cisco_ios_silver`, `aws_vpc_flowlogs_bronze`, `azure_activity_logs_silver` |

This ties back to the OCSF metadata Sailfish writes in gold: `metadata.log_provider`
= the `source` (schema), `metadata.log_name` = the `sourcetype`. Table names,
schema names, and metadata therefore all agree.

```
Catalog:  sailfish
├── Schema: aws                     ← source
│   ├── aws_vpc_flowlogs_bronze     ← <source>_<sourcetype>_bronze
│   ├── aws_vpc_flowlogs_silver
│   ├── aws_cloudtrail_bronze
│   └── aws_cloudtrail_silver
├── Schema: cisco
│   ├── cisco_ios_bronze
│   └── cisco_ios_silver
└── Schema: ocsf                    ← gold (see 3.2)
    ├── network_activity            ← OCSF class, cross-vendor
    ├── authentication
    └── dns_activity
```

### 3.2 Gold (OCSF) placement — two valid layouts

Gold tables are **cross-vendor and unified**: every source that maps to
`network_activity` writes into the *same* `network_activity` table (via Delta Sinks, so
multiple pipelines can write concurrently — see the architecture doc). Gold tables are
therefore named by **OCSF class**, never source-prefixed.

Both layouts below work; pick based on how you govern access:

| Layout | Shape | Choose when |
|---|---|---|
| **Same catalog, `ocsf` schema** | `sailfish.ocsf.network_activity` | You want one catalog to govern, and bronze/silver/gold share the same audience. This is what the [Getting Started guide](getting-started.md) uses (`gold_database=ocsf`). |
| **Separate `ocsf` catalog** | `ocsf.network.network_activity` (or `ocsf.default.*`) | You want to grant analysts / SOC access to normalized OCSF tables **without** exposing raw vendor bronze/silver, or share OCSF across multiple programs. |

Sailfish supports either via per-table catalog/database routing in the preset (or job
parameters) — see [Advanced Configuration → Per-Table Catalog/Database](sailfish_features/advanced-configuration.md#per-table-catalogdatabase-configuration).

---

## 4. Pipeline & data-management practices

The rules above get logs *in* and *organized*. These keep the lakehouse trustworthy,
queryable, and affordable — the difference between a demo and a production SOC platform.

### 4.1 Ingest resilience

- **Prefer VARIANT bronze (`loadAsSingleVariant`).** New vendor fields never break
  ingest — they land in `data` and become available via `try_variant_get` in silver.
  Security vendors add fields constantly; a typed reader that fails on an unexpected
  column is a blind spot waiting to happen.
- **Don't fail the stream on one bad record.** Malformed JSON / corrupt rows should be
  captured (rescued-data / bad-records path, or a permissive parse that yields `NULL`),
  never crash the pipeline. One garbage line must not stop the feed.
- **Control the first load when onboarding history.** A new source usually has months of
  files already in the bucket plus live delivery. Bound the initial batch with Auto
  Loader options (`cloudFiles.maxFilesPerTrigger` / `maxBytesPerTrigger`) so the first
  trigger doesn't overwhelm the cluster; backfill deliberately if needed.

### 4.2 Identity & de-duplication

- **`dsl_id` is the lineage key on every row.** With no `eventId`, the engine appends a
  *random* per-row suffix (`randstr(11)`): the id is unique and collision-free, but
  **not stable across reruns or redeliveries** — a redelivered event gets a *new*
  `dsl_id`, so the default does **not** de-duplicate anything on its own.
- **De-duplication requires a stable `eventId`.** Setting `bronze.eventId` to a source
  event UID makes the suffix deterministic, so a replayed/redelivered event resolves to
  the *same* `dsl_id` and can be collapsed. Set it **only when that field is truly unique
  per event and stable across redeliveries** (e.g. Okta `uuid`, GitHub event id, Zeek
  `uid`) — if it can repeat (a coarse timestamp, a flow 5-tuple, a batch id), two distinct
  events collide on one `dsl_id` and dedup **silently drops a real event**. When unsure,
  leave it out. (See [Bronze Patterns → dsl_id](../.agents/skills/sailfish/references/2-bronze-patterns.md).)
- **Cloud delivery (S3, Event Hubs) is at-least-once** — expect duplicate files/events.
  With a reliable `eventId`, de-dup on `dsl_id` at gold (e.g. `MERGE`). Without one, the
  default `dsl_id` won't remove duplicates — either accept at-least-once semantics or
  de-duplicate downstream on a business key. Don't assume the default id collapses replays.

### 4.3 Time handling

- **Trust event time, store UTC.** Derive `time` from the payload, not ingestion time,
  and normalize to UTC — cross-source correlation and time-range hunts depend on it.
  Keep `processed_time` separate to measure ingestion latency.
- **Account for late / out-of-order arrival.** Agents buffer and networks lag, so a
  "last 24h by event time" query can miss events that land later. Query with a lookback
  buffer and know that ingestion lag ≠ event time.

### 4.4 Never silently lose data

- Gold `filter`s drop non-matching rows with **no dead-letter**. Always preserve the raw
  payload in bronze VARIANT and use the OCSF `unmapped` field for fields you didn't map,
  so nothing is truly lost and you can re-map later without re-ingesting.
  (See [Advanced Preset Patterns → Gold: unmapped Field](../.agents/skills/sailfish/references/8-preset-patterns.md).)

### 4.5 Data quality & pipeline observability

- **Alert when a feed goes silent.** A source that stops delivering is a security blind
  spot — often more dangerous than an error, because nothing fails loudly. Monitor
  per-source event counts and freshness (max `time` / `processed_time`) and alert on a
  feed that stops or drops off a cliff.
- **Watch null rates on critical fields.** A spike in `NULL` `time`, `src_endpoint.ip`,
  or `activity_id` usually means a vendor changed their format and your parser is now
  blind. Monitor and alert on parse-failure / null rates for key OCSF fields.

### 4.6 Enrichment

- Add context in silver/gold via **lookup joins** — GeoIP, threat intel, and
  asset/identity (CMDB, directory) context turn raw events into hunt-ready data.
  (See [Lookup Joins](../.agents/skills/sailfish/references/7-lookup-joins.md).)
- Populate the OCSF `observables` and `enrichments` arrays rather than scattering
  enrichment into ad-hoc columns — it keeps downstream detections vendor-agnostic.
- Separate **volatile** reference data (threat-intel feeds) from **stable** data (asset
  inventory), and decide ingest-time vs query-time enrichment per use case (ingest-time
  captures point-in-time context; query-time always reflects the latest).

### 4.7 Reprocessing & schema evolution

- **Version your mappings** with `metadata.log_version` (`<source>@<sourcetype>:version@<n>`).
  Bump it when you change a mapping so you can selectively delete/reprocess *that*
  version without replaying all history. (See [Advanced Configuration → Checkpoint Resets](sailfish_features/advanced-configuration.md).)
- **Treat checkpoints as state, not scratch.** Don't delete them casually — a lost
  checkpoint means a full re-list/replay. Know the reset workflow before you need it.
- **Validate presets before deploy** (`vault/validate_preset.py`) and test parsers
  against real sample logs — a broken parser ships as a silent blind spot.

### 4.8 Cost & performance

- **Filter noise early** with `preFilter` / `filter` — drop health-checks and known-good
  traffic before silver/gold to cut volume and cost at the source.
- **Manage small files.** High-volume security logs create many tiny files; rely on Auto
  Loader plus predictive optimization / `OPTIMIZE`, and use file-notification mode at
  scale to avoid directory-listing `LIST` costs.
- **Cluster gold for how analysts query it.** Beyond `CLUSTER BY (time)`, consider
  clustering on the high-cardinality predicates hunts filter on (e.g. `src_endpoint.ip`,
  actor/user). Time-range + entity is the dominant security query shape.
- **Tier raw retention.** Keep hot recent data queryable and age older raw logs into
  cheaper storage; align object-store lifecycle rules with the date-partitioned landing
  zone (§1.2).

### 4.9 Security & governance

- **Classify and protect PII at bronze** via the `data_policy` struct, and enforce with
  Unity Catalog column masks / row filters — security logs are full of usernames, IPs,
  emails. (See [Data Policy](../.agents/skills/sailfish/references/9-data-policy.md).)
- **Least privilege on layers.** Restrict raw bronze/silver; grant analysts the
  normalized OCSF gold (the separate-`ocsf`-catalog option in §3.2 makes this clean).
- **Never hardcode source credentials.** Store vendor tokens / API keys in Databricks
  secrets, not in presets, bundles, or notebooks.

---

## Summary checklist for onboarding a new source

1. **Landing zone**: one prefix per `source/sourcetype`, partitioned `year/month/day`
   — or, if streams are mixed in one path, a filename glob per type (§1.3).
2. **Delivery method**: identify it (Section 2) → pick the bronze config from the table.
   If the same log type arrives via several methods, converge them into one gold table
   set — don't fragment per method (§2.1).
3. **Naming**: schema = source, table = `<source>_<sourcetype>_<layer>`.
4. **Gold**: map to the OCSF class table in your chosen `ocsf` schema/catalog; set
   `metadata.log_provider` = source and `metadata.log_name` = sourcetype to match.
5. **Identity**: leave `eventId` unset unless the source has a truly unique per-event id
   (§4.2). Preserve raw payload + `unmapped` so nothing is silently dropped (§4.4).
6. **Operate**: add a freshness/volume alert for the feed and null-rate monitoring on
   critical OCSF fields, so a silent parser break or dead feed surfaces fast (§4.5).
