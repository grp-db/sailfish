# Sailfish — Cybersecurity Data Engineering Best Practices

A pre-flight guide for onboarding a new source to Sailfish successfully: lay out the landing zone, pick the right bronze config for how the vendor delivers, name and create the Unity Catalog tables, and set the handful of configs that keep the data trustworthy once it's flowing. These are the patterns Sailfish's presets already follow. **The [checklist](#onboarding-checklist) at the end is the spine — each section explains one of its steps.**

> **Best practices, not prerequisites.** Sailfish works without any of this — you can still ingest, parse, and normalize any source to OCSF. What they buy you is a lakehouse that stays **consistent, reliable, reusable, and performant** as sources multiply. Skip them and it still runs, but security data is heterogeneous — many vendors, formats, and delivery methods — and an unmanaged landing zone curdles into a *data-lake swamp*: polluted, inconsistent, and progressively harder to scale. Adopt them incrementally; each one makes the next source easier to onboard.

Related: [Architecture](sailfish_features/architecture.md) · [Advanced Configuration](sailfish_features/advanced-configuration.md) · [Checkpoint Management](sailfish_features/checkpoint-management.md) · [Bronze Patterns](../.agents/skills/sailfish/references/2-bronze-patterns.md)

## Contents

- [Landing-zone file layout](#landing-zone-file-layout)
  - [One sourcetype per prefix](#one-sourcetype-per-prefix)
  - [Partition each prefix by date (`year/month/day`, or finer)](#partition-each-prefix-by-date-yearmonthday-or-finer)
  - [Streams mixed in one path](#streams-mixed-in-one-path)
  - [When the landing zone can't be trusted (undeclared deliveries)](#when-the-landing-zone-cant-be-trusted-undeclared-deliveries)
  - [Record each source's file format and filename pattern](#record-each-sources-file-format-and-filename-pattern)
- [Identify the log-delivery method](#identify-the-log-delivery-method)
  - [Converge delivery-method variants — one table set per log type](#converge-delivery-method-variants--one-table-set-per-log-type)
- [Unity Catalog data management](#unity-catalog-data-management)
  - [Catalog, schema, table](#catalog-schema-table)
  - [Gold (OCSF) placement — two valid layouts](#gold-ocsf-placement--two-valid-layouts)
  - [Create the OCSF gold tables before the first run](#create-the-ocsf-gold-tables-before-the-first-run)
- [Pipeline & data-management practices](#pipeline--data-management-practices)
  - [Ingest resilience](#ingest-resilience)
  - [Identity & de-duplication](#identity--de-duplication)
  - [Time](#time)
  - [Never silently lose data](#never-silently-lose-data)
  - [Data quality & observability](#data-quality--observability)
  - [Enrichment](#enrichment)
  - [Reprocessing & schema evolution](#reprocessing--schema-evolution)
  - [Cost & performance](#cost--performance)
  - [Security & governance](#security--governance)
- [Onboarding checklist](#onboarding-checklist)
  - [Phase 1 — Landing zone (before Databricks)](#phase-1--landing-zone-before-databricks)
  - [Phase 2 — Preset development in Databricks](#phase-2--preset-development-in-databricks)

---

## Landing-zone file layout

The **landing zone** is the cloud object storage (S3, ADLS Gen2, GCS) where raw logs arrive before Databricks; Auto Loader reads it through a Unity Catalog **Volume** or external location. How the files are organized decides ingestion performance and correctness.

**Path convention:** `/Volumes/<catalog>/<schema>/raw/<source>/<sourcetype>/[date]/` — a `raw` Volume (in a landing `<schema>`) holding a folder per `<source>`, and a folder per `<sourcetype>` under that. The invariant: **segregate by source, then a folder per sourcetype** (the source appears once). That structure is what lets one Auto Loader stream own one clean prefix. This is the convention the starter presets, templates, and skill references all use.

### One sourcetype per prefix

Each bronze table is one Auto Loader stream that assumes a **single format and payload shape**. Mixing sourcetypes breaks that — the `source`/`sourcetype` literals in `preTransform` are per-table, and a stray CSV in a JSON prefix corrupts parsing or fails the stream. So give every `source` → `sourcetype` its own prefix:

```
/Volumes/sailfish/landing/raw/     ← <catalog>/<schema>/<volume named raw>
├── aws/
│   ├── vpc_flowlogs/     → aws_vpc_flowlogs_bronze
│   ├── cloudtrail/       → aws_cloudtrail_bronze
│   └── elb_alb_access/   → aws_elb_alb_access_bronze
├── azure/
│   ├── aad_signin/       → azure_aad_signin_bronze
│   └── aad_audit/        → azure_aad_audit_bronze
└── gcp/firewall/         → gcp_firewall_bronze
```

> **Exception:** the same log split across regions/accounts (same sourcetype, same format) can feed **one** bronze table via the `autoloader.inputs` list — all paths must share format and payload shape. See [Multiple input paths](../.agents/skills/sailfish/references/2-bronze-patterns.md).

### Partition each prefix by date (`year/month/day`, or finer)

Partition files by event/delivery date — Hive-style (`year=YYYY/month=MM/day=DD`) or plain (`YYYY/MM/DD`), whatever the vendor emits:

```
# Hive-style                       # Plain (e.g. AWS CloudTrail)
.../raw/cisco/ios/                 s3://<bucket>/<source>/<sourcetype>/
└── year=2026/month=01/day=11/     └── 2026/01/11/
    └── part-0001.json.gz              └── part-0001.json.gz
```

Why it matters for Auto Loader:

- **Lexicographic ordering** — directory-listing finds new files fastest when paths sort lexically; date paths sort chronological = lexical for free, so Auto Loader resumes instead of re-listing the whole prefix. Use sortable filenames (ISO timestamps, zero-padded parts) for the same win at the file level.
- **Bounded directory size** — flat prefixes with millions of files list slowly; date partitions keep each directory small and let listing skip completed folders.
- **Cheap backfills** — reprocess a window by pointing an ingest at `.../day=11/`.
- **Lifecycle rules** — object-store expiration/tiering maps cleanly onto date paths.

**Grain follows volume and SLA.** Day-level is the default; go to **hour** (`.../day/hour/`) for very high-volume sources or tight freshness SLAs. Don't go coarser than day (month-only directories reintroduce the flat-prefix problem). These landing partitions are separate from the bronze Delta table, which Sailfish clusters by `time` (`CLUSTER BY (time)`).

### Streams mixed in one path

When several log types land in **one** prefix, separate them — never let them share a bronze table.

**Distinguishable by a filename token → Auto Loader glob per type.** E.g. a feed that collapses CloudTrail management/digest/Insights into one prefix (AWS natively separates these into their own prefixes — prefer per-source paths per [One sourcetype per prefix](#one-sourcetype-per-prefix) when it does):

```yaml
# One preset per type — same prefix, different glob + bronze name:
autoloader:
  cloudFiles:
    pathGlobFilter: "*_CloudTrail_*.json.gz"   # management events
  inputs:
    - /Volumes/sailfish/landing/raw/aws/cloudtrail/
bronze:
  name: aws_cloudtrail_bronze
# A second preset uses "*_CloudTrail-Insight_*.json.gz" → aws_cloudtrail_insight_bronze.
```

Every file must match exactly one glob (else files are dropped or double-ingested); exclude digest/integrity files rather than parsing them.

**Distinguishable only by a payload field** (Cribl's `sourcetype` inside `_raw`, Azure's `category`) → two options:

- **Pre-split upstream** into per-sourcetype paths before ingest, then treat each as a normal prefix ([One sourcetype per prefix](#one-sourcetype-per-prefix)). Extra job + storage, but clean lineage and isolation. A pre-processing job does the split — **AWS Kinesis Data Firehose** (dynamic partitioning by log type), an **AWS Lambda** transform, a **Databricks Spark Structured Streaming** job, or a router like **Cribl** — writing each type to `.../raw/<source>/<sourcetype>/`.
- **In-pipeline router** — one bronze ingests everything, then fan out in silver with multiple `transform` entries filtered on the discriminator. Fewer components, but one shared checkpoint and harder schema evolution. See the `zscaler@zia` and `microsoft@defender_xdr` starters (single bronze → filtered silver transforms; Defender routes on `event_category`).

### When the landing zone can't be trusted (undeclared deliveries)

Collectors and providers change things without notice (and reader options won't catch it: parser modes and file extensions make no difference, see [Schema Guardrails](sailfish_features/schema-guardrails.md#the-problem)): a VPC flow feed built for headerless CSV starts receiving CloudWatch Logs JSON envelopes; a second log type is dropped into a path meant for one; files arrive with **no extension**. Bronze stores the payload as VARIANT, so **nothing fails**. The wrong rows flow through silver and pollute the OCSF gold tables. Defend on three levels:

1. **Ask for a delivery contract** (minimum: one per feed, in writing). It should cover:
   - the file format and compression;
   - the delivery method (direct S3 write, Firehose, CloudWatch subscription, Event Hub, Cribl, …);
   - the log type / schema version per prefix;
   - the filename pattern;
   - and a commitment to give notice before any of these change.

   It turns "the data looks weird" into "the provider broke the contract", which gets fixed.
2. **One prefix per source × format × delivery method.** E.g. `.../raw/aws/vpc_flowlogs/s3_text/` vs `.../raw/aws/vpc_flowlogs/cloudwatch_firehose/`, each mapped to one preset ([One sourcetype per prefix](#one-sourcetype-per-prefix)). A mixed prefix is then a provider bug, not a parsing problem.
3. **Enforce a record contract in every preset, and quarantine what fails** ([Never silently lose data](#never-silently-lose-data)). Each preset positively identifies valid records of its log type by **content** (not filename), routes failures whole to `<name>_quarantine`, and alerts on any quarantined rows. This keeps silver and gold clean whatever arrives, and keeps the bad rows for triage or replay into the right pipeline. For JSON feeds the contract must require the log type's keys: a CSV line read by the JSON reader silently becomes `data = 2` (in every parser mode, verified), so `data IS NOT NULL` is not a contract. Guide: [Schema Guardrails](sailfish_features/schema-guardrails.md); reference preset: `pipelines/examples/aws/vpc_flowlogs/preset.yaml`.

Rejects from every preset land in one shared quarantine table (default `sailfish.data_ops.quarantine`). The guardrails bundle (`bundles/guardrails/`) creates it and alerts within the hour of a contract-failing row, naming the preset, feed, payload kind (e.g. `json_in_csv`) and a sample file. See [Alerting on quarantine](sailfish_features/schema-guardrails.md#alerting-on-quarantine).

### Record each source's file format and filename pattern

Before writing a preset, capture two attributes per `source/sourcetype` — both feed the bronze config:

- **File format** — `json` / `jsonl`, `csv` (header or headerless), `avro`, `parquet`, or `syslog` / plain text. The format sets the Auto Loader reader (`cloudFiles.format`) and the payload column (`data VARIANT` vs `value STRING`); map it to the bronze pattern in [Identify the log-delivery method](#identify-the-log-delivery-method).
- **Filename nomenclature** — the naming pattern and compression of the raw files (e.g. `*_CloudTrail_*.json.gz`, `elb-access.<ts>.log.gz`). It drives two things: `pathGlobFilter` globs that separate mixed streams ([Streams mixed in one path](#streams-mixed-in-one-path)), and sortable (zero-padded / ISO-timestamped) names so directory listing resumes lexicographically instead of re-listing the whole prefix ([Partition each prefix by date](#partition-each-prefix-by-date-yearmonthday-or-finer)). Auto Loader records each file's name in `_metadata.file_name` for lineage.

---

## Identify the log-delivery method

**How the vendor hands you the payload decides the bronze config — not the vendor name.** Same vendor, different delivery = different pattern.

| Delivery method | Payload | Bronze handling |
|---|---|---|
| **JSON / JSON Lines** | One JSON object per line/file | `loadAsSingleVariant: true` → `data VARIANT` |
| **AWS VPC Flow Logs — with header** | Space-delimited CSV, header row, variable v2–v10 columns | `format: csv`, `header: "true"`, `loadAsSingleVariant: true` → `data` keyed by header name; silver uses `try_variant_get(data, '$.col-name', …)` |
| **Headerless positional CSV** (e.g. AWS ELB/ALB access) | Delimited text, fixed field order, **no** header | `format: csv`, `header: "false"`, `loadAsSingleVariant: true` → `data` keyed positionally `_c0, _c1, …`; silver uses bracket notation `"$['_c8']"` |
| **Azure via Event Hubs (Avro capture)** | Avro envelope; JSON event in a binary `Body` field, often wrapped in a `Records[]` array | `format: avro`, `bodyField: Body` (engine runs `parse_json(CAST(Body AS STRING))`); multi-pass to unwrap `Records[]` |
| **Azure Log Analytics export** | Already-flattened JSON columns (differs from the raw diagnostic form) | JSON pattern, but map the **flattened** field names — don't assume the diagnostic-settings shape |
| **Azure Diagnostic Settings → storage** | JSON with a top-level `records`/`Records` array per file | Multi-pass `preTransform` to explode `Records[]` (same as CloudTrail) |
| **AWS CloudTrail** | JSON file with a top-level `Records` array | Multi-pass `preTransform` — unwrap `Records[]` into one row per event |
| **Cribl** | JSON records where a `sourcetype`/`index` label identifies the payload in `_raw` | Route on the label; parse `_raw` per the identified sourcetype (path- or field-based routing) |
| **Syslog / plain text** | One raw line per event | omit `loadAsSingleVariant` and `bodyField` → `value STRING`; silver uses `REGEXP_EXTRACT` |

Rules ([Bronze Patterns](../.agents/skills/sailfish/references/2-bronze-patterns.md)):

- **Never** `loadAsSingleVariant: true` for text/syslog — the `value` column won't exist.
- **Never** combine `loadAsSingleVariant` with `bodyField` — they conflict.
- Header vs headerless CSV is the most common AWS misclassification — confirm the header row before choosing.
- **Multi-pass `preTransform`** (CloudTrail, Azure `Records[]`, Avro `bodyField` second parse) must re-include `"_metadata"` in **every pass after the first** — the engine auto-injects it only on the first pass, so a later pass's `selectExpr` drops it otherwise. (Never declare `date`, `processed_time`, or `dsl_id` in any pass — the engine injects those after all passes.)

### Converge delivery-method variants — one table set per log type

The same log type often arrives multiple ways (VPC header vs headerless; CloudTrail array vs exploded; Azure via Event Hub vs Log Analytics vs Diagnostic Settings). **Don't build a pipeline/table set per delivery method** — it fragments one log type and forces every downstream query to `UNION` them. Converge into **one OCSF gold table set**, as early as the readers allow:

| Variants differ by… | Converge at | How |
|---|---|---|
| Same format + payload shape (VPC header vs headerless; CloudTrail array vs exploded) | **Bronze** | One bronze via multiple `autoloader.inputs` and/or multi-pass `preTransform` → one silver → one gold. A true single pipeline. |
| Genuinely different formats (Avro vs JSON vs CSV) | **Silver → Gold** | One format-specific bronze+silver *leg* per variant, each normalizing to an **identical silver schema**, all writing the **same** OCSF gold table(s). |

Bronze is one reader-config per table, so different *formats* need their own ingest leg. But gold tables are cross-vendor, cross-pipeline **Delta Sinks**, so any number of legs land in one unified table — use [Multiple Silvers into One OCSF Table](../.agents/skills/sailfish/references/8-preset-patterns.md) (`flow_name`) to point several silver legs at the same gold `name`. **Normalize the format differences at silver** so every variant yields an identical silver schema; then a new delivery format is one new bronze+silver leg with **zero** downstream change.

---

## Unity Catalog data management

Three-level naming that maps onto the medallion layers and the OCSF `metadata` fields.

### Catalog, schema, table

| Level | Convention | Examples |
|---|---|---|
| **Catalog** | Per **program** (optionally per environment) | `sailfish`, or `sailfish_dev` / `sailfish_prod` |
| **Schema** (bronze + silver) | The **source / vendor** name | `aws`, `azure`, `zscaler`, `cisco`, `palo_alto`, `okta` |
| **Table** (bronze + silver) | `<source>_<sourcetype>_<layer>` | `cisco_ios_bronze`, `aws_vpc_flowlogs_bronze`, `azure_activity_logs_silver` |

This agrees with the OCSF metadata Sailfish writes in gold: `metadata.log_provider` = `source` (the schema), `metadata.log_name` = `sourcetype`.

```
Catalog: sailfish
├── zscaler/ zscaler_zia_dns_{bronze,silver}, zscaler_zia_firewall_{bronze,silver}, zscaler_zia_web_{bronze,silver}
├── aws/     aws_vpc_flowlogs_{bronze,silver}, aws_cloudtrail_{bronze,silver}
├── cisco/   cisco_ios_{bronze,silver}
└── ocsf/    network_activity, http_activity, authentication, dns_activity   ← gold, OCSF class, cross-vendor
```

### Gold (OCSF) placement — two valid layouts

Gold tables are **cross-vendor and unified** — every source mapping to `network_activity` writes the *same* table (Delta Sinks allow concurrent writers). So gold is named by **OCSF class**, never source-prefixed.

| Layout | Shape | Choose when |
|---|---|---|
| **Same catalog, `ocsf` schema** | `sailfish.ocsf.network_activity` | One catalog to govern; bronze/silver/gold share an audience. Matches the [Getting Started guide](getting-started.md) (`gold_database=ocsf`). |
| **Separate `ocsf` catalog** | `ocsf.network.network_activity` | Grant analysts/SOC the normalized OCSF tables **without** exposing raw bronze/silver, or share OCSF across programs. |

Route either way via per-table catalog/database in the preset — see [Advanced Configuration → Per-Table Catalog/Database](sailfish_features/advanced-configuration.md#per-table-catalogdatabase-configuration).

### Create the OCSF gold tables before the first run

Gold is an append-only Delta **sink** — the pipeline writes into OCSF tables that **must already exist**. Create them once per environment with the DDL notebooks in `notebooks/ddl/`:

| Notebook | Purpose |
|---|---|
| `create_ocsf_tables.py` | Create all 26 OCSF 1.7.0 gold tables (25 event classes + `base_event`) (and the gold/bronze/silver databases). **Destructive** — `CREATE OR REPLACE`, guarded by confirm widgets; **initial setup or full rebuild only**. |
| `extend_ocsf_tables.py` | Add columns / comments on OCSF tables via `ALTER TABLE` (**non-destructive** — the usual path for customer extensions). Its separate `new_tables` option uses `CREATE OR REPLACE` (**destructive**) for net-new non-OCSF tables. |
| `cluster_ocsf_tables.py` · `comment_ocsf_tables.py` | Apply liquid clustering (per class: `time` + that class's entity predicates, e.g. `src_endpoint.ip`, `user.name` — see [Cost & performance](#cost--performance)) and column comments. |

The DDL is **generated from `docs/schemas/`** — the single source of truth for all 26 schemas — via `vault/schema_lib.py` (`sync` splices the schema docs into the notebook; `check` verifies they stay in sync and exits non-zero on drift, so it can gate CI). `vault/check_ocsf_enums.py` checks every enum id/name and class identity in the schema docs, skills, templates, presets and SQL against OCSF 1.7.0. **Edit the schema docs, not the notebook.** Customer-specific columns go through `ocsf/extensions/` (see `ocsf_extensions_example.yaml`), kept separate from the OCSF core so OCSF version upgrades stay clean.

#### Upgrading an existing environment

`create_ocsf_tables.py` drops and recreates **every** table, so never **Run All** on an environment that has data. When a release adds a table or corrects ids:

- **New gold table** (e.g. `base_event`, the 26th): set the confirm widgets and run the notebook's setup cells (widgets, catalog/database variables, confirmation check, database creation), then run **only that table's cell**. `CREATE OR REPLACE` on a table that doesn't exist yet just creates it; the other tables are untouched. Then rerun `cluster_ocsf_tables.py` and `comment_ocsf_tables.py` (both non-destructive) for clustering and comments, and `extend_ocsf_tables.py` if you use `extend_all_tables`. Until the table exists, those notebooks skip it, but the *OCSF Overview* dashboard and `notebooks/sql_queries/explore_ocsf_tables.sql` query every gold table, so create the new table **before** importing the updated dashboard or running that query.
- **Corrected `class_uid`** (`kernel_extension_activity` 1003 → 1002, `script_activity` 1008 → 1009): rows written before the update keep the old `class_uid` / `type_uid`. Either query both values (e.g. `class_uid IN (1002, 1003)`) or rewrite history with the *Gold mapping change — fix history* procedure in [Checkpoint Management](sailfish_features/checkpoint-management.md#choosing-a-checkpoint--reprocessing-approach).
- **Corrected `activity_id` / `disposition_id` mappings in starters and examples** (e.g. detections now use `disposition_id` 15 = Detected, not 10 = Exonerated): presets copied from an older starter keep the old mapping until you re-apply the change, and already-written rows keep the old ids until reprocessed (same procedure as above).

---

## Pipeline & data-management practices

The above gets logs in and organized; these keep the lakehouse trustworthy — the difference between a demo and a production SOC platform.

### Ingest resilience
- **Prefer VARIANT bronze (`loadAsSingleVariant`)** — new vendor fields land in `data` (read via `try_variant_get` in silver) instead of breaking a typed reader. Security vendors add fields constantly.
- **Don't fail the stream on one bad record** — capture malformed/corrupt rows (rescued-data / bad-records path, or a permissive parse → `NULL`).
- **Bound the first load** — a new source has months of history plus live data; cap the backfill rate with `cloudFiles.maxFilesPerTrigger` / `maxBytesPerTrigger` (processes everything in bounded batches). To skip the backlog entirely and take only new arrivals, set `cloudFiles.includeExistingFiles = false` instead (evaluated only on the stream's first start).

### Identity & de-duplication
- **`dsl_id` is the lineage key.** Without `eventId` it gets a *random* suffix — unique but **not stable across reruns/redeliveries**, so it de-dups nothing on its own.
- **A stable `dsl_id` needs a truly unique `eventId`.** Set `bronze.eventId` to a source UID (Okta `uuid`, GitHub event id, Zeek `uid`) **only if it's truly unique per event** — a repeatable field (coarse timestamp, flow 5-tuple, batch id) collapses distinct events and **silently drops data**. Unsure → leave it out. ([dsl_id](../.agents/skills/sailfish/references/2-bronze-patterns.md))
- **Cloud delivery is at-least-once — de-dup from bronze to silver.** Add `dedup: {key, within}` to the silver transform: it drops a row whose key repeats within `within` (e.g. `24 hours`) of bronze ingest time, so redeliveries inside that window never reach gold. Key on the source's native UID (usually the `eventId` expression); without one, key on the payload hash (`sha2(value, 256)` / `sha2(to_json(data), 256)`) only if byte-identical repeats are always redeliveries for that source, else leave it off. ([Bronze to Silver De-duplication guide](sailfish_features/deduplication.md))
- **Backstop outside the window.** State covers at least `within` of ingest time; a duplicate arriving later passes through. With a stable `dsl_id` (`eventId` set), catch those with an **insert-only `MERGE`** (`WHEN NOT MATCHED THEN INSERT` on `dsl_id`) — gold is an append-only Delta sink, so this is a downstream pass. Without a stable key, accept them or de-dup downstream on a business key. This catches only *accidental* redeliveries; an *intentional* reprocess (mapping/schema fix) reuses the same `dsl_id` and so is skipped by the insert-only merge — bump `metadata.log_version` and version-scope the replace instead ([Reprocessing & schema evolution](#reprocessing--schema-evolution)).

### Time
- **Trust event time, store UTC** — derive `time` from the payload (not ingest time); keep `processed_time` separate for latency.
- **Expect late / out-of-order arrival** — query with a lookback buffer; ingestion lag ≠ event time.

### Never silently lose data
- Gold `filter`s drop non-matching rows with **no dead-letter**. Preserve the raw payload in bronze VARIANT and use the OCSF `unmapped` field, so you can re-map later without re-ingesting. ([unmapped](../.agents/skills/sailfish/references/8-preset-patterns.md))
- **Quarantine, don't drop, at silver.** A silver contract `filter` alone silently discards non-matching rows. Pair it with a quarantine transform (`quarantine: true`, `NOT coalesce(<contract>, false)`) so every rejected row is kept whole and countable in the shared quarantine table. Wrap the contract in `coalesce(…, false)` in both, or NULL rows fall out of both tables. ([guide](sailfish_features/schema-guardrails.md))

### Data quality & observability
- **Alert on silent feeds** — a source that stops delivering is a blind spot that fails quietly. Monitor per-source event counts and freshness (max `time` / `processed_time`).
- **Watch null rates** on critical fields (`time`, `src_endpoint.ip`, `activity_id`) — a spike means the vendor changed format and the parser went blind.
- **Alert on quarantine** — any row in the shared quarantine table means upstream sent something a preset wasn't built for. The guardrails bundle (`bundles/guardrails/`) alerts on it with no per-preset setup ([guide](sailfish_features/schema-guardrails.md#alerting-on-quarantine)).

### Enrichment
- Add GeoIP / threat-intel / asset-identity context via **lookup joins** ([Lookup Joins](../.agents/skills/sailfish/references/7-lookup-joins.md)); populate the OCSF `observables`/`enrichments` arrays rather than ad-hoc columns.
- Separate volatile (threat-intel) from stable (asset inventory) reference data; choose ingest-time (point-in-time) vs query-time (latest) enrichment per use case.

### Reprocessing & schema evolution
- **Version mappings** with `metadata.log_version` (`<source>@<sourcetype>:version@<n>`). A reprocess still replays history — but because Gold is an append-only sink, the replay lands *alongside* the old rows; the version tag is what lets you delete exactly the old copy afterwards. Bump it whenever you intentionally replay history. ([Checkpoint Management](sailfish_features/checkpoint-management.md))
- **Treat checkpoints as state** — deleting one forces a full re-list/replay, and so does **renaming** what it's keyed on: an `autoloader.inputs` path, a Silver `name`, a Gold `flow_name` (or `name`), or the pipeline itself. Add new input paths instead of editing existing ones, and never rename these cosmetically. ([What Identifies a Checkpoint](sailfish_features/checkpoint-management.md#what-identifies-a-checkpoint))
- **Retention must outlast downtime** — a downstream stream that falls behind a `VACUUM` fails with `FAILED_READ_FILE.DBR_FILE_NOT_EXIST` and can't catch up. Keep Bronze/Silver `delta.deletedFileRetentionDuration` (default 7 days) and landing-zone raw-file retention longer than any flow could be stopped, and alert on pipeline failures so a stall doesn't outlive it. ([Recovery](sailfish_features/checkpoint-management.md#recovering-a-broken-gold-flow-without-replay-failed_read_filedbr_file_not_exist))
- **Validate before deploy** (`vault/validate_preset.py`) and test parsers against real samples.

### Cost & performance
- **Filter noise early** (`preFilter` / `filter`) — drop health-checks/known-good before silver/gold.
- **Manage small files** — rely on Auto Loader + predictive optimization / `OPTIMIZE`; use file-notification mode at scale to avoid directory-listing `LIST` costs. Predictive optimization also runs `VACUUM` automatically — size retention per [Reprocessing & schema evolution](#reprocessing--schema-evolution).
- **Cluster gold for query shape** — beyond `CLUSTER BY (time)`, add the entity predicates hunts filter on (`src_endpoint.ip`, actor/user).
- **Tier raw retention** — age old raw logs to cheaper storage via lifecycle rules on the date-partitioned zone ([Partition each prefix by date](#partition-each-prefix-by-date-yearmonthday-or-finer)). Expiring (not just tiering) raw files caps how far back a Bronze full refresh can rebuild.

### Security & governance
- **Classify PII at bronze** via the `data_policy` struct; enforce with UC column masks / row filters. ([Data Policy](../.agents/skills/sailfish/references/9-data-policy.md))
- **Least privilege** — restrict raw bronze/silver; grant analysts the OCSF gold (the separate-`ocsf`-catalog option in [Gold (OCSF) placement — two valid layouts](#gold-ocsf-placement--two-valid-layouts) makes this clean).
- **Never hardcode credentials** — vendor tokens/keys go in Databricks secrets, not presets, bundles, or notebooks.

---

## Onboarding checklist

Two phases: get the **landing zone** right first (outside Databricks), then build the **preset** inside Databricks.

### Phase 1 — Landing zone (before Databricks)
- [ ] **Segregate by source, one prefix per sourcetype** — `.../raw/<source>/<sourcetype>/`; split any mixed streams ([One sourcetype per prefix](#one-sourcetype-per-prefix), [Streams mixed in one path](#streams-mixed-in-one-path)).
- [ ] **Date-partition each prefix** — `year/month/day`, or finer for high-volume sources ([Partition each prefix by date](#partition-each-prefix-by-date-yearmonthday-or-finer)).
- [ ] **Agree a delivery contract** — format, delivery method, log type per prefix, filename pattern, and change notice; one prefix per source × format × delivery method ([When the landing zone can't be trusted](#when-the-landing-zone-cant-be-trusted-undeclared-deliveries)).
- [ ] **Record format & filename pattern** — format (`json`/`jsonl`, `csv`, `avro`, `parquet`, `syslog`) sets the bronze reader; filename nomenclature drives globbing and sortable listing ([Record each source's file format and filename pattern](#record-each-sources-file-format-and-filename-pattern)).
- [ ] **Identify each log type's delivery method** — it decides the bronze config; converge delivery-method variants into one gold set ([Identify the log-delivery method](#identify-the-log-delivery-method), [Converge delivery-method variants — one table set per log type](#converge-delivery-method-variants--one-table-set-per-log-type)).

### Phase 2 — Preset development in Databricks
- [ ] **Naming** — schema = source, table = `<source>_<sourcetype>_<layer>` ([Catalog, schema, table](#catalog-schema-table)).
- [ ] **OCSF gold tables exist** — run the DDL notebooks once per environment *before* the first pipeline run; gold is an append-only sink and won't create its target ([Create the OCSF gold tables before the first run](#create-the-ocsf-gold-tables-before-the-first-run)).
- [ ] **Gold mapping** — map to the OCSF class table; set `metadata.log_provider` = source, `metadata.log_name` = sourcetype ([Catalog, schema, table](#catalog-schema-table)).
- [ ] **Version the mapping** — set `metadata.log_version` = `<source>@<sourcetype>:version@1.0`; bump it on any intentional history replay ([Reprocessing & schema evolution](#reprocessing--schema-evolution)).
- [ ] **Identity** — leave `eventId` unset unless truly unique per event ([Identity & de-duplication](#identity--de-duplication)).
- [ ] **Bound the first load** — cap the backfill (`maxFilesPerTrigger`/`maxBytesPerTrigger`) so months of history don't swamp the stream on day one ([Ingest resilience](#ingest-resilience)).
- [ ] **Never lose data** — preserve the raw payload in bronze VARIANT + route unmatched fields to `unmapped` ([Never silently lose data](#never-silently-lose-data)).
- [ ] **Record contract + quarantine** — a silver `filter` that positively identifies this log type by content, plus a `quarantine: true` transform for everything else (to the shared quarantine table) ([When the landing zone can't be trusted](#when-the-landing-zone-cant-be-trusted-undeclared-deliveries), [Never silently lose data](#never-silently-lose-data)).
- [ ] **Secrets** — vendor tokens/keys in Databricks secrets, never in presets, bundles, or notebooks ([Security & governance](#security--governance)).
- [ ] **Operate** *(day 2)* — alert on feed freshness/volume, null rates on critical OCSF fields (`time`, `src_endpoint.ip`, `activity_id`), and quarantine rows (the guardrails bundle covers the last) ([Data quality & observability](#data-quality--observability)).
- [ ] **Change safely** *(day 2)* — keep retention longer than worst-case downtime; don't rename input paths, flow names, or bundle pipeline keys; use the [checkpoint decision table](sailfish_features/checkpoint-management.md#choosing-a-checkpoint--reprocessing-approach) before any reprocess ([Reprocessing & schema evolution](#reprocessing--schema-evolution)).
