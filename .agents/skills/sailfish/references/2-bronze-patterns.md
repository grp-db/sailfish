# Sailfish — Bronze Layer Patterns

Deep reference for bronze layer configuration.

---

## Standard 8-Column Bronze Schema

Every bronze `preTransform` must declare **exactly 4 columns**. The DSL engine auto-injects the remaining 4 to produce an 8-column table — consistent across every preset:

| # | Column | Type | Declared by |
|---|--------|------|-------------|
| 1 | `dsl_id` | STRING | **Engine** — `hex(unix_micros(time))` + 11-char suffix; lexicographically sortable by event time (see below) |
| 2 | `source` | STRING | **Preset** — `CAST('<vendor>' AS STRING) as source` |
| 3 | `sourcetype` | STRING | **Preset** — `CAST('<product>' AS STRING) as sourcetype` |
| 4 | `time` | TIMESTAMP | **Preset** — extracted from payload (see patterns below) |
| 5 | `date` | DATE | **Engine** — `CAST(time AS DATE)` |
| 6 | `data` / `value` | VARIANT / STRING | **Preset** — `"data"` (JSON) or `"value"` (text) |
| 7 | `_metadata` | STRUCT | **Engine** — contains `file_name`, `file_path`, `file_size`, `file_modification_time` |
| 8 | `processed_time` | TIMESTAMP | **Engine** — `CURRENT_TIMESTAMP()` |

**Do NOT manually declare `date`, `_metadata`, `processed_time`, or `dsl_id`** in `preTransform` — the engine injects them automatically. Doing so creates duplicate columns and will cause a pipeline failure.

Do not add extra columns (e.g. `host`, `query`, extracted fields) to bronze `preTransform` — put those in silver.

---

## loadAsSingleVariant / bodyField Decision

| Format | Config | Data column |
|--------|--------|-------------|
| JSON / JSONL | `loadAsSingleVariant: true` | `data VARIANT` — entire record as Variant |
| CSV with header + variable columns | `loadAsSingleVariant: true` | `data VARIANT` — row as named-key Variant (keys = header column names) |
| CSV **without** header (fixed-order positional text) | `loadAsSingleVariant: true` + `header: "false"` | `data VARIANT` — row as Variant keyed **positionally**: `_c0`, `_c1`, … (0-indexed, `_c0` = first field) |
| Avro (Event Hubs capture) — JSON payload in a binary `Body` field | `bodyField: Body` | `data VARIANT` — Body cast to STRING then parsed as JSON |
| Text / Syslog | omit both | `value STRING` — raw line |
| CSV with header (fixed known columns) | omit (use `cloudFiles.header: true`) | named columns |
| CSV without header | omit both | `_c0`, `_c1`, … |

**Never** set `loadAsSingleVariant: true` for text/syslog — the `value` column won't exist.

**Never** set `loadAsSingleVariant: true` alongside `bodyField` — `loadAsSingleVariant` packs all Avro columns (including raw bytes) into VARIANT before preTransform, making the payload field inaccessible.

**Use `bodyField`** when the file format (e.g. Avro) expands into typed Spark columns and one of those columns carries the entire JSON event payload as a binary or string. The engine runs `parse_json(CAST(<bodyField> AS STRING)) as data` before any `preTransform`, so silver uses `try_variant_get(data, '$.field', 'type')` exactly like a JSON preset.

**Use `loadAsSingleVariant: true` with CSV when** the log source has a user-configurable column set or optional fields (e.g. AWS VPC Flow Logs). The header is consumed by the reader; `data` becomes a VARIANT keyed by column name, and silver uses `try_variant_get(data, '$.column-name', 'type')` — absent columns return `NULL` without size guards or schema errors.

**AWS VPC Flow Logs** (complete bronze preTransform — CSV with space separator, header row, variable v2–v10 columns):
```yaml
autoloader:
  format: csv
  cloudFiles:
    sep: " "
    header: "true"

bronze:
  name: aws_vpc_flowlogs_bronze
  clusterBy: [time]
  loadAsSingleVariant: true
  preTransform:
    -
      - CAST('aws' AS STRING) AS source
      - CAST('vpc_flowlogs' AS STRING) AS sourcetype
      - COALESCE(timestamp_seconds(try_variant_get(data, '$.start', 'BIGINT')), timestamp_seconds(try_variant_get(data, '$.end', 'BIGINT')), CURRENT_TIMESTAMP()) AS time
      - "data"
```

Silver then extracts by header name regardless of column order or which optional fields the customer enabled:
```yaml
- name: account_id
  expr: NULLIF(try_variant_get(data, '$.account-id', 'string'), '-')
- name: vpc_id
  expr: NULLIF(try_variant_get(data, '$.vpc-id', 'string'), '-')   # NULL on v2-only logs
```

**Headerless positional CSV** — for delimited *text* logs with a fixed field **order** but **no header row** (e.g. AWS ELB/ALB access logs). Set `header: "false"` alongside `loadAsSingleVariant: true`: Spark names columns positionally and the engine packs the row into `data VARIANT` keyed `_c0, _c1, …` (0-indexed; `_c0` = first field). This is the headerless twin of the header-CSV pattern above — same mechanism, positional keys instead of named ones.

```yaml
autoloader:
  format: csv
  options:
    sep: " "          # field delimiter
    header: "false"   # no header row → positional _c0, _c1, … keys
    quote: "\""       # keep quoted fields that contain the delimiter intact (e.g. an ALB request line)

bronze:
  name: aws_elb_alb_access_bronze
  clusterBy: [time]
  loadAsSingleVariant: true
  preTransform:
    -
      - CAST('aws' AS STRING) AS source
      - CAST('elb_alb_access' AS STRING) AS sourcetype
      - TRY_CAST(try_variant_get(data, "$['_c1']", 'STRING') AS TIMESTAMP) AS time   # field 2
      - "data"
```

Silver reads each field by position. Use **bracket notation** `"$['_cN']"` (leading-underscore keys) rather than dot notation:
```yaml
- name: lb_type
  expr: try_variant_get(data, "$['_c0']", 'STRING')   # field 1
- name: elb_status_code
  expr: try_variant_get(data, "$['_c8']", 'STRING')   # field 9
```

**Why this over a positional regex** (the alternative for delimited text): vendors append new fields to the END of the line over time — those map to higher `_cN` automatically, and missing trailing columns on older logs return `NULL`, so there is no optional-regex-group juggling. It also avoids repeating one giant positional regex per field. Confirmed on a live pipeline. Reference preset: `pipelines/starters/aws@elb_alb_access.yaml`.

---

**Azure Activity Logs via Avro** (complete bronze config — Event Hubs Avro capture where `Body` is a binary field containing a JSON event):
```yaml
autoloader:
  format: avro
  inputs:
    - /Volumes/<catalog>/<schema>/raw/azure/activity_logs/

bronze:
  name: azure_activity_logs_bronze
  clusterBy: [time]
  # loadAsSingleVariant: true   # NOT used — bodyField: Body handles the Avro payload instead
  bodyField: Body
  eventId: "try_variant_get(data, '$.eventDataId', 'STRING')"
  preTransform:
    -
      - CAST('azure' AS STRING) AS source
      - CAST('activity_logs' AS STRING) AS sourcetype
      - TRY_CAST(try_variant_get(data, '$.time', 'STRING') AS TIMESTAMP) AS time
      - "data"
```

Silver then extracts from `data` like any JSON preset:
```yaml
- name: operationName
  expr: try_variant_get(data, '$.operationName', 'string')
- name: identity_authorization_action
  expr: try_variant_get(data, '$.identity.authorization.action', 'string')
```

**`bodyField` order of operations**: reader loads Avro → `parse_json(CAST(Body AS STRING)) as data` → `preTransform` → engine injects `date`, `processed_time`, `dsl_id`. The `Body` column is consumed and replaced by `data VARIANT`. All other Avro envelope columns (e.g. `SequenceNumber`, `Offset`, `EnqueuedTimeUtc`) are preserved and available in the DataFrame alongside `data` — drop them in silver via `filter: data is not null` and by simply not referencing them in `fields`.


**Cribl-wrapped payloads (`_raw`)** — Cribl Stream events carry the original log line as a string in `_raw` (plus `_time`, `host`, `sourcetype`, `cribl_*` …). Unwrap it in pass 1 so `data` is the vendor record; records without a JSON `_raw` pass through unchanged, so the same preset also reads the vendor's direct delivery (only the reader changes). Reference: `pipelines/starters/akamai@datastream2.yaml` (Cribl → Event Hubs Capture Avro, `bodyField: Body`).
```yaml
  preTransform:
    -                                        # Pass 1: unwrap Cribl _raw when present
      - >-
        CASE WHEN schema_of_variant(try_parse_json(try_variant_get(data, '$._raw', 'STRING'))) LIKE 'OBJECT%'
             THEN try_parse_json(try_variant_get(data, '$._raw', 'STRING'))
             ELSE data END AS data
    -                                        # Pass 2: standard 4-column extraction
      - CAST('<source>' AS STRING) AS source
      - CAST('<source_type>' AS STRING) AS sourcetype
      - <timestamp from data> AS time
      - "data"
      - "_metadata"                          # explicit in Pass 2+
```
Non-JSON `_raw` (syslog/CSV lines) is not unwrapped by this — the Cribl event stays in `data`; parse `try_variant_get(data, '$._raw', 'STRING')` with the text patterns instead.

---

## Multiple input paths

`autoloader.inputs` is a **list** — add multiple paths to ingest from several
folders into the **same bronze table**. The engine creates one Auto Loader
streaming flow per path (each with its own independent checkpoint) and unions
them into the bronze target:

```yaml
autoloader:
  inputs:
    - /Volumes/security/raw/cloudflare/gateway_dns/region-us/
    - /Volumes/security/raw/cloudflare/gateway_dns/region-eu/
    - /Volumes/security/raw/cloudflare/gateway_dns/region-apac/
  format: json
  cloudFiles:
    schemaHints: "data string"
```

Use this when:

- A vendor splits the same log type across multiple folders (multi-region,
  multi-tenant, multi-account, sharded by hour/day, load-balanced writes)
- Multiple feeds share identical schema and should land in one analytics table

**Constraints — all paths must share:**
- The **same `format`** (one preset = one format setting). Mixing JSON and
  CSV across paths requires two separate presets.
- The **same `preTransform`** (the YAML defines one transform that runs against
  rows from any path, so every path must produce the same payload structure).

**Tracking which path a row came from**: the engine auto-injects `_metadata.file_path`
on every bronze row, so silver/gold can derive a "feed" or "region" column
from the path string when needed:

```yaml
silver:
  transform:
    - name: cloudflare_gateway_dns_silver
      fields:
        - name: ingest_region
          expr: |
            CASE
              WHEN _metadata.file_path RLIKE '/region-us/'   THEN 'us'
              WHEN _metadata.file_path RLIKE '/region-eu/'   THEN 'eu'
              WHEN _metadata.file_path RLIKE '/region-apac/' THEN 'apac'
              ELSE NULL
            END
```

**Flow names = checkpoints**: each path's flow is named `bronze_<last 64
sanitized chars of the path>`, and its checkpoint is keyed on that name — edit
the path and it re-ingests from scratch. An entry with a single `path` may pin
the name with `flow_name:` (the SDP flow name, `bronze_...`; the event log's
`<catalog>.<schema>.` prefix is optional); use it to
keep SDP pipelines deployed before 2026-07-16 (20-char names) on their
existing checkpoints (SDP only; a pinned input's path must never change). Only `path`, `options`, `flow_name` are allowed keys. Generate and
verify pins with `vault/bronze_flow_names.py` — see
`docs/sailfish_features/checkpoint-management.md` → "Pinning Bronze Flow Names".

**Path-aware `data_policy`**: a single hardcoded `data_policy` postTransform
applies the same org/classification to every row, which doesn't fit when
different input paths have different policies (e.g. multi-org or
multi-tenant ingestion). Two options:

1. **Path-aware CASE in postTransform** — branch on `_metadata.file_path` to
   emit a different `data_policy` struct per input. See
   [references/9-data-policy.md → "Multi-input ingestion"](9-data-policy.md).
2. **One preset per policy** — split into separate presets when paths have
   genuinely different policies. Simpler audit trail; both presets can still
   write to the same OCSF gold table.

---

## Dev-mode sampling

Reading an entire S3 bucket during preset development is slow and expensive.
Auto Loader has several options that limit data volume in dev — but they
behave differently. The key distinction:

- **Reduce what Auto Loader *sees***: `pathGlobFilter`, `modifiedAfter`,
  narrowing `inputs` to a subfolder. These bound the total file set —
  fewer files get processed, period.
- **Control *batch size***: `maxFilesPerTrigger`, `maxBytesPerTrigger`. These
  do NOT cap total ingestion. With `continuous: false` (Trigger.AvailableNow),
  Auto Loader keeps triggering until all available files are consumed — it
  just chunks them into batches of N. 1,000 files with `maxFilesPerTrigger: "10"`
  becomes 100 micro-batches, not "only 10 files read".

Auto Loader-native options go under `cloudFiles:` (engine prefixes each key
with `cloudFiles.`); generic Spark file-source options go under `options:`
(passed through as-is):

```yaml
autoloader:
  inputs:
    - s3://your-bucket/path/   # full path in prd
  format: json
  cloudFiles:
    schemaHints: "data string"

    # Dev: Auto Loader native options
    # maxFilesPerTrigger: "10"       # batch size cap (not a total ingestion cap)
    # includeExistingFiles: "false"  # skip backfill, only new arrivals
  # options:
  #   pathGlobFilter: "*2026-05-*"           # actually limits the file set
  #   modifiedAfter: "2026-05-05T00:00:00"   # actually limits the file set
```

| Option | Block | Caps total ingestion? | Best for |
|---|---|---|---|
| Narrowing `inputs` subfolder | n/a | ✅ Yes | Simplest. When folders are partitioned by date/region. |
| `pathGlobFilter` | `options` | ✅ Yes | Reading just one day/hour of partitioned files |
| `modifiedAfter` / `modifiedBefore` | `options` | ✅ Yes | Recent-data smoke tests |
| `includeExistingFiles: false` | `cloudFiles` | ✅ Yes (skips all existing) | Tailing only new arrivals |
| `maxFilesPerTrigger` | `cloudFiles` | ❌ No — batch size only | Bounding micro-batch size, not total volume |
| `maxBytesPerTrigger` | `cloudFiles` | ❌ No — batch size only | Same as above, by bytes |

**Recommended dev pattern**: narrow `inputs` to a subfolder (one day, one
region) — the simplest, most reliable cap. Add `maxFilesPerTrigger` if you
also want fast micro-batches during iteration, but don't rely on it alone
to limit dev volume.

---

## Timestamp Extraction Patterns

**The `time` column must be TIMESTAMP type** — the engine's `dsl_id` formula uses `unix_micros(time)`, and the documented bronze schema requires `time TIMESTAMP`. Use the patterns below to ensure correct typing in both the engine and the explorer (the explorer rewrites `try_variant_get` to `get_json_object`, which returns STRING, so explicit TIMESTAMP-producing functions like `timestamp_seconds`/`timestamp_millis` are more portable than `CAST(... AS TIMESTAMP)` on numeric epochs).

| Source Format | Example | Preset Expression |
|---------------|---------|-------------------|
| JSON ISO string | `"Datetime": "2024-01-15T12:00:00Z"` | `CAST(try_variant_get(data, '$.Datetime', 'STRING') AS TIMESTAMP)` |
| JSON unix epoch (seconds, integer or fractional) | `"ts": 1705312800` or `1705312800.5` | `timestamp_seconds(try_variant_get(data, '$.ts', 'DOUBLE'))` |
| JSON unix epoch (milliseconds, long) | `"timestamp": 1705312800123` | `timestamp_millis(try_variant_get(data, '$.timestamp', 'BIGINT'))` |
| JSON unix epoch (microseconds, long) | `"timestamp": 1705312800123456` | `timestamp_micros(try_variant_get(data, '$.timestamp', 'BIGINT'))` |
| Syslog `MMM D YYYY HH:mm:ss` | `Jan  5 2024 12:00:00` | `TO_TIMESTAMP(REGEXP_EXTRACT(value, '(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+)', 1), 'MMM d yyyy HH:mm:ss')` |
| ISO 8601 in syslog | `2024-01-05T12:00:00` | `TO_TIMESTAMP(REGEXP_EXTRACT(value, '(\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2})', 1), 'yyyy-MM-dd''T''HH:mm:ss')` |
| CEF/RFC3164 syslog **(no year)** | `Jan 05 12:00:00` | ⚠ parses as year **1970** — you must derive the year. See the **Yearless Syslog (RFC3164, no year)** section below. |

**Avoid `from_unixtime(...)`** — it returns STRING, not TIMESTAMP. Use `timestamp_seconds`/`timestamp_millis`/`timestamp_micros` instead, which return TIMESTAMP directly.

**Avoid `TRY_TO_TIMESTAMP(BIGINT)`** — `TRY_TO_TIMESTAMP` only accepts STRING input. Use `timestamp_seconds(...)` for numeric epochs.

**COALESCE for multiple timestamp candidates** (when a source has schema variation):
```yaml
- COALESCE(
    timestamp_seconds(try_variant_get(data, '$.ContextTimeStamp', 'DOUBLE')),
    CAST(try_variant_get(data, '$.timestamp', 'STRING') AS TIMESTAMP),
    timestamp_millis(try_variant_get(data, '$.ts', 'BIGINT')),
    CURRENT_TIMESTAMP()
  ) as time
```

**Cisco IOS syslog** (complete bronze preTransform — 4 preset columns, engine adds 5):
```yaml
bronze:
  name: cisco_ios_bronze
  preTransform:
    -
      - CAST('cisco' AS STRING) AS source
      - CAST('ios' AS STRING) AS sourcetype
      - TO_TIMESTAMP(REGEXP_EXTRACT(value, '(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+)', 1), 'MMM d yyyy HH:mm:ss') as time
      - "value"
```

**Cloudflare Gateway DNS** (complete bronze preTransform — 4 preset columns, engine adds 5):
```yaml
bronze:
  name: cloudflare_gateway_dns_bronze
  loadAsSingleVariant: true
  preTransform:
    -
      - CAST('cloudflare' AS STRING) as source
      - CAST('gateway_dns' AS STRING) as sourcetype
      - CAST(try_variant_get(data, '$.Datetime', 'STRING') AS TIMESTAMP) as time
      - "data"
```

---

## Yearless Syslog (RFC3164, no year) — Derive the Year

Many network-device syslogs — **Cisco IOS, Catalyst, and SD-WAN**, and RFC3164 syslog
generally — stamp events as `MMM d HH:mm:ss` with **no year**. Three gotchas:

1. **No year → wrong year.** Parsing `MMM d HH:mm:ss` alone yields year **1970** (Spark
   defaults the missing year to the epoch). You must prepend a year before parsing.
2. **Space-padded day.** RFC3164 pads single-digit days with a space, so one stream mixes
   `Jun 12 …`, `Jun 1 …`, and `Jun  1 …` (double space). A fixed-format parser matches
   spaces literally and chokes on the padded variant.
3. **New-Year rollover.** Prepending the *file's* year is wrong at the boundary: an event
   logged `Dec 31 23:59` but written to a file on `Jan 1` would be stamped `Dec 31` of the
   **new** year — a year in the future. Correct it: a logged event cannot post-date the file
   that contains it, so if the file-year timestamp lands after the file's own mod time (plus
   a skew buffer), roll the year back one.

**Pattern — extract, normalize whitespace, prepend the year from
`_metadata.file_modification_time` with rollover correction, then parse:**

```yaml
bronze:
  name: cisco_sdwan_bronze
  clusterBy: [time]
  preTransform:
    -
      - CAST('cisco' AS STRING) AS source
      - CAST('sdwan' AS STRING) AS sourcetype
      - |
        CASE
          WHEN TRY_TO_TIMESTAMP(CONCAT(CAST(YEAR(_metadata.file_modification_time)     AS STRING), ' ', REGEXP_REPLACE(REGEXP_EXTRACT(value, '([A-Za-z]{3,}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2})', 1), '\\s+', ' ')), 'yyyy MMMM d HH:mm:ss')
               > _metadata.file_modification_time + INTERVAL 1 DAY
          THEN TRY_TO_TIMESTAMP(CONCAT(CAST(YEAR(_metadata.file_modification_time) - 1 AS STRING), ' ', REGEXP_REPLACE(REGEXP_EXTRACT(value, '([A-Za-z]{3,}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2})', 1), '\\s+', ' ')), 'yyyy MMMM d HH:mm:ss')
          ELSE TRY_TO_TIMESTAMP(CONCAT(CAST(YEAR(_metadata.file_modification_time)     AS STRING), ' ', REGEXP_REPLACE(REGEXP_EXTRACT(value, '([A-Za-z]{3,}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2})', 1), '\\s+', ' ')), 'yyyy MMMM d HH:mm:ss')
        END AS time
      - "value"
```

| Step | Expression | Handles |
|------|-----------|---------|
| Extract | `REGEXP_EXTRACT(value, '([A-Za-z]{3,}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2})', 1)` | Grabs the timestamp wherever it starts. `\\s+` absorbs single **and** padded-double spaces. Unanchored, so an optional leading priority tag (`<134>`) is skipped automatically. |
| Normalize | `REGEXP_REPLACE(..., '\\s+', ' ')` | Collapses the padded day to one space so a single format string parses every variant. |
| Year | `YEAR(_metadata.file_modification_time)` | Syslog has no year; the file's mod-time year is the standard proxy. `_metadata` is referenceable inside the pass-1 preTransform (it is the file-scan hidden column). |
| Rollover | `CASE WHEN ts(file_year) > file_modification_time + INTERVAL 1 DAY THEN ts(file_year − 1) ELSE ts(file_year) END` | Fixes the Dec-31-event / Jan-1-file boundary. The `+ INTERVAL 1 DAY` is a clock-skew buffer — the wrong-year gap is ~364 days, so 1 day catches every rollover without flipping legitimately-recent events. |
| Parse | `'yyyy MMMM d HH:mm:ss'` on `2026 June 1 12:12:12` | — |

**Month token — match it to the data (these cannot both be parsed by one token):**
- Full month name in the log (`June`) → **`MMMM`**
- Abbreviated (`Jun`) → **`MMM`**

Classic Cisco service-timestamp output is usually abbreviated (`Jun` → use `MMM`); some
SD-WAN builds emit the full name (`June` → use `MMMM`). Confirm against a raw sample.

**Combining with an in-line-year branch:** when a source *sometimes* carries a year (e.g.
Cisco IOS with `service timestamps ... year`), wrap the above in a `COALESCE` whose first
branch parses `MMM d yyyy HH:mm:ss` directly and whose second branch is this rollover CASE.
See `pipelines/examples/cisco/ios/preset.yaml` for the complete two-branch expression.

**Priority tag:** if you also want the RFC3164 priority, extract it independently in
silver — never anchor the timestamp on it, since it is inconsistent:
```yaml
- name: syslog_priority
  expr: NULLIF(REGEXP_EXTRACT(value, '^<(\\d+)>', 1), '')   # NULL when absent
```

**Residual limits** (both rare, neither solvable from a yearless line alone): the rollover
correction assumes files are written within ~a year of the event. It cannot recover events
buffered **more than a year** before the file lands, nor cases where the file's mod time was
reset by a later copy/rsync. If either is real in your environment, derive the year from a
date partition in `_metadata.file_path` instead (`REGEXP_EXTRACT` on the path).

> Contrast with **Cisco IOS carrying an in-line year** (the Cisco IOS example above): when
> the device runs `service timestamps ... year`, the line already contains
> `MMM d yyyy HH:mm:ss` — parse it directly with `'MMM d yyyy HH:mm:ss'` and skip the
> year-derivation entirely.

---

## Multi-Pass preTransform

`preTransform` is a **list of lists** — each inner list is one `selectExpr()` pass; the output feeds the next. Use when you need to explode an array before extracting timestamps, or reshape before silver.

**`_metadata` rule across passes:**
- Engine auto-injects `_metadata` into **Pass 1 only**.
- Add `"_metadata"` explicitly to **every subsequent pass** — a `selectExpr` drops any column not named, including `_metadata`.

---

### Pattern 1 — JSON file with top-level Records array (e.g. AWS CloudTrail)

Each JSON file is a wrapper object `{"Records": [...]}`. One file → N bronze rows, one per record.

```yaml
autoloader:
  format: json
  cloudFiles:
    schemaHints: "Records ARRAY<VARIANT>"

bronze:
  name: cloudtrail_bronze
  clusterBy: [time]
  preTransform:
    -                                        # Pass 1: explode wrapper → one row per record
      - explode(Records) as data
      # Engine auto-injects _metadata here — no need to declare it.
    -                                        # Pass 2: standard 4-column extraction
      - CAST('aws' AS STRING) AS source
      - CAST('cloudtrail' AS STRING) AS sourcetype
      - TRY_CAST(try_variant_get(data, '$.eventTime', 'STRING') AS TIMESTAMP) AS time
      - "data"
      - "_metadata"                          # explicit in Pass 2+ — engine only auto-injects into Pass 1
```

`cloudFiles.schemaHints: "Records ARRAY<VARIANT>"` is required so Auto Loader types the top-level field correctly before Pass 1 tries to explode it.

---

### Pattern 2 — Avro (Event Hubs) where Body contains a Records array

Some Azure Event Hubs Avro captures wrap multiple events in `Body → {"records": [...]}`. Two options:

**Option A — `bodyField` + 2-pass explode (recommended)**

Use `bodyField: Body` so the engine converts Body → `data VARIANT` before preTransform. Pass 1 then explodes the records array out of `data`; Pass 2 does standard extraction.

```yaml
autoloader:
  format: avro

bronze:
  name: azure_diag_bronze
  clusterBy: [time]
  bodyField: Body                            # engine: parse_json(CAST(Body AS STRING)) as data, before preTransform
  preTransform:
    -                                        # Pass 1: explode records array from data VARIANT
      - explode(try_variant_get(data, '$.records', 'ARRAY<VARIANT>')) as data
      # _metadata auto-injected here by engine (before preTransform).
    -                                        # Pass 2: standard 4-column extraction
      - CAST('azure' AS STRING) AS source
      - CAST('azure_diag' AS STRING) AS sourcetype
      - TRY_CAST(try_variant_get(data, '$.time', 'STRING') AS TIMESTAMP) AS time
      - "data"
      - "_metadata"                          # explicit in Pass 2+
```

**Option B — inline Body cast, no `bodyField` (when you don't need `data` before explode)**

Inlines the Body deserialization directly into the explode expression, collapsing what would be 3 passes into 2. Use when the only thing you need from Body is the records array — no other pre-explode access to `data` is needed.

```yaml
autoloader:
  format: avro

bronze:
  name: azure_diag_bronze
  clusterBy: [time]
  preTransform:
    -                                        # Pass 1: cast Body, parse JSON, explode records — all inline
      - explode(try_variant_get(parse_json(CAST(Body AS STRING)), '$.records', 'ARRAY<VARIANT>')) as data
      # _metadata auto-injected here.
    -                                        # Pass 2: standard 4-column extraction
      - CAST('azure' AS STRING) AS source
      - CAST('azure_diag' AS STRING) AS sourcetype
      - TRY_CAST(try_variant_get(data, '$.time', 'STRING') AS TIMESTAMP) AS time
      - "data"
      - "_metadata"                          # explicit in Pass 2+
```

> Option A is cleaner when multiple presets share the same Avro source and you want the `bodyField` convention consistently applied. Option B saves one engine step when the only use of Body is the explode.

---

### Pattern 3 — Single-pass with `bodyField` (no array, most Avro presets)

When each Avro message contains one event (not a records array), `bodyField` alone is sufficient — no multi-pass needed. The engine handles the Body → data conversion before the single preTransform pass.

```yaml
autoloader:
  format: avro

bronze:
  name: azure_activity_logs_bronze
  clusterBy: [time]
  bodyField: Body
  preTransform:
    -
      - CAST('azure' AS STRING) AS source
      - CAST('activity_logs' AS STRING) AS sourcetype
      - TRY_CAST(try_variant_get(data, '$.time', 'STRING') AS TIMESTAMP) AS time
      - "data"
```

---

Pair JSON array presets with `cloudFiles.schemaHints` when the top-level field is a typed array:
```yaml
autoloader:
  format: json
  cloudFiles:
    schemaHints: "Records ARRAY<VARIANT>"
```

---

## Lookup Joins (Bronze)

Bronze lookups are stream-static joins. They run **after** `preTransform` and before silver.
Bronze lookup columns are available in both silver and gold.

**Order of operations:** `preTransform` → `dsl_id` auto-generated → `lookups` → `postTransform` → `drop`

```yaml
bronze:
  name: firewall_logs_bronze
  preTransform:
    -
      - "*"
      - REGEXP_EXTRACT(value, 'src_ip=(\\S+)', 1) as src_ip
  lookups:
    - name: ip_geolocation
      source:
        type: table                   # table | csv | parquet | json | jsonl
        path: security.geoip.ip_lookup
      join:
        type: left                    # left | inner | right | full
        "on":                         # MUST quote 'on' in YAML
          - main.src_ip = lookup.ip_address
          # Multiple conditions are ANDed:
          # - main.source = lookup.source
          # Simple (same column name in both tables):
          # - src_ip
      select:                         # optional — limit which lookup columns to include
        - country_code
        - city
        - asn
      prefix: "geo_"                 # optional — prepended to lookup column names
      broadcast: true                # optional — for small lookups <2GB
  postTransform:
    - "*"
    - "named_struct('country', geo_country_code, 'city', geo_city) as src_geo_location"
  drop:
    - geo_country_code
    - geo_city
```

**File-based lookups:**
```yaml
source:
  type: csv
  path: /Volumes/security/lookups/geoip.csv
  format: csv
  options:
    header: "true"
    inferSchema: "true"
```

---

## dsl_id

`dsl_id` is auto-generated by the engine. It is **lexicographically sortable by event time** (uses the event `time` column, not processing time).

**Without `eventId` (default):**
```
lower(concat(hex(unix_micros(time)), lower(randstr(11))))
```
Random 11-char suffix — unique per row, not stable across reruns.

**With `bronze.eventId` (recommended when the source has a native event UID):**
```yaml
bronze:
  eventId: "try_variant_get(data, '$.uuid', 'STRING')"
```
```
lower(concat(hex(unix_micros(time)), substring(cast(xxhash64(<eventId>) as string), -11, 11)))
```
Deterministic suffix derived from the source event identifier — **stable across pipeline reruns**, enabling natural deduplication. Falls back to `randstr(11)` for a row whose event ID is NULL or empty (an explicit test in the engine: `xxhash64(NULL)` is 42, not NULL). The suffix is the last 11 digits of the hash (about 36 bits), so for silver `dedup` prefer keying on the event ID expression itself (`references/3-silver-patterns.md`).

Use `eventId` for sources that emit a native event UID (e.g. Okta `uuid`, GitHub event ID, Zeek `uid`).

---

## Common Bronze Anti-Patterns

| Anti-Pattern | Fix |
|--------------|-----|
| Declaring `date` in preTransform | Remove — engine auto-generates as `CAST(time AS DATE)` |
| Declaring `_metadata` in the **final** preTransform pass (single-pass) | Remove — engine auto-injects it after the final pass |
| Omitting `_metadata` from intermediate passes (multi-pass) | Add `"_metadata"` to Pass 2+ — engine only auto-injects into Pass 1; subsequent selectExpr passes drop it otherwise |
| Declaring `processed_time` in preTransform | Remove — engine auto-generates as `CURRENT_TIMESTAMP()` |
| Declaring `dsl_id` in preTransform | Remove — engine generates it automatically after preTransform |
| `loadAsSingleVariant: true` on text format | Remove — text always puts the line in `value` |
| `loadAsSingleVariant: true` alongside `bodyField` | Remove `loadAsSingleVariant` — it packs all Avro columns into VARIANT before preTransform, making the payload field inaccessible |
| Complex parsing in preTransform | Move regex/variant extraction to silver |
| Missing `"data"` or `"value"` in preTransform | Payload column will be dropped — always include it |
