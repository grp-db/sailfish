# Sailfish — Schema Guardrails (Record Contracts and Quarantine)

Landing zones without a data contract deliver the wrong things into a preset's path: another file
format, another log type, files with no extension. Bronze stores the payload as VARIANT (or a raw
`value` string), so **nothing fails** — the wrong rows flow through silver and pollute OCSF gold.

A **schema guardrail** is the preset's own contract, enforced on the bronze → silver hop:

```
landing zone ──► BRONZE   keeps everything, raw (the audit trail)
                   │
                   │  record contract (per preset, silver `filter`):
                   │  "does this row look like MY log type?"
                   ├── yes ──► <name>_silver ──► gold (OCSF)   only clean rows
                   └── no  ──► <name>_quarantine               rejects, kept whole, never reach gold
```

Reference preset: `pipelines/examples/aws/vpc_flowlogs/preset.yaml` (headerless/headered CSV feed
protected from CloudWatch JSON). The guardrails bundle (`bundles/guardrails`) discovers every
`*_quarantine` table automatically and alerts on any rows (view `guardrails_alert_quarantine`).

---

## Why the reader won't stop it

Parser modes (`PERMISSIVE`, `DROPMALFORMED`, `FAILFAST`) only react to text the parser **cannot**
make sense of. Both main readers are lenient enough to make *something* of almost any line, and
VARIANT has no schema to violate, so the wrong data is absorbed, mis-parsed, instead of rejected.

| Reader (Sailfish config) | Receives | Result | Evidence |
|---|---|---|---|
| JSON + `loadAsSingleVariant` | headerless CSV lines (`.csv` or no extension) | each line becomes its **leading value**: `2 123456789012 eni-… OK` → `data = 2`, rest discarded. Same in every mode, batch and Auto Loader stream; no failure, no NULL, no `_corrupt_record` | **verified** (serverless test) |
| JSON + `loadAsSingleVariant` | a file mixing JSON objects and other lines | objects parse normally; other lines as above (a bare `42` → `data = 42`) | **verified** |
| CSV + `loadAsSingleVariant`, headerless | JSON lines | each line split on the delimiter into `_c0 … _cN` junk (`_c0 = '{"owner":…'`); no failure | **observed** in production |
| CSV + `loadAsSingleVariant`, `header: "true"` | JSON file | the first JSON line becomes the "header": rows keyed by junk names, the real field names missing | expected |
| CSV, any | a file with a different delimiter | the line lands in fewer / more columns (`_c0` holds most of the line) | expected |
| `text` (`value`) | anything | every line is a valid string; nothing can fail | by design |
| Avro + `bodyField` | an Event Hubs body that is not JSON | the engine's `parse_json(CAST(Body AS STRING))` **raises** on invalid JSON, so the stream is more likely to **fail** than absorb it | expected (not yet tested) |
| Avro | a file that is not Avro | the Avro reader rejects non-Avro files, so the stream fails | expected (not yet tested) |

Also not tested: JSON-reader lines that start with letters (ALB `http …`, syslog `<134>…`), and
gzip files without a `.gz` extension (compression is detected from the extension). Assume they are
mis-parsed, not rejected.

**File extensions don't help.** The JSON reader read `.csv` and extension-less files alike, and the
CSV reader reads extension-less files. Only name globs (`pathGlobFilter`) filter by name, and only
when the wrong files are distinguishable by name.

**Conclusion:** Auto Loader cannot be the gatekeeper for format. The content contract in silver is.

---

## The pattern

```yaml
silver:
  transform:
    - name: <source>_<sourcetype>_silver
      clusterBy: [time]
      # RECORD CONTRACT — keep identical to the quarantine copy below.
      filter: >-
        coalesce(<contract>, false)
      fields: [...]
      utils:
        unreferencedColumns:
          preserve: true

    # QUARANTINE — every row failing the contract, kept whole; nothing here reaches gold.
    - name: <source>_<sourcetype>_quarantine
      clusterBy: [time]
      filter: >-
        NOT coalesce(<contract>, false)
      utils:
        unreferencedColumns:
          preserve: true
```

**Rules**
1. **`coalesce(<contract>, false)` in both copies.** A contract that evaluates to NULL (any
   comparison on a missing key) fails both `contract` and `NOT contract`, so the row would vanish
   from silver *and* quarantine. Keep the two copies textually identical and say so in a comment;
   `vault/validate_preset.py` fails the preset when they differ.
2. **Judge content, never names.** `filter` runs on the bronze columns (`data` / `value`) before
   `fields`, so test the payload itself. Files often have no extension.
3. **Identify positively.** Require what *every* genuine record of this log type has (keys, value
   shapes). You cannot enumerate every kind of junk upstream will send.
4. **Never just `data IS NOT NULL`.** A CSV line read as JSON is `data = 2` — not NULL. For JSON,
   require the log type's keys; for CSV, require values in the right positions.
5. **No `fields` in quarantine.** `preserve: true` keeps `data` / `value`, `_metadata` (file path),
   `time`, `source`, `sourcetype`, `dsl_id` — everything needed to triage.
6. **Strict enough to separate, loose enough to survive versions.** Require the 2–4 fields that
   define the log type, not every optional field; vendors add fields over time.
7. **Contract changes are preset changes.** Bump `metadata.log_version` and add a changelog line.

---

## Contracts by format

### JSON / JSONL (`loadAsSingleVariant: true` → `data VARIANT`)

Wrong input looks like: a **scalar** (`data = 2` from a CSV line), an object with **another log
type's keys** (a CloudWatch envelope in a CloudTrail path), or an object missing the identifying keys.

Contract: the identifying keys are present (and, where useful, have the expected value).

```yaml
filter: >-
  coalesce(
    try_variant_get(data, '$.eventVersion', 'STRING') IS NOT NULL
    AND try_variant_get(data, '$.eventSource', 'STRING') IS NOT NULL
    AND try_variant_get(data, '$.eventName',  'STRING') IS NOT NULL, false)
```

Requiring keys already rejects scalars and arrays (they have no keys). To reject non-objects
explicitly as well, `schema_of_variant(data) LIKE 'OBJECT%'` works, but it walks the whole record —
the key checks are cheaper and sufficient.

| Log type | Identifying keys |
|---|---|
| AWS CloudTrail (per exploded record) | `eventVersion`, `eventSource`, `eventName` |
| CloudWatch Logs subscription envelope | `logEvents`, `messageType`, `logGroup` |
| Okta System Log | `eventType`, `uuid`, `published` |
| GitHub audit log | `action`, `@timestamp` (key with `@`: `$['@timestamp']`) |
| Zeek (JSON) | `ts` plus the log's own keys: `conn` → `uid`, `id.orig_h` (via `$['id.orig_h']`). Not every Zeek log has `uid` (`dhcp` uses `uids`; `x509`, `known_*`, `software` have none), so pick keys per log |
| Cloudflare Gateway DNS | `QueryName`, `Datetime` |
| Azure / Entra (Event Hub body records) | `category`, `operationName`, `time` |

Multi-pass presets (e.g. CloudTrail explodes `Records[]` in bronze): write the contract on the
**exploded** record, and remember a file whose shape doesn't match the explode (no `Records`)
produces **zero bronze rows**, so it never reaches quarantine either. Only bronze volume per feed
(or the landing zone's own delivery monitoring) shows that.

### CSV with header (`header: "true"`, `loadAsSingleVariant: true` → `data` keyed by header names)

Wrong input looks like: rows keyed by junk "header" names (another format's first line became the
header), or the expected names missing.

Contract: the identifying column names are present.

```yaml
filter: >-
  coalesce(
    try_variant_get(data, '$.srcaddr', 'STRING') IS NOT NULL
    AND try_variant_get(data, '$.dstaddr', 'STRING') IS NOT NULL
    AND try_variant_get(data, '$.action', 'STRING') IS NOT NULL, false)
```

### CSV without header (`header: "false"`, `loadAsSingleVariant: true` → positional `_c0 … _cN`)

Wrong input looks like: a JSON line split into `_c0 = '{"…'`, a stray header line
(`_c0 = 'version'`), another delimiter (most of the line in `_c0`), another log type with a
different field count or order.

Contract: values in key positions match their expected shape, and (for fixed formats) the field
count is right.

```yaml
# AWS VPC Flow Logs v2 (14 fields, space-delimited)
filter: >-
  coalesce(
    try_variant_get(data, "$['_c0']", 'STRING') RLIKE '^[0-9]+$'             -- version
    AND try_variant_get(data, "$['_c1']", 'STRING') RLIKE '^([0-9]{12}|-)$'  -- account-id
    AND try_variant_get(data, "$['_c13']", 'STRING') IS NOT NULL             -- 14th field exists
    AND try_variant_get(data, "$['_c14']", 'STRING') IS NULL, false)         -- ... and no 15th
```

Drop the last line for formats that append fields over time (AWS ALB appends at the end; older
lines just have fewer fields). Positional value checks (`RLIKE` on a known field) are what catch a
delimiter change: the field you test no longer holds the value you expect.

When one preset reads **both** headered and headerless feeds into one bronze (the VPC example),
test both shapes: `COALESCE(try_variant_get(data, '$.version', 'STRING'), try_variant_get(data, "$['_c0']", 'STRING'))`.

### CSV with typed columns (no `loadAsSingleVariant`)

The reader enforces a schema, so values that don't fit land in `_rescued_data` (or NULL columns)
instead of failing. Contract: the identifying columns are non-NULL **and** `_rescued_data IS NULL`.

### Avro (`format: avro` + `bodyField` → `data` = parsed JSON body)

Event Hubs Capture files carry a typed envelope (`SequenceNumber`, `EnqueuedTimeUtc`, `Properties`,
`Body`, …); the engine parses `Body` into `data`. Non-Avro files fail the reader, and a non-JSON
body is expected to fail `parse_json` — so Avro tends to **fail loudly** rather than absorb. The
pollution that does get through is **valid JSON of the wrong log type** (several diagnostic
categories routed to one Event Hub). Contract: the body's identifying keys, usually including the
discriminator.

```yaml
# Azure Activity Log via Event Hubs (body records): all eight Activity Log categories. Routing a subset
# to gold is the gold filter's job; the contract only decides "is this an Activity Log record".
filter: >-
  coalesce(
    try_variant_get(data, '$.category', 'STRING') IN ('Administrative', 'ServiceHealth', 'ResourceHealth',
        'Alert', 'Autoscale', 'Recommendation', 'Security', 'Policy')
    AND try_variant_get(data, '$.operationName', 'STRING') IS NOT NULL, false)
```

If a stream does fail on a malformed body, the record never reaches bronze; fix or remove the
offending capture file (see `docs/sailfish_features/checkpoint-management.md`).

### Text / syslog (`format: text` → `value STRING`)

Every line is valid text, so the contract is a pattern on `value`. Wrong input looks like: JSON
lines, another device's syslog, multi-line continuations (stack traces), blank lines.

```yaml
# RFC 5424 syslog
filter: >-
  coalesce(value RLIKE '^<[0-9]{1,3}>1 ', false)

# RFC 3164 syslog: <PRI>Mmm dd hh:mm:ss host ...
filter: >-
  coalesce(value RLIKE '^<[0-9]{1,3}>[A-Z][a-z]{2} [ 0-9][0-9] [0-9]{2}:[0-9]{2}:[0-9]{2} ', false)

# Cisco IOS: the %FACILITY-SEVERITY-MNEMONIC: tag anywhere in the line
filter: >-
  coalesce(value RLIKE '%[A-Z0-9_]+-[0-7]-[A-Z0-9_]+:', false)

# CEF (often after a syslog header)
filter: >-
  coalesce(value RLIKE 'CEF:[0-9]+\\|', false)
```

Keep regexes in `>-` / `|` blocks with double backslashes (see Critical Rules). Anchor on the part
that identifies the *source*, not just "is syslog" — several devices often share one syslog feed.

---

## Sorting a mixed feed ("assorted candy")

When one landing path legitimately carries several log types **in the same file format**, give each
type its own contract and silver transform (each feeding its own gold), resolve overlaps explicitly
(first match wins), and quarantine whatever matches none:

```yaml
silver:
  transform:
    - name: feed_type_a_silver
      clusterBy: [time]
      filter: coalesce(<contract_a>, false)
      fields: [...]
      utils: { unreferencedColumns: { preserve: true } }
    - name: feed_type_b_silver
      clusterBy: [time]
      filter: coalesce(<contract_b>, false) AND NOT coalesce(<contract_a>, false)
      fields: [...]
      utils: { unreferencedColumns: { preserve: true } }
    - name: feed_quarantine             # no fields: the whole bronze row is kept
      clusterBy: [time]
      filter: NOT coalesce(<contract_a>, false) AND NOT coalesce(<contract_b>, false)
      utils: { unreferencedColumns: { preserve: true } }
```

Without `preserve: true` a transform with no `fields` keeps only `dsl_id`, so the quarantine would hold
nothing to triage and the guardrails alert wouldn't find it. `vault/validate_preset.py` checks that the
quarantine's contracts match the transforms' exactly.

Typical discriminators: CloudWatch `logGroup`; Azure `category`; Cribl `sourcetype`; syslog program
or vendor tag. For many types, compare against a list (`IN (...)`) rather than chaining dozens of
contracts.

## Mixed file formats in one path

Different formats (CSV + JSON) can't be sorted in silver: the bronze reader is fixed per input, and
it mis-parses the other format (see the table above). The contract still **protects** silver and gold —
mis-parsed rows fail it and land in quarantine. To actually **parse** both formats:
- **Best:** fix upstream — one landing prefix per source × format × delivery method
  (`docs/best-practices.md`, 1.4).
- **Name-distinguishable:** a `pathGlobFilter` per preset on the same path.
- **Content-only:** read the path as `format: text` and classify each line in bronze, or point a
  second preset (with the matching reader) at the same path; each keeps only its own records via its
  contract. Note a JSON reader turns CSV lines into scalars — the other preset must own those files.

---

## Operating the quarantine

**Alert.** Deploy `bundles/guardrails` once per workspace: an hourly job finds every `*_quarantine`
table (via `system.information_schema`; no per-table work) and recreates views in the ops schema,
and one SQL alert fires on any quarantined row in the last `lookback_hours` (default 24). The email
lists rows per table / feed / content kind (e.g. `json_in_csv`, `variant_scalar`) with a sample file.
Triage from `<ops>.guardrails_quarantine_recent`. A one-off check for a single table:

```sql
SELECT count(*) FROM <silver>.<name>_quarantine
WHERE processed_time >= current_timestamp() - INTERVAL 1 HOUR
```

**Triage.** Group by source file to see what was sent and when:

```sql
SELECT _metadata.file_path,
       count(*)                              AS rows,
       min(processed_time)                   AS first_seen,
       any_value(substr(to_json(data), 1, 200)) AS sample   -- text presets: substr(value, 1, 200)
FROM <silver>.<name>_quarantine
WHERE processed_time >= current_timestamp() - INTERVAL 1 DAY
GROUP BY 1
ORDER BY rows DESC;
```

**Replay from the files, not the rows.** A reader may have mis-parsed the record before it was
quarantined (a CSV line read as JSON is just `2`), so the quarantine row is evidence, not a source.
Move or copy the listed files to the landing prefix of the preset that owns that format / log type,
then fix the delivery upstream.

**Retention.** Quarantine is a normal silver table; nothing downstream reads it except the guardrails
views (which only look back `lookback_hours`). Delete triaged rows older than your retention window, e.g.
`DELETE FROM <silver>.<name>_quarantine WHERE processed_time < current_timestamp() - INTERVAL 30 DAYS`.

---

## Checklist (per preset fed by a path you don't control)

- [ ] Contract identifies the log type positively from content (keys for JSON / headered CSV,
      positional values + field count for headerless CSV, a pattern for text).
- [ ] Never only `data IS NOT NULL`.
- [ ] `coalesce(<contract>, false)` in the silver filter and `NOT coalesce(<contract>, false)` in
      `<name>_quarantine`; the two copies identical.
- [ ] Quarantine has no `fields`, `preserve: true`, `clusterBy: [time]`.
- [ ] Tested in `preset_explorer` with a real sample **and** a deliberately wrong one (another
      format, another log type) — the wrong one must land in quarantine, not silver.
- [ ] `metadata.log_version` bumped; changelog line added.
- [ ] Quarantine alert deployed (`bundles/guardrails`); the new table shows `has_quarantine = true`
      in `<ops>.guardrails_contract_coverage` after the job's next run.
