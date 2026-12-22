# Sailfish — Silver Layer Patterns

Deep reference for silver field extraction, type handling, and routing.

---

## Field Specification Types

| Type | Syntax | When to Use |
|------|--------|-------------|
| `expr` | `expr: <Spark SQL>` | Any computation, extraction, casting |
| `from` | `from: <column>` | Copy a column as-is (no transformation) |
| `literal` | `literal: <value>` | Static constant value |

---

## JSON / VARIANT Extraction

Use `try_variant_get` for safe extraction from the `data` VARIANT column.
**Never use `data:field::TYPE` for numeric/boolean/timestamp** — it throws on type mismatch.
`data:field::STRING` is safe (everything can be cast to string) but `try_variant_get` is preferred for consistency.

### Discovering every field (exhaustive)

Sampling raw files or `LIMIT N` rows misses rarely-populated keys — those fields then never get
extracted into silver. **When a live bronze/landing table is reachable** (via
`databricks experimental aitools tools query`, a notebook, or the preset agent), enumerate the
FULL keyset with `schema_of_variant_agg`, which merges the VARIANT schema across *all* rows:

```sql
SELECT schema_of_variant_agg(data) FROM <catalog>.<schema>.<bronze_table>
```

It returns a `STRUCT<...>` of every key and its inferred type — use that as the definitive field
list when authoring silver, then extract each key with `try_variant_get` per the rules below.
(The notebook agent in `notebooks/agent/preset_agent.py` runs this automatically during
introspection; the technique is here for when you author against a live table directly.)

**Naming rules:**
- **Top-level keys**: `name:` must exactly match the JSON key — preserve case, do not rename or snake_case.
- **Nested paths**: join each path segment with `_`, preserving each segment's original casing. E.g., `$.client.ipAddress` → `client_ipAddress`, `$.client.userAgent.rawUserAgent` → `client_userAgent_rawUserAgent`.
- **Derived fields** (computed from array filters with no direct key): combine the container context and the accessed field, e.g., `target_user_alternateId`, `target_group_displayName`.

Gold handles all renaming to OCSF field paths. Using source-faithful names in silver keeps the extraction self-documenting and gold mappings self-evident.

```yaml
# Top-level key — name matches JSON key exactly
- name: QueryName
  expr: try_variant_get(data, '$.QueryName', 'STRING')

# Nested path — join segments with _, preserve casing
- name: client_ipAddress
  expr: try_variant_get(data, '$.client.ipAddress', 'STRING')

- name: client_userAgent_rawUserAgent
  expr: try_variant_get(data, '$.client.userAgent.rawUserAgent', 'STRING')

- name: authenticationContext_externalSessionId
  expr: try_variant_get(data, '$.authenticationContext.externalSessionId', 'STRING')

# Integer — MUST use try_variant_get or TRY_CAST
- name: SrcPort
  expr: TRY_CAST(try_variant_get(data, '$.SrcPort', 'STRING') AS INT)
# OR
- name: SrcPort
  expr: try_variant_get(data, '$.SrcPort', 'INT')

# Boolean
- name: IsResponseCached
  expr: TRY_CAST(try_variant_get(data, '$.IsResponseCached', 'STRING') AS BOOLEAN)

# Long / BigInt
- name: BytesSent
  expr: TRY_CAST(try_variant_get(data, '$.BytesSent', 'STRING') AS BIGINT)

# ARRAY of strings
- name: ResolvedIPs
  expr: try_variant_get(data, '$.ResolvedIPs', 'ARRAY<STRING>')

# ARRAY of ints
- name: CategoryIDs
  expr: try_variant_get(data, '$.CategoryIDs', 'ARRAY<INT>')

# Nested JSON string → parse as ARRAY<MAP>
- name: RData
  expr: from_json(try_variant_get(data, '$.RData', 'STRING'), 'ARRAY<MAP<STRING,STRING>>')

# Keys with literal dots in the name (e.g. Zeek `"id.orig_h"`) — use JSONPath
# bracket notation `$['key.with.dots']` to access them. Works in both the
# engine (VARIANT) and explorer (rewritten to get_json_object on STRING).
- name: id_origin_host
  expr: |
    try_variant_get(data, "$['id.orig_h']", 'STRING')
```

---

## Text / Syslog REGEXP_EXTRACT

Extract fields from the `value` STRING column using Spark SQL `REGEXP_EXTRACT`.

**Naming rule: choose descriptive snake_case names that reflect what the regex captures.** There is no source key to preserve — name fields by their semantic meaning (e.g. `src_ip`, `facility`, `mnemonic`, `severity`).

```yaml
# Single capture group
- name: severity
  expr: REGEXP_EXTRACT(value, 'severity=(\\S+)', 1)

# Cisco IOS syslog format: seq# timestamp %FACILITY-SEV-MNEMONIC: message
- name: seq_no
  expr: REGEXP_EXTRACT(value, '^(\\d+):\\s+(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+):\\s+%(\\w+)-(\\d+)-(\\w+):\\s(.+)$', 1)
- name: facility
  expr: REGEXP_EXTRACT(value, '^(\\d+):\\s+(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+):\\s+%(\\w+)-(\\d+)-(\\w+):\\s(.+)$', 3)
- name: sev_num
  expr: REGEXP_EXTRACT(value, '^(\\d+):\\s+(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+):\\s+%(\\w+)-(\\d+)-(\\w+):\\s(.+)$', 4)
- name: mnemonic
  expr: REGEXP_EXTRACT(value, '^(\\d+):\\s+(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+):\\s+%(\\w+)-(\\d+)-(\\w+):\\s(.+)$', 5)
- name: description
  expr: REGEXP_EXTRACT(value, '^(\\d+):\\s+(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+):\\s+%(\\w+)-(\\d+)-(\\w+):\\s(.+)$', 6)

# IP address
- name: src_ip
  expr: REGEXP_EXTRACT(value, 'src_ip=(\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3})', 1)

# Optional field (with NULLIF to convert empty match to NULL)
- name: host_name
  expr: NULLIF(REGEXP_EXTRACT(value, 'hostname=(\\S+)', 1), '')
```

---

## REGEXP_EXTRACT Gotchas

### Double Backslashes in YAML

Spark SQL `REGEXP_EXTRACT` uses Java regex. YAML must escape backslashes. The rule:

| YAML context | Write | Spark SQL sees | Regex interprets |
|---|---|---|---|
| Unquoted string | `\\d` | `\\d` | `\d` (digit) ✓ |
| `\|` block scalar | `\\d` | `\\d` | `\d` (digit) ✓ |
| Double-quoted `"..."` | `\\\\d` | `\\d` | `\d` (digit) ✓ |

**Use unquoted YAML or `|` block scalars for all regex patterns.** Avoid double-quoted strings for regex — the quadruple-backslash requirement is error-prone.

```yaml
# GOOD — unquoted string
- name: src_ip
  expr: REGEXP_EXTRACT(value, 'src=(\\d+\\.\\d+\\.\\d+\\.\\d+)', 1)

# GOOD — block scalar (for complex or multi-line regex)
- name: src_ip
  expr: |
    REGEXP_EXTRACT(value, 'src=(\\d+\\.\\d+\\.\\d+\\.\\d+)', 1)

# BAD — double-quoted requires 4 backslashes
- name: src_ip
  expr: "REGEXP_EXTRACT(value, 'src=(\\\\d+\\\\.\\\\d+\\\\.\\\\d+\\\\.\\\\d+)', 1)"
```

The same applies to `filter:` expressions containing `RLIKE`:
```yaml
# GOOD
filter: mnemonic RLIKE '^(LOGIN|LOGOUT)$'
filter: value RLIKE 'org\\.(add_member|remove_member)'

# BAD — double-quoted
filter: "mnemonic RLIKE 'org\\.(add_member)'"  # dot unescaped
```

### REGEXP_EXTRACT Returns Empty String on No Match

`REGEXP_EXTRACT` returns `""` (not NULL) when the pattern doesn't match. This breaks `COALESCE`:

```yaml
# BAD — COALESCE stops at "" (non-null) even though pattern didn't match
expr: COALESCE(REGEXP_EXTRACT(value, 'pattern1=(\\S+)', 1), REGEXP_EXTRACT(value, 'pattern2=(\\S+)', 1))

# GOOD — NULLIF converts "" to NULL, COALESCE tries the next pattern
expr: COALESCE(
    NULLIF(REGEXP_EXTRACT(value, 'pattern1=(\\S+)', 1), ''),
    NULLIF(REGEXP_EXTRACT(value, 'pattern2=(\\S+)', 1), ''))
```

---

## TRY_CAST vs CAST

| Use | When |
|-----|------|
| `TRY_CAST(expr AS type)` | String → numeric, boolean, timestamp (returns NULL on failure) |
| `CAST(literal AS type)` | Literal values like `CAST(6 AS INT)` — always safe |
| `CAST(int_col AS STRING)` | Integer/numeric → string — always safe |

```yaml
# GOOD — string from regex to INT (might be empty/invalid)
- name: src_port
  expr: TRY_CAST(REGEXP_EXTRACT(value, 'port=(\\d+)', 1) AS INT)

# GOOD — JSON string field to INT
- name: count
  expr: TRY_CAST(try_variant_get(data, '$.Count', 'STRING') AS INT)

# GOOD — literal to typed value
- name: category_uid
  expr: CAST(4 AS INT)

# BAD — CAST on untrusted string input (throws on malformed data)
- name: src_port
  expr: CAST(REGEXP_EXTRACT(value, 'port=(\\d+)', 1) AS INT)
```

---

## Multiple Silver Transforms

When a source contains heterogeneous event types that map to different OCSF classes, use
`filter` to route events to separate silver tables. Each silver table feeds a different gold table.

```yaml
silver:
  transform:
    - name: cisco_ios_auth
      filter: (facility IN ('AAA', 'SEC_LOGIN') AND mnemonic LIKE 'LOGIN%') OR (facility = 'SYS' AND mnemonic = 'LOGOUT')
      fields:
        - name: user_name
          expr: REGEXP_EXTRACT(description, 'user:\\s*(\\w+)', 1)
        # ... auth-specific fields

    - name: cisco_ios_network
      filter: facility IN ('LINK', 'LINEPROTO', 'ETHCNTR')
      fields:
        - name: interface_name
          expr: REGEXP_EXTRACT(description, 'Interface\\s+([^,]+)', 1)
        # ... network-specific fields

    - name: cisco_ios_process
      filter: facility IN ('SYS', 'CPU', 'MEM', 'ENV')
      fields:
        # ... process-specific fields
```

Alternatively, a single silver table can feed multiple gold tables — apply `filter` at the gold
level instead:
```yaml
gold:
  - name: authentication
    input: cisco_ios_silver
    filter: (facility IN ('AAA', 'SEC_LOGIN') AND mnemonic LIKE 'LOGIN%') OR (facility = 'SYS' AND mnemonic = 'LOGOUT')
    fields: [...]
  - name: network_activity
    input: cisco_ios_silver
    filter: facility IN ('LINK', 'LINEPROTO')
    fields: [...]
```

**When to use multiple silver tables**: when different event types have very different field sets
(avoids NULL-heavy rows). When to filter at gold: when the silver extraction is the same for all
event types and you just need different OCSF classifications.

---

## Record Contracts and Quarantine (mixed deliveries)

Feeds you don't control get other formats and log types delivered into the same path, and VARIANT
bronze absorbs them silently (a CSV line read by the JSON reader becomes `data = 2`, in every parser
mode). Every such preset needs a **record contract** in the main silver `filter`
(`coalesce(<contract>, false)`) and a quarantine transform (`quarantine: true` +
`NOT coalesce(<contract>, false)`, nothing else) whose rows go to the one shared quarantine table
(default `sailfish.data_ops.quarantine`). For JSON the contract requires the log type's keys, never
just `data IS NOT NULL`.

Full pattern, verified reader behavior, ready-to-paste contracts per format (JSON, CSV with/without
header, Avro, text/syslog), sorting a mixed feed, and operating the quarantine:
**[10-schema-guardrails.md](10-schema-guardrails.md)**.

---

## Bronze to Silver De-duplication (`dedup`)

Cloud delivery is at-least-once: the same file or event can land in bronze twice. A silver transform's
optional `dedup` block drops a row whose key was already seen within `within` of **bronze ingest
time** (`processed_time`). It runs after the transform's lookups and `filter` (so a copy that fails the
record contract can't claim a valid copy's key), before `fields`. Across micro-batches the first copy
read wins; within one micro-batch the survivor is unspecified.

```yaml
silver:
  transform:
    - name: okta_system_log_silver
      clusterBy: [time]
      dedup:
        key: try_variant_get(data, '$.uuid', 'STRING')   # SQL on bronze/lookup columns, or a list
        within: 24 hours                                 # '<N> second|minute|hour|day|week[s]', N >= 1
```

**Choose the key — there is no default.** The key claims "two rows with this value are the same
event"; a wrong claim silently drops distinct events.

| Source | `key` |
|--------|-------|
| Has a native event UID | the UID expression, usually the same as `bronze.eventId` |
| No UID, text: only if a byte-identical repeat is always a redelivery | `sha2(value, 256)` |
| No UID, JSON: same condition | `sha2(to_json(data), 256)` (VARIANT stores object keys sorted, so key order doesn't matter) |
| No UID and byte-identical events are legitimate (e.g. syslog repeating a line within a second) | leave `dedup` off |

- **A NULL or empty key never matches**: such rows are always kept. The key can't be VARIANT or MAP
  (give it a type: `try_variant_get(..., 'STRING')`).
- **Prefer the UID over `dsl_id`.** `dsl_id` is `time` plus an 11-digit hash suffix (about 36 bits), so
  same-`time` events can collide, and a bronze `time` that falls back to `CURRENT_TIMESTAMP()` gives each
  copy a different `dsl_id`. Without `bronze.eventId`, `dsl_id` is random and de-dups nothing; the
  validator rejects a key using it.
- Use `sha2`, not `xxhash64`: a 64-bit hash can collide across billions of rows, and a collision drops
  a real event. Several key expressions are compared column by column, never hashed together.
- **Why `processed_time`, not event `time`:** a watermark on event time drops late-arriving events as
  "too late". On ingest time an event's age doesn't matter. But a row ingested more than `within`
  behind rows already read is dropped as late: the engine replays history in ingest order
  (`withEventTimeOrder`), and `within` must exceed the longest bronze batch (hours, not minutes).
- **A key is remembered for at least `within`**, about 2× `within` of ingest time in practice, and longer
  on a quiet feed; size state for that. A copy arriving later passes through. With a stable `dsl_id`
  (`bronze.eventId` set), the downstream insert-only `MERGE` on `dsl_id` ("Identity & de-duplication" in
  `docs/best-practices.md`) catches those; a payload-hash key has no stable id to merge on.
- Dropped rows stay in bronze. Not allowed on a `quarantine: true` transform (the quarantine keeps every
  copy, so a redelivered reject is counted once per copy).
- **Adding `dedup` to a running silver table** (or removing it, or changing `key`) adds a stateful
  operator, which Spark doesn't support on an existing checkpoint: bump `metadata.log_version` and full
  refresh silver, then validate and delete the old version from gold
  (`docs/sailfish_features/checkpoint-management.md`, "Turning On Bronze to Silver Dedup"). A new preset
  needs nothing.

Full feature guide: `docs/sailfish_features/deduplication.md`.

---

## Preserving Unreferenced Columns

```yaml
utils:
  unreferencedColumns:
    preserve: true          # all non-extracted columns pass through (recommended)
```

**Standard pattern**: just `preserve: true` with no `omitColumns`. Keep `_metadata`, `data`/`value`, `processed_time`, `dsl_id`, `source`, `sourcetype`, `time`, `date` flowing through to gold — gold's `raw_data` field references `data`/`value` directly, and downstream debugging often needs `_metadata.file_path`.

`omitColumns` is rarely useful and accepts *bronze column names only* (e.g. `_metadata`, `data`), not VARIANT path expressions. To exclude a sub-path of `data`, project only the fields you need into silver explicitly rather than omitting at the silver step.

With `preserve: true`, any column not explicitly listed in `fields` is passed through as-is.
These preserved columns are available in gold for `raw_data` and `unmapped` expressions.

Without this, only fields explicitly listed in `fields` appear in the silver table.

---

## Silver Lookup Joins

Silver lookups are useful when the enrichment key is only available after silver parsing.
Silver lookup columns are available in gold.

```yaml
silver:
  transform:
    - name: auth_logs_silver
      lookups:
        - name: user_directory
          source:
            type: csv
            path: /Volumes/security/lookups/employees.csv
            format: csv
            options:
              header: "true"
          join:
            type: left
            "on":
              - main.username = lookup.email
          select: [department, manager]
          prefix: "dir_"
          broadcast: true
      fields:
        - name: user_dept
          from: dir_department
```
