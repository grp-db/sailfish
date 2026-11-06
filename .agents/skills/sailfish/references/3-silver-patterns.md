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

Bronze stores the raw payload as VARIANT, so it **absorbs anything**: a CSV feed that starts
receiving JSON, a second log type dropped into the same landing path, files with no extension.
Nothing fails; bad rows just flow into silver and pollute gold. Without an upstream data contract,
the preset must carry its own:

1. **Contract** — a silver `filter` that positively identifies a valid record of *this* log type
   from its content (never from the file name or extension).
2. **Quarantine** — a second silver transform with `NOT (contract)` and `preserve: true` that keeps
   every failing row whole (`data`/`value`, `_metadata`, `time`, …) in `<name>_quarantine`. Nothing
   in it reaches gold. Alert on any rows (the drift monitor picks up `*_quarantine` tables
   automatically).

```yaml
silver:
  transform:
    - name: aws_vpc_flowlogs_silver
      clusterBy: [time]
      filter: >-
        coalesce(<contract>, false)
      fields: [...]
      utils: { unreferencedColumns: { preserve: true } }

    - name: aws_vpc_flowlogs_quarantine        # no fields: the whole bronze row is kept
      clusterBy: [time]
      filter: >-
        NOT coalesce(<contract>, false)
      utils: { unreferencedColumns: { preserve: true } }
```

**Rules**
- **Wrap the contract in `coalesce(…, false)` in both copies.** A contract that evaluates to NULL
  (e.g. `RLIKE` on a missing key) fails both `contract` and `NOT contract`, so the row would vanish
  from silver *and* quarantine. Keep the two copies identical (comment that they must match).
- **Judge content, not names.** Landing files often have no extension, and one path can carry
  several formats. `filter` runs on the bronze columns, before `fields`, so test `data` / `value`.
- **Identify positively, from fields unique to the log type.** "Has the fields this log type always
  has", not "doesn't look like X" — you can't enumerate every kind of junk upstream will send.

| Log type | Contract sketch |
|---|---|
| VPC flow, CSV (`_c0` / `$.version`) | version numeric (see `pipelines/examples/aws/vpc_flowlogs/preset.yaml`) |
| CloudWatch Logs subscription envelope | `logEvents` and `messageType` present |
| CloudTrail | `eventVersion`, `eventSource`, `eventName` present |
| Okta System Log | `eventType`, `uuid`, `published` present |
| Syslog text (`value`) | `value RLIKE '^<[0-9]{1,3}>'` (PRI header) |

**Sorting a mixed feed ("assorted candy").** When one landing path legitimately carries several log
types *in the same file format*, give each type its own contract and silver transform, each feeding
its own gold, and quarantine whatever matches none of them:

```yaml
    - name: feed_type_a_silver
      filter: coalesce(<contract_a>, false)
    - name: feed_type_b_silver
      filter: coalesce(<contract_b>, false) AND NOT coalesce(<contract_a>, false)   # first match wins
    - name: feed_quarantine
      filter: NOT coalesce(<contract_a>, false) AND NOT coalesce(<contract_b>, false)
```

**Mixed file formats in one path** (CSV and JSON) can't be fully sorted in silver. The bronze reader
is chosen per input path, and a CSV reader mangles JSON lines (and vice versa). The contract still
**protects** silver and gold, because mis-read rows fail it and land in quarantine. To actually
*parse* both formats, either read the path as `format: text` and classify each line in bronze, or
have a second preset (with the matching reader) read the same path, each keeping only its own
records via its contract. Fixing it upstream (one landing prefix per source × format × delivery
method) is better still; see the landing-zone checklist in `docs/best-practices.md`.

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
