---
name: sailfish
description: >
  Develop, modify, and improve Sailfish data ingestion presets — YAML-based
  declarative ETL pipelines that transform raw security logs through Bronze/Silver/Gold layers into
  OCSF-normalized tables. Use when working with `preset.yaml` files, adding gold tables, mapping
  events to OCSF classes, adding lookup joins, creating new data sources, or modifying any file
  under `pipelines/`. Also use when the user mentions presets, data ingestion, OCSF mapping, gold
  tables, silver transforms, bronze layer, `preset.yaml`, Sailfish, or DSL Lite.
---

# Sailfish Preset Development (a.k.a. DSL Lite)

## What Is a Preset

A preset is a declarative YAML ETL recipe that defines how raw security logs are ingested and
normalized through three medallion layers into OCSF-compliant tables. Presets live under one of
two collections:

```
pipelines/examples/<source>/<source_type>/preset.yaml   ← reference presets shipped with the repo (public)
pipelines/customers/<source>/<source_type>/preset.yaml  ← customer-private
```

For example:
- `pipelines/examples/cloudflare/gateway_dns/preset.yaml` (public reference)
- `pipelines/customers/okta/system_log/preset.yaml` (customer-private)

The matching bundle lives at `bundles/<collection>/.../<source>/<source_type>/`,
and its `collection` variable in `databricks.yml` controls which `pipelines/`
subfolder is wired up at deploy time.

The DSL engine reads this YAML and drives Spark Structured Streaming (SSS) or Spark Declarative
Pipelines (SDP) — no Python changes required.

---

## Information Sources (consult in this order)

1. **Existing presets** in `pipelines/` — study similar data sources for patterns
2. **Sample data** in `raw_logs/<source>/<source_type>/` — understand the raw format
3. **OCSF templates** in `ocsf/` — ready-made field lists for all 25 event classes, plus `base_event` (class_uid 0, the catch-all for non-OCSF data)
4. **Preset template** at `pipelines/templates/preset.yaml` — annotated starter template
5. **Architecture doc** at `docs/sailfish_features/architecture.md` — layer schemas, data flow
6. **Reference files** bundled with this skill (see below)

---

## Preset YAML Structure

Every preset begins with an identity block — all four keys (`name`, `title`, `description`,
`author`) are required for documentation and attribution.

```yaml
name: <source>_<source_type>           # e.g. cisco_ios
title: "<Display Title>"               # human-readable, e.g. "Cisco IOS"
description: "<short description>"     # e.g. "Cisco IOS syslog events"
author: "<initials>"                   # placeholder — fill in your initials before committing

autoloader:
  inputs:
    - /Volumes/<catalog>/<schema>/raw/<source>/<source_type>/
  format: text                          # text | json | csv | parquet
  cloudFiles:                           # text/syslog only
    schemaHints: "value string"
  # format: json                        # omit cloudFiles for JSON
  # options:
  #   multiLine: "true"                 # parse multi-line JSON records as single objects
  #   pathGlobFilter: ""                # e.g. "*.json" — limits which files Auto Loader picks up
  #   ignoreMissingFiles: ""            # true — skip files deleted between listing and read
  #   cloudFiles.useManagedFileEvents: "" # true — use managed file events instead of directory listing

bronze:
  name: <source>_<source_type>_bronze
  clusterBy: [time]                     # always required
  # loadAsSingleVariant: true           # JSON or CSV-with-header only
  # eventId: "try_variant_get(data, '$.id', 'STRING')"  # stable dsl_id across reruns — use when source has a native event UID
  preTransform:
    -
      - CAST('<source>' AS STRING) AS source
      - CAST('<source_type>' AS STRING) AS sourcetype
      - <timestamp_expr> as time
      - "value"                         # or "data" for JSON (loadAsSingleVariant: true)
      # Engine auto-injects: _metadata, date, processed_time, dsl_id
  # lookups: []                         # optional enrichment joins
  # postTransform: []                   # optional — runs after lookups
  # drop: []                            # optional — remove columns by name

silver:
  transform:
    - name: <source>_<source_type>_silver
      clusterBy: [time]                 # always required
      # dedup:                          # optional — drop redeliveries (see Silver Layer)
      #   key: <event UID expr>         # native UID (as in bronze.eventId); no UID: sha2(value, 256) / sha2(to_json(data), 256), only if identical repeats are always redeliveries
      #   within: 24 hours
      # filter: <optional predicate>
      fields:
        - name: field_name
          expr: <Spark SQL expression>  # or `from: <column>` or `literal: <value>`
      utils:
        unreferencedColumns:
          preserve: true

    # ── Optional: record contract + quarantine (feeds you don't control) ──────
    # 1. Give the transform above a contract that positively identifies THIS log type by content:
    #      filter: coalesce(<contract>, false)
    # 2. Add this transform: rows failing the contract go, whole, to the ONE shared quarantine table
    #    (default sailfish.data_ops.quarantine; bundle vars quarantine_catalog / _database / _table)
    #    and never reach gold. Only name + quarantine: true + filter. Leave it out to opt out.
    #    Full pattern: references/10-schema-guardrails.md
    # - name: <source>_<source_type>_quarantine
    #   quarantine: true
    #   filter: NOT coalesce(<contract>, false)   # same <contract> text as above (validator checks)

gold:
  - name: <ocsf_table_name>            # e.g. network_activity, authentication, dns_activity
    input: <source>_<source_type>_silver
    filter: <optional predicate>
    fields:
      - name: category_uid
        expr: CAST(<N> AS INT)
      # ... OCSF fields
```

See [references/1-preset-structure.md](references/1-preset-structure.md) for the complete annotated structure.

---

## Bronze Layer

The bronze layer does **minimal transformation** — primarily extracting a timestamp and tagging the source. Original data is preserved in `data` (VARIANT, for JSON) or `value` (STRING, for text/syslog).

**`preTransform` requires exactly 4 columns** — source, sourcetype, time, and the payload column. The DSL engine auto-injects `_metadata`, `date`, `processed_time`, and `dsl_id`. See [references/2-bronze-patterns.md](references/2-bronze-patterns.md) for the full schema table and `dsl_id` formula options.

**Do NOT declare `date`, `_metadata`, `processed_time`, or `dsl_id` in preTransform** — the engine injects them automatically. Duplicates cause pipeline failures.

**`eventId` — always evaluate when building or reviewing a preset.** If the source emits a native per-event unique identifier, set `bronze.eventId` so `dsl_id` is deterministic across pipeline reruns (enabling natural deduplication). If there is no native UID, omit `eventId` — the engine falls back to a random suffix.

| Source | eventId expression |
|--------|--------------------|
| GCP Cloud Logging | `try_variant_get(data, '$.insertId', 'STRING')` |
| AWS CloudTrail | `try_variant_get(data, '$.eventID', 'STRING')` |
| AWS GuardDuty | `try_variant_get(data, '$.id', 'STRING')` |
| Azure Activity Logs | `try_variant_get(data, '$.eventDataId', 'STRING')` |
| Azure AAD Sign-in | `try_variant_get(data, '$.properties.id', 'STRING')` |
| Microsoft Defender XDR | `CAST(try_variant_get(data, '$.properties.ReportId', 'long') AS STRING)` |
| Cloudflare HTTP Requests | `try_variant_get(data, '$.RayID', 'STRING')` |
| Cloudflare Gateway DNS | `try_variant_get(data, '$.QueryID', 'STRING')` |
| Okta System Log | `try_variant_get(data, '$.uuid', 'STRING')` |
| GitHub Audit Logs | `try_variant_get(data, '$.id', 'STRING')` |
| Zeek conn | `try_variant_get(data, '$.uid', 'STRING')` |
| Akamai DataStream 2 | `concat_ws('\|', reqID, reqTimeSec, cliIP, streamId)` (guarded by `CASE WHEN reqID IS NOT NULL`) — `reqID` alone is short and not unique across edge servers |
| Corelight Suricata (`suricata_corelight`) | `try_variant_get(data, '$.suri_id', 'STRING')` — `uid` repeats across alerts on one connection |

Sources **without** a native event UID (omit `eventId`): AWS VPC Flow Logs, AWS Network Firewall, AWS WAF, Azure NSG Flow Logs, Azure NSG Diagnostic, Azure Firewall, Zscaler ZIA, Cisco IOS syslog, CloudTrail Digest (manifest, not events).

**JSON source** — use `loadAsSingleVariant: true`:
```yaml
bronze:
  name: vendor_product_bronze
  loadAsSingleVariant: true
  preTransform:
    -
      - CAST('vendor' AS STRING) AS source
      - CAST('product' AS STRING) AS sourcetype
      - CAST(try_variant_get(data, '$.Datetime', 'STRING') AS TIMESTAMP) as time
      - "data"
```

**Text/syslog source** — omit `loadAsSingleVariant`, use `format: text`:
```yaml
autoloader:
  format: text
  cloudFiles:
    schemaHints: "value string"
bronze:
  name: vendor_product_bronze
  preTransform:
    -
      - CAST('vendor' AS STRING) AS source
      - CAST('product' AS STRING) AS sourcetype
      - TO_TIMESTAMP(REGEXP_EXTRACT(value, '(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+)', 1), 'MMM d yyyy HH:mm:ss') as time
      - "value"
```

See [references/2-bronze-patterns.md](references/2-bronze-patterns.md) for timestamp patterns, multi-pass preTransform, and lookup joins.

---

## Silver Layer

Silver extracts structured fields from `data` (JSON VARIANT) or `value` (text/syslog STRING).

**JSON field extraction** — use `try_variant_get` (safe, returns NULL on type mismatch). **The silver `name:` must exactly match the JSON key — preserve case, do not snake_case or rename.** Gold is responsible for renaming to OCSF field paths.
```yaml
- name: QueryName
  expr: try_variant_get(data, '$.QueryName', 'STRING')
- name: SrcPort
  expr: TRY_CAST(try_variant_get(data, '$.SrcPort', 'STRING') AS INT)
```

**Text/syslog extraction** — use `REGEXP_EXTRACT` from `value`. Name fields descriptively in snake_case — there is no source key to preserve, so choose names by semantic meaning (`src_ip`, `facility`, `mnemonic`, etc.):
```yaml
- name: facility
  expr: REGEXP_EXTRACT(value, '^\\d+:\\s+\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+:\\s+%(\\w+)', 1)
```

Always use `utils.unreferencedColumns.preserve: true` to pass unmapped columns to gold for `unmapped`/`raw_data`.

**Do NOT re-declare bronze columns in silver `fields:`** — `preserve: true` carries all bronze columns forward automatically. Listing `time`, `date`, `source`, `sourcetype`, `processed_time`, `_metadata`, `dsl_id`, `data`, or `value` in silver produces duplicate columns. Silver `fields:` should contain only columns that are *extracted or derived* from the bronze payload (e.g. parsed fields from `data`/`value`).

**Record contract + quarantine** — landing zones without a data contract deliver other formats and log types into the same path (often with no file extension), and VARIANT bronze absorbs them silently. Give the main silver transform a contract `filter` that positively identifies valid records of this log type by **content** (`coalesce(<contract>, false)`), and add a quarantine transform (`quarantine: true` + `NOT coalesce(<contract>, false)`, nothing else) so rejected rows go, whole, to the one shared quarantine table (default `sailfish.data_ops.quarantine`, like gold's shared tables), never reach gold, and are alerted on by `bundles/guardrails`. For JSON, the contract must require the log type's keys — a CSV line read by the JSON reader becomes `data = 2` in every parser mode, so `data IS NOT NULL` passes garbage. Full guide: [references/10-schema-guardrails.md](references/10-schema-guardrails.md); reference preset: `pipelines/examples/aws/vpc_flowlogs/preset.yaml`.

**De-dup redeliveries (optional)** — `dedup: {key: <expr | [exprs]>, within: "24 hours"}` on a silver transform drops a row whose key repeats within `within` of bronze ingest time (`processed_time`); it runs after the transform's lookups and `filter`, and a NULL or empty key never matches. No default key: key on the source's native event UID (usually the `bronze.eventId` expression). Without a UID, use a payload hash (`sha2(value, 256)` / `sha2(to_json(data), 256)`) only if a byte-identical repeat is always a redelivery for that source; otherwise leave `dedup` off. `dsl_id` is random without `bronze.eventId`, so the validator rejects a key using it then. Adding `dedup` to a running silver table requires a `metadata.log_version` bump and a silver full refresh (then delete the old version from gold). See ref 3 and `docs/sailfish_features/deduplication.md`.

See [references/3-silver-patterns.md](references/3-silver-patterns.md) for extraction patterns, type casting rules, REGEXP_EXTRACT gotchas, multiple-transform routing, and `dedup`; record contracts / quarantine are in [references/10-schema-guardrails.md](references/10-schema-guardrails.md).

---

## Gold Layer (OCSF Mapping)

Gold maps silver columns to OCSF-compliant field paths. Dot notation builds nested structs automatically (e.g., `src_endpoint.ip` produces the OCSF endpoint struct).

Every gold table requires:
- Base classification fields: `category_uid`, `category_name`, `class_uid`, `class_name`, `type_uid`, `type_name`
- Activity: `activity_id`, `activity_name`
- Severity: `severity_id`, `severity`
- Status: `status_id`, `status`, `status_code`
- Timestamp: `time`, `timezone_offset`
- Security control (`security_control` profile — universal across all 26 tables): `action`, `action_id`, `disposition`, `disposition_id`
- Human-readable description: `message`
- **Metadata block (9 standard — always include all 9):** `metadata.version`, `metadata.product.name`, `metadata.product.vendor_name`, `metadata.log_provider`, `metadata.log_name`, `metadata.log_format`, `metadata.log_version`, `metadata.processed_time`, `metadata.logged_time`
- **Metadata (optional — only if source has a value to map):** `metadata.correlation_uid`, `metadata.event_code`, `metadata.log_level`, `metadata.log_source`, `metadata.modified_time`, `metadata.original_time`, `metadata.product.version`, `metadata.profiles`, `metadata.sequence`, `metadata.tags`, `metadata.tenant_uid`, `metadata.uid` — see refs 1 and 4 for expressions; `metadata.data_classifications` and `metadata.reporter` via ref 9
- Data preservation: `raw_data`, `unmapped`

**TIP**: Copy the fields block from `ocsf/<category>/<table_name>.yaml` instead of writing from scratch — all 25 OCSF event classes (plus `base_event`) have ready-made templates.

**Enum values** — the authoritative per-class lists for `activity_id`/`activity_name`, the shared ids (`action_id`, `status_id`, `severity_id`, `disposition_id`), and object-attribute ids such as `user.type_id` (0 Unknown / 1 User / 2 Admin / 3 System / 4 Service / 99 Other — also documented on the user struct in `ocsf-iam-common-structs.md`) live in `docs/ocsf_ddl_fields/ocsf-ids.md` (verified against OCSF 1.7.0). `activity_id` is **class-specific** — never carry a value across classes. Keep `type`/`type_id` (and other name/id pairs) in sync with the enum: a name paired with an id is the exact OCSF caption, and only 99 (Other) may carry a source-specific value; a source value that already is a caption maps to that id (`PATCH` → 9, `CAPTCHA` → 22, `RemoteInteractive` → 10). `type_name` is the `type_uid` caption: derive it as `CONCAT('<Class>: ', CASE WHEN activity_id = 99 THEN 'Other' ELSE activity_name END)` rather than repeating the activity CASE. Class-specific traps: finding `status_id` 1=New (not Success); `disposition_id` 15=Detected (10 is Exonerated). `vault/check_ocsf_enums.py` checks every enum and class identity in presets, templates, docs and skills against OCSF 1.7.0. (The notebook agent loads these via its `ocsf_docs_path` widget; the IDE agent reads them from the repo.)

See [references/4-gold-ocsf-mapping.md](references/4-gold-ocsf-mapping.md) for the full OCSF table catalog, required fields, enum values, and common patterns.

---

## Lookup Joins

Sailfish supports stream-static joins at bronze or silver to enrich data with reference tables (IP geolocation, user directories, threat intelligence).

```yaml
bronze:
  lookups:
    - name: ip_geo
      source:
        type: table
        path: security_lakehouse.geoip.ip_lookup
      join:
        type: left
        "on":                           # MUST quote 'on' in YAML
          - main.src_ip = lookup.ip_address
      select: [country_code, city]
      prefix: "geo_"
      broadcast: true
```

See [references/7-lookup-joins.md](references/7-lookup-joins.md) for the full configuration reference.

---

## Reference Files

| File | Contents |
|------|----------|
| [references/1-preset-structure.md](references/1-preset-structure.md) | Complete annotated YAML structure with all options |
| [references/2-bronze-patterns.md](references/2-bronze-patterns.md) | Timestamp patterns, multi-pass preTransform, lookup order of ops |
| [references/3-silver-patterns.md](references/3-silver-patterns.md) | try_variant_get, REGEXP_EXTRACT, TRY_CAST rules, multiple transforms |
| [references/4-gold-ocsf-mapping.md](references/4-gold-ocsf-mapping.md) | OCSF table catalog, required fields, enum values, endpoint patterns |
| [references/5-gold-tables.md](references/5-gold-tables.md) | Per-table field listings and struct schemas for all 26 OCSF tables |
| [references/6-gold-expressions.md](references/6-gold-expressions.md) | Gold SQL expression templates: CASE WHEN for IDs/names, named_struct patterns, explode/_exploded, field tables by category |
| [references/7-lookup-joins.md](references/7-lookup-joins.md) | Bronze/silver lookup joins, broadcast, postTransform |
| [references/8-preset-patterns.md](references/8-preset-patterns.md) | Advanced patterns: multi-pass transforms, DNS answer scenarios (3 approaches), security gateway, unmapped, SQL functions |
| [references/9-data-policy.md](references/9-data-policy.md) | `data_policy` patterns (inline postTransform vs. lookup table), gold OCSF mapping, field reference, enums |
| [references/10-schema-guardrails.md](references/10-schema-guardrails.md) | Record contracts + quarantine for feeds you don't control: verified reader behavior on wrong formats, contracts per format (JSON, CSV header/headerless, Avro, syslog), sorting mixed feeds, triage/replay |

---

## Customer-Specific OCSF Columns

Some customer deployments extend the standard OCSF tables with private columns (e.g. PII fields, org identifiers) using a customer extensions YAML file. These columns exist only in the customer's tables — never in the public repo.

When building a preset for a customer with extensions:

1. **Ask the user** for the path to their extensions YAML file (e.g. `/Volumes/catalog/schema/volume/ocsf_extensions.yaml`)
2. **Read the file** — the format uses dot-notation for the `name` field to target any depth:
   ```yaml
   extend_tables:
     authentication:
       add_fields:
         # Top-level column
         - {name: employee_id, type: STRING, comment: "PII: employee ID"}
         # Field injected into the metadata STRUCT
         - {name: metadata.tenant_id, type: STRING, comment: "tenant ID in metadata"}
         # Field injected into metadata.reporter.org (nested STRUCT)
         - {name: metadata.reporter.org.cost_center, type: STRING}
   ```
   > **`metadata.data_classifications` is `ARRAY<STRUCT>`** — ALTER TABLE cannot add sub-fields inside a struct nested within an array. Dot-notation into it (e.g. `metadata.data_classifications.customer_category`) is not supported. Use a top-level column or `labels` (`ARRAY<VARIANT>`) instead.

3. **Map source fields** to the custom columns in the gold `fields:` block using the same dot-path — the DSL engine treats them like any other field:
   ```yaml
   - name: employee_id
     expr: try_variant_get(data, '$.employeeId', 'STRING')
   - name: metadata.tenant_id
     expr: try_variant_get(data, '$.tenantId', 'STRING')
   - name: metadata.reporter.org.cost_center
     expr: try_variant_get(data, '$.costCenter', 'STRING')
   ```

Columns are added via `ALTER TABLE ADD COLUMNS` after base table creation. Dot-notation works for any depth inside nested STRUCTs — Delta handles nested-column schema evolution natively. The `customer_extensions_path` widget in `notebooks/ddl/extend_ocsf_tables.py` applies the extensions to the tables — not for this skill. See `ocsf/extensions/ocsf_extensions_example.yaml` for the full annotated format.

---

## Development Workflow

**Load only the references you need for the task at hand:**

| Task | Load |
|------|------|
| New full preset — Phase 1 (bronze + silver) | refs 1, 2, 3 |
| New full preset — Phase 2 (gold) | refs 4, 5, 6 |
| Bronze only (ingest / timestamp fix) | ref 2 |
| Silver only (field extraction / regex) | ref 3 |
| Gold only (new OCSF table or field mapping) | refs 4, 5, 6 |
| Lookup join (geolocation, threat intel, user map) | ref 7 |
| Edge cases (DNS arrays, multi-pass, gateway logs) | ref 8 |
| Enterprise deployment (data policy, org context) | refs 7, 9 |

**For new full presets, always work in two phases** — loading refs 1–6 in a single turn exhausts the token budget before gold is complete. Split the work:

- **Phase 1 (bronze + silver):** Load refs 1, 2, 3. Write the identity block, autoloader, bronze, and silver. Present for review before continuing.
- **Phase 2 (gold):** Load refs 4, 5, 6. Write all gold tables, including `raw_data`, `unmapped`, and the full metadata block. Present for review.

**Authoring sequence for a new preset:**

0. **Check for a starter** — look in `pipelines/starters/` for `<vendor>@<source_type>.yaml`. If one exists, copy and customize it rather than building from scratch; starters are already layer-complete and skip most of Phase 1.
1. **Understand the data** — inspect sample files in `raw_logs/` or vendor documentation. If a live bronze/landing table is reachable, enumerate the full VARIANT keyset with `schema_of_variant_agg(data)` (exhaustive — sampling misses rare keys); see ref 3.
2. **Choose OCSF tables** — determine which gold tables fit the event types (ref 4); use `base_event` only when no class fits or the customer wants non-OCSF data landed there
3. **Copy field lists** — use `ocsf/<category>/<table>.yaml` as a starting point (ref 5)
4. **Study similar presets** — find existing presets in `pipelines/` for the same format (JSON/text)
5. **Write autoloader + bronze** — configure ingest format and timestamp extraction (ref 2)
6. **Write silver** — extract all fields needed for gold mapping (ref 3)
7. **(Phase break — present bronze + silver for review before continuing)**
8. **Write gold** — map silver columns to OCSF using dot-path notation and SQL templates (refs 4, 6)
9. **Add raw_data + unmapped** — preserve original payload and vendor-specific fields (ref 6)
10. **Test with preset_explorer** — use `notebooks/explorer/preset_explorer.py` to iterate without deploying
11. **Validate** — `python3 vault/validate_preset.py <preset>`, `python3 vault/check_preset_fields.py <preset>` and `python3 vault/check_ocsf_enums.py`; all must exit 0

---

## Critical Rules

- **Identity block is required on every preset** — `name`, `title`, `description`, and `author` must all appear at the top of `preset.yaml`. Attribution (`author`) is not optional.
- **`loadAsSingleVariant: true`** — JSON or CSV sources. Stores the entire record as VARIANT in `data`; silver uses `try_variant_get`. For CSV **with a header**, keys are the header column names — useful when the column set is user-configurable (e.g. AWS VPC Flow Logs v2–v10). For CSV **without a header** (`header: "false"`), keys are positional `_c0, _c1, …` — use this for fixed-order delimited *text* logs (e.g. AWS ALB access logs; silver reads `try_variant_get(data, "$['_c0']", ...)`); see ref 2. Never use for text/syslog you intend to regex from `value` — the `value` column won't exist.
- **Contract + quarantine on feeds you don't control** — a silver contract `filter` alone silently drops rejects; pair it with a `quarantine: true` transform (rows go to the shared quarantine table), wrap the contract in `coalesce(…, false)` in both or NULL rows vanish from both tables, and for JSON require the log type's keys (never just `data IS NOT NULL`); see ref 10
- **`"on"` must be quoted** in YAML — unquoted `on` is parsed as boolean `True`
- **Double backslashes in regex** — YAML unquoted strings and `|` block scalars: `\\d`, `\\S`, `\\w`. Avoid double-quoted YAML strings for regex (requires `\\\\d`)
- **`TRY_CAST` for string→type conversions** — returns NULL on failure; use plain `CAST` only for safe conversions (literals, int→string)
- **`try_variant_get` over `data:field::TYPE`** — shorthand `::TYPE` fails on type mismatch; `try_variant_get` returns NULL
- **`to_variant_object()` for `unmapped`** — preferred over `CAST(to_json(...) AS VARIANT)`: produces native VARIANT without JSON round-trip
- **`clusterBy: [time]` on every bronze and silver** — always set explicitly, e.g. `bronze.clusterBy: [time]` and `silver.transform[N].clusterBy: [time]`. Both default to `["time"]` internally but always make it explicit for clarity.
- **`dsl_id` is column 1, `time` is column 2 in every gold table** — `dsl_id` anchors lineage and dedup; `time` must be within the first 32 columns for Delta liquid clustering (`ALTER TABLE ... CLUSTER BY (time)`) to succeed without column reordering.
- **`clusterBy` is SSS mode only** — in SDP mode, run `ALTER TABLE ... CLUSTER BY (time, field)` after pipeline creation
- **`metadata.log_provider` must always be a `literal`** — never use `from: source`. Hardcode the vendor name (e.g. `literal: okta`, `literal: github`). The `source` column is the same value but using a literal makes the intent clear and avoids column dependency.
- **`metadata.log_name` must always be a `literal`** — never use `from: sourcetype`. Hardcode the source type (e.g. `literal: system_log`, `literal: gateway_dns`).
- **Gold table names must match OCSF class names** — check `ocsf/` for the exact name
