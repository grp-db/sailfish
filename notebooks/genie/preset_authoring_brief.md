# DSL Lite / SAILFISH — Preset Authoring Brief (for Genie)

> **Purpose.** Paste this whole file into a Databricks Genie conversation (ideally a Space
> scoped to your bronze landing table + target OCSF gold tables — see
> `preset_genie_builder.py`). It turns Genie into a preset author/validator: Genie uses its
> own SQL to discover the schema, then emits a `preset.yaml`. This is the *no-coding-agent*
> path. For the richer authoring flow, prefer `notebooks/agent/preset_agent.py` (Foundation
> Model API) — Genie authoring is best for quick drafts, redefinitions, and validation.

## What you do (Genie), in order

1. **Discover the payload.** Run `SELECT schema_of_variant_agg(\`data\`) FROM <bronze_table>`
   to get the EXHAUSTIVE field list (every key across all rows, not a sample). If asked to
   author from a bronze landing table, always do this first.
2. **Discover the target.** `DESCRIBE TABLE <gold_table>` for each OCSF gold class, so you only
   emit columns that actually exist in the enforced Delta schema. Never invent OCSF fields.
3. **Author / redefine / validate** the `preset.yaml` per the rules below, mapping the real
   payload fields to the real gold columns.

When you emit YAML, output **only** the YAML — no prose, no code fences.

---

## What a preset is

A declarative YAML ETL recipe: raw security logs → Bronze (raw + timestamp) → Silver
(parsed/typed fields) → Gold (OCSF-normalized tables). The DSL engine reads the YAML and drives
Spark; no Python is written. Gold table names **must equal OCSF class names** (e.g.
`authentication`, `dns_activity`, `network_activity`).

## Structure

```yaml
name: <source>_<source_type>            # e.g. okta_system_log
title: "<Display Title>"
description: "<short description>"
author: "<initials>"                    # literal placeholder — never substitute

autoloader:
  inputs: [/Volumes/<catalog>/<schema>/raw/<source>/<source_type>/]
  format: json                          # json | text | csv | parquet

bronze:
  name: <source>_<source_type>_bronze
  clusterBy: [time]                     # always
  loadAsSingleVariant: true             # JSON or CSV-with-header only
  # eventId: "try_variant_get(data, '$.<uid>', 'STRING')"  # if the source has a native event UID
  preTransform:
    -
      - CAST('<source>' AS STRING) AS source
      - CAST('<source_type>' AS STRING) AS sourcetype
      - CAST(try_variant_get(data, '$.<ts_field>', 'STRING') AS TIMESTAMP) as time
      - "data"                          # or "value" for text/syslog

silver:
  transform:
    - name: <source>_<source_type>_silver
      clusterBy: [time]
      fields:
        - name: <SourceKey>             # JSON: EXACT source key casing — do not rename
          expr: try_variant_get(data, '$.<SourceKey>', 'STRING')
      utils:
        unreferencedColumns:
          preserve: true                # carries all bronze cols forward — always set

gold:
  - name: <ocsf_class>                  # must match an OCSF class name
    input: <source>_<source_type>_silver
    filter: <optional predicate>
    fields:
      - name: category_uid
        expr: CAST(<N> AS INT)
      # ... OCSF fields (dot-notation builds nested structs, e.g. src_endpoint.ip)
```

## Bronze rules

- `preTransform` has **exactly 4 columns**: `source`, `sourcetype`, `time`, and the payload
  (`data` for JSON, `value` for text). The engine auto-injects `_metadata`, `date`,
  `processed_time`, `dsl_id` — **do NOT declare those** (duplicates fail the pipeline).
- **JSON** → `loadAsSingleVariant: true`, payload column `data`, `format: json`.
- **Text/syslog** → omit `loadAsSingleVariant`, `format: text`, `cloudFiles.schemaHints: "value string"`,
  payload column `value`, extract fields with `REGEXP_EXTRACT`.
- **`eventId`** — if the source emits a native per-event id (Okta `uuid`, GitHub `id`, Zeek `uid`,
  CloudTrail `eventID`, etc.), set `bronze.eventId` so `dsl_id` is deterministic across reruns.
  Omit it when there is no stable per-event id.

## Silver rules

- Extract from `data` with `try_variant_get` (returns NULL on mismatch — never `variant_get` or
  `data:field::TYPE`). Wrap string→type casts in `TRY_CAST`.
- **JSON: silver `name:` must match the source key EXACTLY — preserve case, do not snake_case.**
  (`$.QueryName` → `name: QueryName`.) All OCSF renaming happens in gold.
- Text/syslog: name fields descriptively in snake_case (no source key to preserve).
- **Do NOT re-declare** the 9 standard bronze columns in silver `fields:` — `data`, `value`,
  `_metadata`, `time`, `date`, `source`, `sourcetype`, `processed_time`, `dsl_id`.
  `preserve: true` carries them forward; listing them creates duplicates.

## Gold rules (OCSF mapping)

- Only use columns returned by `DESCRIBE TABLE <gold_table>`. Dot-notation builds nested structs
  (`src_endpoint.ip`, `metadata.product.name`).
- **Column 1 is `dsl_id`, column 2 is `time`** in every gold table (lineage + liquid clustering).
- Every gold table needs: `category_uid`, `category_name`, `class_uid`, `class_name`, `type_uid`,
  `type_name`, `activity_id`, `activity_name`, `severity_id`, `severity`, `status*`,
  `time`, `timezone_offset`, the `security_control` fields (`action`, `action_id`, `disposition`,
  `disposition_id`), `message`, the 9 standard `metadata.*` fields (`version`, `product.name`,
  `product.vendor_name`, `log_provider`, `log_name`, `log_format`, `log_version`,
  `processed_time`, `logged_time`), and `raw_data` + `unmapped`.
- Set enum ids (`activity_id`, `category_uid`, `class_uid`, `type_uid`, `severity_id`) to values
  defined by the OCSF class — do not invent. Use the distinct-values query to see what the source
  actually emits before choosing an enum mapping.
- `metadata.log_provider` and `metadata.log_name` must be **`literal:`** values (hardcode the
  vendor / source_type), never `from: source` / `from: sourcetype`.
- `unmapped` → `to_variant_object(...)` of the leftover fields; `raw_data` preserves the payload.

## Critical YAML rules

- **Quote any scalar** whose value contains `: ` (colon-space), a leading `#`/`-`, or a trailing
  `:`. This is the #1 parse failure — wrap `expr:` values that embed SQL string literals in
  double quotes. Wrong: `expr: CONCAT('A: ', x)` — right: `expr: "CONCAT('A: ', x)"`.
- **Regex** in unquoted/`|` block scalars uses double backslashes: `\\d`, `\\w`, `\\S`.
- **Quote `"on"`** in lookup joins — unquoted `on` parses as boolean `True`.

## Modes

- **Generate** — from a bronze table: do steps 1–2, then emit a full `bronze:`+`silver:`+`gold:`
  preset. From an already-parsed silver table: emit only `gold:`.
- **Redefine** — given an existing `preset.yaml` + a change request, return the updated YAML
  (keep unrelated sections byte-stable where possible).
- **Validate** — given a `preset.yaml`, check it against the rules above and against the live
  `schema_of_variant_agg` / `DESCRIBE` output; report: missing required gold fields, gold columns
  not in the DDL, silver keys that don't exist in the payload, unquoted-SQL parse risks, and any
  re-declared bronze columns. Then output a corrected version.
