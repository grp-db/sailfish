# Sailfish — Gold Layer SQL Expression Templates

Blueprint for OCSF gold mappings: standard CASE WHEN patterns for IDs/names and named_struct for nested fields. Use in pipeline YAML `gold[].fields[]` with `name` + `expr`, `literal`, or `from`. Nested structs can be built from dotted names (e.g. `metadata.version`) or a single `expr` with `named_struct`. Class- or source-specific edge cases → see table templates in `ocsf/` and preset YAML examples.

---

## CASE WHEN Templates (IDs and Names)

Replace `<…_CONDITION>` with your source logic. Result types: INT for `*_id`, STRING for names.

### action_id (0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other)

```sql
CAST(CASE
  WHEN <ALLOWED_CONDITION>  THEN 1
  WHEN <DENIED_CONDITION>   THEN 2
  ELSE 99
END AS INT)
```

### action (string)

```sql
CASE
  WHEN <ALLOWED_CONDITION> THEN 'Allowed'
  WHEN <DENIED_CONDITION>  THEN 'Denied'
  ELSE 'Other'
END
```

### status_id (0=Unknown, 1=Success, 2=Failure, 99=Other)

```sql
CAST(CASE
  WHEN <SUCCESS_CONDITION> THEN 1
  WHEN <FAILURE_CONDITION> THEN 2
  ELSE 99
END AS INT)
```

### status (string)

```sql
CASE
  WHEN <SUCCESS_CONDITION> THEN 'Success'
  WHEN <FAILURE_CONDITION> THEN 'Failure'
  ELSE 'Other'
END
```

### severity_id (0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other)

```sql
CAST(CASE
  WHEN <FATAL_CONDITION>         THEN 6
  WHEN <CRITICAL_CONDITION>      THEN 5
  WHEN <HIGH_CONDITION>          THEN 4
  WHEN <MEDIUM_CONDITION>        THEN 3
  WHEN <LOW_CONDITION>           THEN 2
  WHEN <INFORMATIONAL_CONDITION> THEN 1
  ELSE 99
END AS INT)
```

### severity (string)

```sql
CASE
  WHEN <FATAL_CONDITION>         THEN 'Fatal'
  WHEN <CRITICAL_CONDITION>      THEN 'Critical'
  WHEN <HIGH_CONDITION>          THEN 'High'
  WHEN <MEDIUM_CONDITION>        THEN 'Medium'
  WHEN <LOW_CONDITION>           THEN 'Low'
  WHEN <INFORMATIONAL_CONDITION> THEN 'Informational'
  ELSE 'Other'
END
```

### disposition_id (0=Unknown, 1=Allowed, 2=Blocked, … 27=Error, 99=Other — full list in `ocsf-ids.md`)

```sql
CAST(CASE
  WHEN <ALLOWED_CONDITION>  THEN 1
  WHEN <BLOCKED_CONDITION>  THEN 2
  ELSE 0
END AS INT)
```

### disposition (string)

```sql
CASE
  WHEN <ALLOWED_CONDITION> THEN 'Allowed'
  WHEN <BLOCKED_CONDITION> THEN 'Blocked'
  ELSE 'Unknown'
END
```

### activity_id (per-class enum) + activity_name

Unlike the ids above, `activity_id` values are **class-specific** — look up the exact enum for
the target class in `docs/ocsf_ddl_fields/ocsf-ids.md` (verified against OCSF 1.7.0). Map the
source's action/operation field to those ids, then derive `activity_name`, `type_uid`, and
`type_name` from it.

```sql
-- activity_id (INT) — replace conditions/ids with the target class enum
CAST(CASE
  WHEN <ACTIVITY_1_CONDITION> THEN 1
  WHEN <ACTIVITY_2_CONDITION> THEN 2
  ELSE 0                         -- 0=Unknown (use 99=Other when the class defines it)
END AS INT)
```

```sql
-- activity_name (STRING) — labels MUST match the class enum names in ocsf-ids.md
--   (only 99 = Other may carry the source-specific activity instead of 'Other')
CASE activity_id
  WHEN 1 THEN '<Name for 1>'
  WHEN 2 THEN '<Name for 2>'
  ELSE 'Unknown'
END
```

`type_uid` and `type_name` follow from `activity_id` — see [type_uid](#type_uid) and the `type_name` rows in [Field Logic by Category](#field-logic-by-category).
When the source has no field that maps to a class activity, set `activity_id = 0` and
`activity_name = 'Unknown'` rather than forcing a wrong id.

### Syslog severity (0–7) → OCSF severity_id / severity

Common mapping when the source has a numeric severity (e.g. Cisco syslog 0–7):

```sql
-- severity_id
CASE
  WHEN CAST(severity AS INT) = 0        THEN CAST(6 AS INT)   -- Emergency → Fatal
  WHEN CAST(severity AS INT) IN (1, 2)  THEN CAST(5 AS INT)   -- Alert/Critical → Critical
  WHEN CAST(severity AS INT) = 3        THEN CAST(4 AS INT)   -- Error → High
  WHEN CAST(severity AS INT) = 4        THEN CAST(3 AS INT)   -- Warning → Medium
  WHEN CAST(severity AS INT) = 5        THEN CAST(2 AS INT)   -- Notice → Low
  WHEN CAST(severity AS INT) IN (6, 7)  THEN CAST(1 AS INT)   -- Info/Debug → Informational
  ELSE CAST(99 AS INT)
END
```

```sql
-- severity (name)
CASE
  WHEN CAST(severity AS INT) = 0        THEN 'Fatal'
  WHEN CAST(severity AS INT) IN (1, 2)  THEN 'Critical'
  WHEN CAST(severity AS INT) = 3        THEN 'High'
  WHEN CAST(severity AS INT) = 4        THEN 'Medium'
  WHEN CAST(severity AS INT) = 5        THEN 'Low'
  WHEN CAST(severity AS INT) IN (6, 7)  THEN 'Informational'
  ELSE 'Other'
END
```

---

## Struct Construction (named_struct)

Use for top-level structs (`raw_data`, `unmapped`) or when you prefer one expr over dotted names. Dotted names (e.g. `metadata.product.name`) also work — pick what fits.

### metadata (with nested product)

Replace placeholders with your columns/literals. Full shape: `docs/ocsf_ddl_fields/ocsf-metadata.md`.

```sql
named_struct(
  'version',         '1.7.0',
  'product',         named_struct('name', '<PRODUCT_NAME>', 'vendor_name', '<VENDOR>', 'version', '<VERSION>'),
  'log_provider',    '<LOG_PROVIDER>',
  'log_name',        '<LOG_NAME>',
  'log_format',      '<LOG_FORMAT>',
  'log_version',     '<LOG_VERSION>',
  'processed_time',  current_timestamp(),
  'logged_time',     time,
  'event_code',      <EVENT_CODE_COL>,
  'uid',             <UID_COL>,
  'correlation_uid', CAST(NULL AS STRING),
  'log_level',       CAST(NULL AS STRING),
  'modified_time',   CAST(NULL AS TIMESTAMP),
  'original_time',   CAST(NULL AS STRING),
  'tenant_uid',      CAST(NULL AS STRING),
  'tags',            CAST(NULL AS VARIANT)
) AS metadata
```

### user (has_mfa, name, type, type_id, uid)

```sql
named_struct(
  'has_mfa', COALESCE(<HAS_MFA_COL>, FALSE),
  'name',    <USERNAME_COL>,
  'type',    COALESCE(<USER_TYPE_COL>, 'Unknown'),
  'type_id', CAST(0 AS INT),
  'uid',     COALESCE(<USER_UID_COL>, CAST(NULL AS STRING))
) AS user
```

### service (name, uid)

```sql
named_struct(
  'name', '<SERVICE_NAME>',
  'uid',  COALESCE(<SERVICE_UID_COL>, CAST(NULL AS STRING))
) AS service
```

### src_endpoint / dst_endpoint

```sql
named_struct(
  'ip',       <SRC_IP_COL>,
  'port',     TRY_CAST(<SRC_PORT_COL> AS INT),
  'hostname', CAST(NULL AS STRING),
  'domain',   CAST(NULL AS STRING),
  'uid',      CAST(NULL AS STRING),
  'location', CAST(NULL AS STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING>),
  'mac',      CAST(NULL AS STRING),
  'subnet_uid', CAST(NULL AS STRING),
  'vpc_uid',    CAST(NULL AS STRING),
  'zone',       CAST(NULL AS STRING)
) AS src_endpoint
```

Fill `location` with a nested named_struct when GeoIP enrichment is available. Full shape: `docs/ocsf_ddl_fields/ocsf-endpoint.md`.

### raw_data (VARIANT)

Use a consistent struct so downstream consumers can read the original payload and lineage. The key for the raw content is always `payload`.

**Text-based (syslog, text, CSV):** bronze/silver have a `value` (STRING) column:

```sql
CAST(to_json(named_struct('payload', value, 'source', source, 'sourcetype', sourcetype, '_metadata', _metadata)) AS VARIANT) AS raw_data
```

**JSON:** bronze/silver have a `data` (VARIANT) column:

```sql
CAST(to_json(named_struct('payload', data, 'source', source, 'sourcetype', sourcetype, '_metadata', _metadata)) AS VARIANT) AS raw_data
```

### unmapped (VARIANT)

Preferred — `to_variant_object` produces native VARIANT without JSON round-trip:

```sql
to_variant_object(named_struct(
  'vendor_field_1', vendor_field_1,
  'vendor_field_2', vendor_field_2,
  'vendor_field_3', vendor_field_3
)) AS unmapped
```

Alternative (still works):

```sql
CAST(to_json(named_struct(
  'vendor_field_1', vendor_field_1,
  'vendor_field_2', vendor_field_2
)) AS VARIANT) AS unmapped
```

### observables (one element)

```sql
named_struct('name', '<OBS_NAME>', 'type', '<OBS_TYPE>', 'value', <VALUE_COL>)
```

Wrap in `array(...)` for the full observables array. Use `FILTER(array(...), x -> x.value IS NOT NULL)` to drop null elements.

---

## Exploding an Array Column in Gold

When one silver row contains an array (e.g. DNS records, process events), use `explode` so each element becomes a separate gold row.

```yaml
gold:
  - name: dns_activity
    input: my_silver
    explode: query_array    # silver column: ARRAY or VARIANT array
    fields:
      - name: query.hostname
        expr: try_variant_get(_exploded, '$.hostname', 'STRING')
      - name: query.type
        expr: try_variant_get(_exploded, '$.type', 'STRING')
      # Event-level silver columns (time, metadata, dsl_id) stay available via `from:`
```

- **`explode`**: Silver column to explode. Uses `explode_outer` so rows with null/empty arrays still produce one row (with `_exploded` null).
- **`_exploded`**: The current array element in each gold row. Use `try_variant_get(_exploded, '$.field', 'STRING')` for VARIANT elements, or `_exploded.field` for struct elements.

The exploded column can be **ARRAY**, **MAP**, or **VARIANT**:
- **Spark 4 / DBR 16.1+**: uses `variant_explode_outer` with lateral join — `_exploded` is VARIANT.
- **Older runtimes**: falls back to `to_json → from_json as array<string> → explode → parse_json` — `_exploded` is still VARIANT.

In both cases use `try_variant_get(_exploded, '$.field', 'STRING')` in field expressions.

See [references/8-preset-patterns.md](8-preset-patterns.md) ("DNS Answer Mapping — Variant dnsRecords Array") for DNS-specific explode scenarios.

---

## type_uid

`type_uid = class_uid * 100 + activity_id`. Use a hard-coded class_uid integer in the expr — the `class_uid` column may not be available in expr context:

```sql
CAST(4003 * 100 + activity_id AS BIGINT)  -- DNS Activity: class_uid=4003
```

`type_name` is the caption of that `type_uid` (`'DNS Activity: Query'`, and `'DNS Activity: Other'` for 99 even when
`activity_name` carries the source's activity). Derive it — never repeat the activity CASE, which drifts:

```sql
CONCAT('DNS Activity: ', CASE WHEN activity_id = 99 THEN 'Other' ELSE activity_name END)
```

Gold fields compile into one `selectExpr`, and a field can only reference fields declared **above** it (Spark
lateral column aliases), so declare `activity_id` and `activity_name` before `type_uid` and `type_name`.
`vault/validate_preset.py` fails a preset that references a field declared below it.

---

## Field Logic by Category

Quick reference — which templates to use for each OCSF category's common fields.

### Network Activity (network_activity, dns_activity, http_activity)

| Gold field | Logic |
|---|---|
| `action` / `action_id` | CASE WHEN action templates |
| `activity_id` / `activity_name` | Source-specific CASE WHEN; enum values in `docs/ocsf_ddl_fields/ocsf-ids.md` |
| `category_uid` / `category_name` | `CAST(4 AS INT)` / `literal: Network Activity` |
| `class_uid` | `4001` (network), `4002` (http), `4003` (dns) |
| `connection_info.*` | Dotted fields; full shape: `docs/ocsf_ddl_fields/ocsf-connection-info.md` |
| `disposition` / `disposition_id` | CASE WHEN disposition templates |
| `dst_endpoint.*` / `src_endpoint.*` | Dotted or endpoint named_struct; `docs/ocsf_ddl_fields/ocsf-endpoint.md` |
| `enrichments` | Array of struct (data, desc, name, value); `docs/ocsf_ddl_fields/ocsf-enrichments-observables.md` |
| `metadata` | Dotted (preferred) or metadata named_struct |
| `observables` | named_struct observables element wrapped in array |
| `raw_data` | named_struct raw_data |
| `severity` / `severity_id` | CASE WHEN severity templates or syslog 0–7 mapping |
| `status` / `status_id` / `status_code` / `status_detail` | CASE WHEN status templates; class-specific logic → see presets |
| `traffic.*` | Dotted fields; full shape: `docs/ocsf_ddl_fields/ocsf-traffic.md` |
| `type_uid` / `type_name` | type_uid section; `CONCAT('DNS Activity: ', CASE WHEN activity_id = 99 THEN 'Other' ELSE activity_name END)` |
| `unmapped` | `to_variant_object(named_struct(...))` (see [unmapped](#unmapped-variant)) |

### Identity & Access Management (authentication, authorize_session)

| Gold field | Logic |
|---|---|
| `action` / `action_id` | CASE WHEN action templates |
| `activity_id` / `activity_name` | Source-specific; enum values in `docs/ocsf_ddl_fields/ocsf-ids.md` |
| `actor.*` | Dotted or named_struct; `docs/ocsf_ddl_fields/ocsf-iam-common-structs.md` |
| `category_uid` / `category_name` | `CAST(3 AS INT)` / `literal: Identity & Access Management` |
| `class_uid` | `3002` (authentication), `3003` (authorize_session) |
| `cloud.*` | Dotted; `docs/ocsf_ddl_fields/ocsf-cloud.md` |
| `metadata` | Dotted or metadata named_struct |
| `service` | named_struct service or dotted; `docs/ocsf_ddl_fields/ocsf-iam-common-structs.md` |
| `session.*` | Dotted or named_struct; `docs/ocsf_ddl_fields/ocsf-iam-common-structs.md` |
| `severity` / `severity_id` | CASE WHEN severity templates |
| `status` / `status_id` | CASE WHEN status templates |
| `type_uid` / `type_name` | type_uid section; `CONCAT('Authentication: ', CASE WHEN activity_id = 99 THEN 'Other' ELSE activity_name END)` |
| `user` | named_struct user or dotted |
| `unmapped` | `to_variant_object(named_struct(...))` (see [unmapped](#unmapped-variant)) |

### System Activity (process_activity, file_activity, script_activity)

| Gold field | Logic |
|---|---|
| `action` / `action_id` | CASE WHEN action templates |
| `activity_id` / `activity_name` | Source-specific; enum per class in `docs/ocsf_ddl_fields/ocsf-ids.md` |
| `category_uid` / `category_name` | `CAST(1 AS INT)` / `literal: System Activity` |
| `class_uid` | `1001` (file system), `1002` (kernel extension), `1006` (scheduled job), `1007` (process), `1009` (script) |
| `device.*` | Dotted — use `device.*` not `src_endpoint.*` for host context |
| `file.*` / `process.*` | Dotted; refer to ocsf for struct shapes |
| `metadata` | Dotted or metadata named_struct |
| `severity` / `severity_id` | CASE WHEN severity templates |
| `status` / `status_id` | CASE WHEN status templates |
| `type_uid` / `type_name` | type_uid section; `CONCAT('Process Activity: ', CASE WHEN activity_id = 99 THEN 'Other' ELSE activity_name END)` |
| `unmapped` | `to_variant_object(named_struct(...))` (see [unmapped](#unmapped-variant)) |
