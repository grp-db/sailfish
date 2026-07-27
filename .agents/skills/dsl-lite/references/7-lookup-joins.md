# DSL Lite — Lookup Joins Reference

Stream-static joins that enrich raw logs with reference data (geolocation, user directories, threat intel).

---

## Key Features

- **Multiple lookup sources**: Delta tables, CSV, Parquet, JSON files
- **Stream-static joins**: Automatically handles streaming DataFrames with batch lookup tables
- **Column prefixing**: Avoid column name conflicts with `prefix` option
- **Broadcast joins**: Optimize small lookups with `broadcast: true`
- **Multiple join types**: left, inner, right, full
- **Data flow**: Bronze lookup columns → available in silver and gold; Silver lookup columns → available in gold

---

## Configuration Reference

| Option | Description | Default |
|--------|-------------|---------|
| `source.type` | `table` \| `csv` \| `parquet` \| `json` \| `jsonl` | `table` |
| `source.path` | Fully qualified table name (`catalog.database.table`) or volume path | Required |
| `source.format` | File format (required for file sources) | Same as `type` |
| `source.options` | Spark reader options (`header`, `inferSchema`, etc.) | `{}` |
| `join.type` | `left` \| `inner` \| `right` \| `full` | `left` |
| `join.on` | Join conditions — **must be quoted as `"on"` in YAML** | Required |
| `select` | Columns to include from lookup (omit = all columns) | All columns |
| `prefix` | String prepended to all lookup column names | None |
| `broadcast` | Broadcast join for small lookups (< 2GB) | `false` |
| `distinct` | De-duplicate the lookup before joining (see below) | `false` |

> **YAML gotcha**: Always quote `on` as `"on"` in YAML — unquoted `on` is parsed as boolean `True`.

### `distinct` — avoiding join fan-out from a non-unique lookup

A lookup table is often not unique on the join key — it can carry **multiple rows per key** because of columns you are not selecting (extra detail, alternate mappings, granular sub-records, etc.). When that happens, the join fans each main row out into one output row per matching lookup row, duplicating your bronze/silver data. Set `distinct: true` to collapse this:

```yaml
lookups:
  - name: customer_directory
    source:
      type: table
      path: my_catalog.reference.customer_directory   # multiple rows per key from unselected columns
    join:
      type: left
      "on": ["customer_id = customer_id"]
    select: [org_name, org_id, ou_name, contact, region, tier]   # 6 cols -> metadata.reporter.*
    distinct: true   # narrow to (join key + selected cols) and de-duplicate before joining
```

- **What it does**: narrows the lookup to just the join key(s) + `select`ed columns, then applies `.distinct()` **before** the join. The unselected columns causing the extra rows are dropped first, so the remaining rows collapse to one per key.
- **Deterministic**: because it de-duplicates only *after* dropping unselected columns, identical rows merge — there is no arbitrary "which row wins" choice. Safe **only when the selected columns are identical across the duplicate rows** (i.e. the extra rows differ solely in columns you are not selecting).
- **Off by default**: without the flag the join is unchanged. Leave it unset when the lookup is already unique per key.

---

## Bronze Layer Lookups

Bronze lookups run after `preTransform` and before silver. Columns are available throughout bronze, silver, and gold.

**Order of operations:** `preTransform` → `dsl_id` (auto) → `lookups` → `postTransform` → `drop`

### Delta Table Lookup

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
        type: table
        path: security_lakehouse.geoip.ip_lookup   # fully qualified UC table
      join:
        type: left
        "on":
          - main.src_ip = lookup.ip_address
          # Multiple conditions are ANDed together:
          # - main.source = lookup.source
          # Simple form (same column name in both tables):
          # - src_ip
      select:
        - country_code
        - city
        - asn
      prefix: "src_geo_"
      broadcast: true
  postTransform:
    - "*"
    - "named_struct('country', src_geo_country_code, 'city', src_geo_city, 'asn', src_geo_asn) as src_geo_location"
  drop:
    - src_geo_country_code
    - src_geo_city
    - src_geo_asn
```

### CSV File Lookup

```yaml
lookups:
  - name: threat_intel
    source:
      type: csv
      path: /Volumes/security/lookups/threat_feeds.csv
      format: csv
      options:
        header: "true"
        inferSchema: "true"
    join:
      type: left
      "on":
        - main.dst_ip = lookup.indicator
    select: [threat_type, severity, feed_name]
    prefix: "threat_"
    broadcast: true
```

---

## Silver Layer Lookups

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
          select: [department, manager, office_location]
          prefix: "user_"
          broadcast: true
      fields:
        - name: user_department
          from: user_department   # reference with prefix
        - name: user_manager
          from: user_manager
```

---

## Using Lookup Columns in Gold

Lookup columns from bronze or silver are available by name in gold `from` and `expr`:

```yaml
gold:
  - name: network_activity
    input: firewall_logs_silver
    fields:
      - name: src_endpoint.ip
        from: src_ip
      - name: src_endpoint.location.country
        from: src_geo_country_code      # bronze lookup column
      - name: src_endpoint.location.city
        from: src_geo_city              # bronze lookup column
      - name: enrichments
        expr: |
          CASE
            WHEN src_geo_asn IS NOT NULL THEN
              ARRAY(NAMED_STRUCT('name', 'ASN', 'type', 'Network', 'value', CAST(src_geo_asn AS STRING)))
            ELSE NULL
          END
```

---

## Multiple Lookups

Multiple lookups on the same table are processed in order:

```yaml
bronze:
  lookups:
    - name: src_geoip
      source:
        type: table
        path: security.geoip.ip_lookup
      join:
        type: left
        "on":
          - main.src_ip = lookup.ip
      select: [country_code, city]
      prefix: "src_geo_"
      broadcast: true
    - name: dst_geoip
      source:
        type: table
        path: security.geoip.ip_lookup
      join:
        type: left
        "on":
          - main.dst_ip = lookup.ip
      select: [country_code, city]
      prefix: "dst_geo_"
      broadcast: true
```

---

## Data Policy Lookup (VARIANT)

Attach per-feed org context from a lookup table. The join key (`feed_id`) is extracted from the S3/volume path prefix using `REGEXP_EXTRACT` — no extra bronze column needed. See `vault/lookups/data_policy_lookup.sql` for the DDL and INSERT/MERGE patterns.

**Lookup table schema:** `feed_id STRING, data_policy VARIANT`

**Variant fields:** `service`, `org_name`, `org_unit`, `org_abbr`, `org_id`, `org_type`

### Bronze join

```yaml
bronze:
  lookups:
    - name: data_policy
      source:
        type: table
        path: <catalog>.<schema>.data_policy   # CHANGE ME
      join:
        type: left
        "on":
          - REGEXP_EXTRACT(main._metadata.file_path, '(feed-[A-Za-z0-9_-]+)', 1) = lookup.feed_id
      select:
        - data_policy
      broadcast: true
```

No `prefix` — the column arrives in bronze as `data_policy` and is carried forward via `preserve: true`.

### Gold OCSF mapping

```yaml
    - name: metadata.log_source
      expr: try_variant_get(data_policy, '$.service', 'STRING')

    - name: metadata.reporter
      expr: |
        named_struct(
          'name', try_variant_get(data_policy, '$.org_abbr', 'STRING'),
          'uid',  CAST(NULL AS STRING),
          'org',  named_struct(
            'name',    try_variant_get(data_policy, '$.org_name', 'STRING'),
            'uid',     try_variant_get(data_policy, '$.org_id', 'STRING'),
            'ou_name', try_variant_get(data_policy, '$.org_unit', 'STRING'),
            'ou_uid',  CAST(NULL AS STRING),
            'type',    try_variant_get(data_policy, '$.org_type', 'STRING')
          )
        )

    - name: metadata.data_classifications
      expr: |
        array(named_struct(
          'confidentiality',    'Unknown',
          'confidentiality_id', CAST(0 AS INT),
          'category',           'Unknown',
          'category_id',        CAST(0 AS INT),
          'status',             CAST(NULL AS STRING),
          'status_id',          CAST(NULL AS INT),
          'uid',                CAST(NULL AS STRING),
          'labels',             CAST(NULL AS ARRAY<VARIANT>)
        ))

    - name: osint
      expr: |
        array(named_struct(
          'tlp',           CAST(NULL AS STRING),
          'labels',        CAST(NULL AS ARRAY<STRING>),
          'confidence',    CAST(NULL AS STRING),
          'confidence_id', CAST(NULL AS INT),
          'uid',           CAST(NULL AS STRING),
          'name',          CAST(NULL AS STRING)
        ))
```

See [references/9-data-policy.md](references/9-data-policy.md) for field reference, enum values, and Pattern A (inline postTransform).

---

## Best Practices

1. **Use `prefix` to prevent name conflicts** — optional, but recommended when lookup column names could collide with existing columns
2. **Set `broadcast: true` for small lookups** (< 2GB) — significant performance improvement for stream-static joins
3. **Bronze lookups are more efficient** when enrichment is needed in multiple downstream layers
4. **Silver lookups** when the enrichment key is only available after silver parsing (e.g., after REGEXP_EXTRACT)
5. **Use `select`** to limit which lookup columns are included — avoids pulling in unnecessary data
6. **Prefer Delta tables** over CSV for production lookups — better performance and schema management
7. **Use `postTransform` + `drop`** after bronze lookups to build structs from prefixed columns and clean up
