# DSL Lite — Data Policy

`data_policy` carries organization context and data classification through Silver to Gold, where it fans out to `metadata.reporter` and `metadata.data_classifications` in OCSF.

Two patterns exist — choose based on whether the preset ships with or without hardcoded org data:

| | Pattern A: Inline | Pattern B: Lookup Table |
|---|---|---|
| Org data location | Hardcoded in `postTransform` | Lookup table (`feed_id → data_policy VARIANT`) |
| Best for | Single-org, fixed-policy presets | Multi-org or deployable presets |
| Gold access | `data_policy.field` | `try_variant_get(data_policy, '$.field', 'TYPE')` |

---

## Agent Toggle

When building or modifying a preset, ask the user:

> "Does this preset require a `data_policy` block for organization context and data classification? If so, use **Pattern A** (inline, single-org) or **Pattern B** (lookup table, multi-org or no hardcoded org data)?"

Only add `data_policy` if the user confirms. It is **off by default**.

---

## Pattern A: Inline postTransform

Hardcode org and classification directly in `bronze.postTransform`. Best when the policy is fixed and the preset is not shared across orgs.

### Bronze block

Add to `bronze:` in `preset.yaml`. Fill all `<placeholders>` — do not leave angle brackets in a committed preset.

```yaml
bronze:
  postTransform:
    - "*"
    - "named_struct(
        'service',            '<source>_<source_type>',
        'org_name',           '<Organization Full Name>',
        'org_id',             '<ORG-ID>',
        'org_type',           '<internal|external|partner|vendor>',
        'ou_name',            '<Org Unit Name or CAST(NULL AS STRING)>',
        'ou_uid',             '<Org Unit ID or CAST(NULL AS STRING)>',
        'confidentiality',    '<Unclassified|Confidential|Secret|Top Secret|Private|Restricted|Other>',
        'confidentiality_id', <1|2|3|4|5|6|99>,
        'category',           '<Personal|Governmental|Financial|Business|Military and Law Enforcement|Security|Other>',
        'category_id',        <1|2|3|4|5|6|99>
      ) as data_policy"
```

**The leading `"*"` is required** — `postTransform` replaces the dataframe with the listed expressions. Without `"*"`, all bronze columns are dropped.

### Multi-input: CASE on file_path

When `autoloader.inputs` lists multiple paths belonging to **different** orgs, branch on `_metadata.file_path`. **All branches must emit the same struct shape** — identical field names and types in every `named_struct`.

```yaml
autoloader:
  inputs:
    - /Volumes/security/raw/okta/system_log/org-a/
    - /Volumes/security/raw/okta/system_log/org-b/

bronze:
  postTransform:
    - "*"
    - |
      CASE
        WHEN _metadata.file_path RLIKE '/org-a/' THEN named_struct(
          'service',            'okta_system_log',
          'org_name',           'Org A',
          'org_id',             'ORG-A-001',
          'org_type',           'internal',
          'ou_name',            CAST(NULL AS STRING),
          'ou_uid',             CAST(NULL AS STRING),
          'confidentiality',    'Confidential',
          'confidentiality_id', 2,
          'category',           'Security',
          'category_id',        6
        )
        WHEN _metadata.file_path RLIKE '/org-b/' THEN named_struct(
          'service',            'okta_system_log',
          'org_name',           'Org B',
          'org_id',             'ORG-B-007',
          'org_type',           'partner',
          'ou_name',            CAST(NULL AS STRING),
          'ou_uid',             CAST(NULL AS STRING),
          'confidentiality',    'Private',
          'confidentiality_id', 5,
          'category',           'Security',
          'category_id',        6
        )
      END as data_policy
```

### Multi-input: One preset per org

When policies diverge meaningfully (different retention, different audit boundaries), split into separate presets — `okta/system_log_org_a/`, `okta/system_log_org_b/` — each with a single input path and its own hardcoded `data_policy`. Both presets can write to the same OCSF gold table.

### Gold OCSF mapping (Pattern A)

Struct fields are accessed with dot notation. Copy-paste into every gold table's `fields:` block.

```yaml
    # ── data_policy → OCSF metadata ─────────────────────────────────────────
    - name: metadata.reporter
      expr: "named_struct(
        'name', data_policy.service,
        'uid',  CAST(NULL AS STRING),
        'org',  named_struct(
          'name',    data_policy.org_name,
          'uid',     data_policy.org_id,
          'ou_name', data_policy.ou_name,
          'ou_uid',  data_policy.ou_uid,
          'type',    data_policy.org_type
        )
      )"

    - name: metadata.data_classifications
      expr: "named_struct(
        'confidentiality',    data_policy.confidentiality,
        'confidentiality_id', data_policy.confidentiality_id,
        'category',           data_policy.category,
        'category_id',        data_policy.category_id,
        'status',             CAST(NULL AS STRING),
        'status_id',          CAST(NULL AS INT),
        'uid',                CAST(NULL AS STRING)
      )"
```

---

## Pattern B: Lookup Table

Stores policy in a Delta lookup table keyed by `feed_id` (a prefix in the S3/volume path). The preset ships with no hardcoded org data; policy is managed in the lookup table instead.

**Lookup table schema:** `feed_id STRING, data_policy VARIANT`

DDL: `vault/lookups/data_policy_lookup.sql` — Sample rows: `vault/lookups/data_policy_sample.json`

### Bronze lookup join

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

No `prefix` — the column arrives as `data_policy` VARIANT and is carried forward via `preserve: true`.

### Gold OCSF mapping (Pattern B)

VARIANT fields are accessed with `try_variant_get`. Copy-paste into every gold table's `fields:` block.

```yaml
    # ── data_policy → OCSF metadata ─────────────────────────────────────────
    - name: metadata.reporter
      expr: |
        named_struct(
          'name', try_variant_get(data_policy, '$.service', 'STRING'),
          'uid',  CAST(NULL AS STRING),
          'org',  named_struct(
            'name',    try_variant_get(data_policy, '$.org_name', 'STRING'),
            'uid',     try_variant_get(data_policy, '$.org_id', 'STRING'),
            'ou_name', try_variant_get(data_policy, '$.ou_name', 'STRING'),
            'ou_uid',  try_variant_get(data_policy, '$.ou_uid', 'STRING'),
            'type',    try_variant_get(data_policy, '$.org_type', 'STRING')
          )
        )

    - name: metadata.data_classifications
      expr: |
        named_struct(
          'confidentiality',    try_variant_get(data_policy, '$.confidentiality', 'STRING'),
          'confidentiality_id', TRY_CAST(try_variant_get(data_policy, '$.confidentiality_id', 'STRING') AS INT),
          'category',           try_variant_get(data_policy, '$.category', 'STRING'),
          'category_id',        TRY_CAST(try_variant_get(data_policy, '$.category_id', 'STRING') AS INT),
          'status',             CAST(NULL AS STRING),
          'status_id',          CAST(NULL AS INT),
          'uid',                CAST(NULL AS STRING)
        )
```

---

## Field Reference

| `data_policy` field | OCSF path | Type | Notes |
|---|---|---|---|
| `service` | `metadata.reporter.name` | STRING | e.g. `"okta_system_log"` |
| `org_name` | `metadata.reporter.org.name` | STRING | Full organization name |
| `org_id` | `metadata.reporter.org.uid` | STRING | Organization identifier |
| `ou_name` | `metadata.reporter.org.ou_name` | STRING | Org unit name — `CAST(NULL AS STRING)` if unknown |
| `ou_uid` | `metadata.reporter.org.ou_uid` | STRING | Org unit identifier — `CAST(NULL AS STRING)` if unknown |
| `org_type` | `metadata.reporter.org.type` | STRING | Extended field — bundled with org |
| `confidentiality` | `metadata.data_classifications.confidentiality` | STRING | Human-readable label |
| `confidentiality_id` | `metadata.data_classifications.confidentiality_id` | INT | OCSF enum 1–6, 99 |
| `category` | `metadata.data_classifications.category` | STRING | Human-readable label |
| `category_id` | `metadata.data_classifications.category_id` | INT | OCSF enum 1–6, 99 |
| *(hardcoded NULL)* | `metadata.data_classifications.status` | STRING | Classification job status — `CAST(NULL AS STRING)` in streaming presets |
| *(hardcoded NULL)* | `metadata.data_classifications.status_id` | INT | Classification job status ID — `CAST(NULL AS INT)` in streaming presets |
| *(hardcoded NULL)* | `metadata.data_classifications.uid` | STRING | Classification job UID — `CAST(NULL AS STRING)` in streaming presets |

---

## Enum Reference

### confidentiality / confidentiality_id

| confidentiality_id | confidentiality |
|---|---|
| 1 | Unclassified |
| 2 | Confidential |
| 3 | Secret |
| 4 | Top Secret |
| 5 | Private |
| 6 | Restricted |
| 99 | Other |

### category / category_id

| category_id | category |
|---|---|
| 1 | Personal |
| 2 | Governmental |
| 3 | Financial |
| 4 | Business |
| 5 | Military and Law Enforcement |
| 6 | Security |
| 99 | Other |

### org_type (free-form string)

| Value | Description |
|---|---|
| `internal` | Internal business unit or division |
| `external` | External organization |
| `partner` | Partner organization |
| `vendor` | Third-party vendor |

---

## Critical Rules

- **Pattern A: `postTransform` is the right place** — `data_policy` is static per preset, declared once at bronze and carried forward via `utils.unreferencedColumns.preserve: true` in silver
- **Pattern B: no `prefix`** — the lookup column arrives as `data_policy` VARIANT; carried forward automatically via `preserve: true`
- **Do NOT re-declare `data_policy` in silver `fields:`** — `preserve: true` carries it automatically in both patterns
- **Gold mapping block is identical across all gold tables** — copy-paste into every table's `fields:` block
- **Pattern A: all `<placeholders>` must be filled** before committing — angle brackets in a live preset are a bug
- **Pattern A: all CASE branches must emit the same struct shape** — identical field names and types or Spark fails at analysis time
- **`metadata.reporter.org.type` is a non-OCSF extension** — bundled with org for logical grouping
- **`metadata.data_classifications` is a typed STRUCT in the DDL** — write the struct directly, do not wrap in `array()`
- **Pattern B: use `TRY_CAST` for integer fields** — `try_variant_get` returns STRING; wrap with `TRY_CAST(... AS INT)` for `confidentiality_id` and `category_id`
