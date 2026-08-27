# Sailfish — Data Policy

`data_policy` carries organization context through Silver to Gold, where it fans out to `metadata.log_source` and `metadata.reporter` in OCSF.

Three patterns exist — choose based on whether the preset ships with hardcoded org data and whether a bronze lookup join is needed:

| | Pattern A: Inline | Pattern B: Lookup Table | Pattern C: Gold-only literals |
|---|---|---|---|
| Org data location | Hardcoded in `postTransform` | Lookup table (`feed_id → data_policy VARIANT`) | Hardcoded directly in gold `fields:` |
| Bronze change | Yes — adds `data_policy` struct via `postTransform` | Yes — adds `data_policy` VARIANT via `lookups` | None |
| Best for | Single-org, fixed-policy presets | Multi-org or deployable presets | No `data_policy` column wanted; values go straight to gold |
| Gold access | `data_policy.field` | `try_variant_get(data_policy, '$.field', 'TYPE')` | String literals inline |

---

## Agent Toggle

When building or modifying a preset, ask the user:

> "Does this preset require org context fields (`metadata.log_source`, `metadata.reporter`, `metadata.data_classifications`, `osint`) in gold? If so, which pattern — **Pattern A** (inline postTransform), **Pattern B** (lookup table), or **Pattern C** (no `data_policy` column, values hardcoded directly in gold)?"

Only add these fields if the user confirms. They are **off by default**.

---

## Pattern A: Inline postTransform

Hardcode org data directly in `bronze.postTransform`. Best when the policy is fixed and the preset is not shared across orgs.

### Bronze block

Add to `bronze:` in `preset.yaml`. Fill all `<placeholders>` — do not leave angle brackets in a committed preset.

```yaml
bronze:
  postTransform:
    - "*"
    - "named_struct(
        'service',  '<Service>',
        'org_name', '<Org Name>',
        'org_unit', '<Org Unit>',
        'org_abbr', '<Org-Unit Abbreviation>',
        'org_id',   '<Org ID>',
        'org_type', '<Org Type>'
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
          'service',  'okta_system_log',
          'org_name', 'Org A',
          'org_unit', 'Security Operations',
          'org_abbr', 'orga-sec',
          'org_id',   'ORG-A-001',
          'org_type', 'internal'
        )
        WHEN _metadata.file_path RLIKE '/org-b/' THEN named_struct(
          'service',  'okta_system_log',
          'org_name', 'Org B',
          'org_unit', 'IT Security',
          'org_abbr', 'orgb-it',
          'org_id',   'ORG-B-007',
          'org_type', 'partner'
        )
      END as data_policy
```

### Multi-input: One preset per org

When policies diverge meaningfully (different retention, different audit boundaries), split into separate presets — `okta/system_log_org_a/`, `okta/system_log_org_b/` — each with a single input path and its own hardcoded `data_policy`. Both presets can write to the same OCSF gold table.

### Gold OCSF mapping (Pattern A)

Struct fields are accessed with dot notation. Copy-paste into every gold table's `fields:` block.

```yaml
    # ── data_policy → OCSF metadata ─────────────────────────────────────────
    - name: metadata.log_source
      expr: data_policy.service

    - name: metadata.reporter
      expr: "named_struct(
        'name', data_policy.org_abbr,
        'uid',  CAST(NULL AS STRING),
        'org',  named_struct(
          'name',    data_policy.org_name,
          'uid',     data_policy.org_id,
          'ou_name', data_policy.org_unit,
          'ou_uid',  CAST(NULL AS STRING),
          'type',    data_policy.org_type
        )
      )"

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

---

## Pattern B: Lookup Table

Stores policy in a Delta lookup table keyed by `feed_id` (a prefix in the S3/volume path). The preset ships with no hardcoded org data; policy is managed in the lookup table instead.

**Lookup table schema:** `feed_id STRING, data_policy VARIANT`

DDL + INSERT example: `vault/lookups/data_policy_lookup.sql`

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

To also store `feed_id` as a bronze column (useful for debugging and simplifying the join), add to `preTransform`:

```yaml
      - REGEXP_EXTRACT(_metadata.file_path, '(feed-[A-Za-z0-9_-]+)', 1) AS feed_id
```

Then simplify the join condition to `main.feed_id = lookup.feed_id`.

### Gold OCSF mapping (Pattern B)

VARIANT fields are accessed with `try_variant_get`. Copy-paste into every gold table's `fields:` block.

```yaml
    # ── data_policy → OCSF metadata ─────────────────────────────────────────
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

---

## Pattern C: Gold-only Literals

No `data_policy` column in bronze or silver. Org values are hardcoded directly in the gold `fields:` block as string literals. No bronze or silver changes needed.

### Gold OCSF mapping (Pattern C)

```yaml
    # ── data_policy → OCSF metadata ─────────────────────────────────────────
    - name: metadata.log_source
      literal: <Service>

    - name: metadata.reporter
      expr: |
        named_struct(
          'name', '<Org Abbr>',
          'uid',  CAST(NULL AS STRING),
          'org',  named_struct(
            'name',    '<Org Name>',
            'uid',     '<Org ID>',
            'ou_name', '<Org Unit>',
            'ou_uid',  CAST(NULL AS STRING),
            'type',    '<Org Type>'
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

Fill all `<placeholders>` — do not leave angle brackets in a committed preset.

`metadata.data_classifications` and `osint` are optional — omit them if the customer does not need those columns populated (they will remain NULL in the table). If included, the `array(named_struct(...))` shape is required to match the DDL regardless of whether the values are meaningful.

### Multi-feed variant (Pattern C)

When ingesting multiple feeds with different org data, `feed_id` must be captured in `preTransform` (see Pattern B note above) and carried through silver via `preserve: true`. Gold then branches on `feed_id` using CASE. **All CASE branches must emit the same struct shape.**

```yaml
    - name: metadata.log_source
      expr: |
        CASE feed_id
          WHEN 'feed-abc' THEN 'service-a'
          WHEN 'feed-def' THEN 'service-b'
        END

    - name: metadata.reporter
      expr: |
        CASE feed_id
          WHEN 'feed-abc' THEN named_struct(
            'name', '<Org A Abbr>',
            'uid',  CAST(NULL AS STRING),
            'org',  named_struct(
              'name',    '<Org A Name>',
              'uid',     '<Org A ID>',
              'ou_name', '<Org A Unit>',
              'ou_uid',  CAST(NULL AS STRING),
              'type',    '<Org A Type>'
            )
          )
          WHEN 'feed-def' THEN named_struct(
            'name', '<Org B Abbr>',
            'uid',  CAST(NULL AS STRING),
            'org',  named_struct(
              'name',    '<Org B Name>',
              'uid',     '<Org B ID>',
              'ou_name', '<Org B Unit>',
              'ou_uid',  CAST(NULL AS STRING),
              'type',    '<Org B Type>'
            )
          )
        END

    - name: metadata.data_classifications
      expr: |
        CASE feed_id
          WHEN 'feed-abc' THEN array(named_struct(
            'confidentiality',    'Confidential',
            'confidentiality_id', CAST(2 AS INT),
            'category',           'Unknown',
            'category_id',        CAST(0 AS INT),
            'status',             CAST(NULL AS STRING),
            'status_id',          CAST(NULL AS INT),
            'uid',                CAST(NULL AS STRING),
            'labels',             CAST(NULL AS ARRAY<VARIANT>)
          ))
          WHEN 'feed-def' THEN array(named_struct(
            'confidentiality',    'Unknown',
            'confidentiality_id', CAST(0 AS INT),
            'category',           'Unknown',
            'category_id',        CAST(0 AS INT),
            'status',             CAST(NULL AS STRING),
            'status_id',          CAST(NULL AS INT),
            'uid',                CAST(NULL AS STRING),
            'labels',             CAST(NULL AS ARRAY<VARIANT>)
          ))
        END

    - name: osint
      expr: |
        CASE feed_id
          WHEN 'feed-abc' THEN array(named_struct(
            'tlp',           'TLP:AMBER',
            'labels',        CAST(NULL AS ARRAY<STRING>),
            'confidence',    CAST(NULL AS STRING),
            'confidence_id', CAST(NULL AS INT),
            'uid',           CAST(NULL AS STRING),
            'name',          CAST(NULL AS STRING)
          ))
          WHEN 'feed-def' THEN array(named_struct(
            'tlp',           'TLP:RED',
            'labels',        CAST(NULL AS ARRAY<STRING>),
            'confidence',    CAST(NULL AS STRING),
            'confidence_id', CAST(NULL AS INT),
            'uid',           CAST(NULL AS STRING),
            'name',          CAST(NULL AS STRING)
          ))
        END
```

For more than 2-3 feeds this becomes verbose — Pattern B (lookup table) is significantly cleaner at scale.

---

## Field Reference

| `data_policy` field | `metadata` path | Type | Notes |
|---|---|---|---|
| `service` | `metadata.log_source` | STRING | Service or program owning the feed |
| `org_abbr` | `metadata.reporter.name` | STRING | Org+unit abbreviation (e.g. `dos-ds`) |
| `org_name` | `metadata.reporter.org.name` | STRING | Full organization name |
| `org_unit` | `metadata.reporter.org.ou_name` | STRING | Org unit name |
| `org_id` | `metadata.reporter.org.uid` | STRING | Organization identifier |
| `org_type` | `metadata.reporter.org.type` | STRING | Org relationship type |
| *(hardcoded NULL)* | `metadata.reporter.uid` | STRING | `CAST(NULL AS STRING)` |
| *(hardcoded NULL)* | `metadata.reporter.org.ou_uid` | STRING | `CAST(NULL AS STRING)` — reserved for future use |

---

## org_type Reference

| Value | Description |
|---|---|
| `internal` | Internal business unit or division |
| `external` | External organization |
| `partner` | Partner organization |
| `vendor` | Third-party vendor |

---

## confidentiality / confidentiality_id Reference

| confidentiality_id | confidentiality |
|---|---|
| 0 | Unknown |
| 1 | Not Confidential |
| 2 | Confidential |
| 3 | Secret |
| 4 | Top Secret |
| 5 | Private |
| 6 | Restricted |
| 99 | Other |

---

## category / category_id Reference

| category_id | category |
|---|---|
| 0 | Unknown |
| 1 | Personal |
| 2 | Governmental |
| 3 | Financial |
| 4 | Business |
| 5 | Military and Law Enforcement |
| 6 | Security |
| 99 | Other |

---

## TLP Reference

| Value | Description |
|---|---|
| `TLP:CLEAR` | No restriction — information may be shared publicly |
| `TLP:GREEN` | Community-wide — share within the cybersecurity/defense community, not publicly |
| `TLP:AMBER` | Limited — share on a need-to-know basis within the organization and its clients |
| `TLP:AMBER+STRICT` | Organization only — do not share with clients |
| `TLP:RED` | Recipients only — no further disclosure permitted |

---

## Critical Rules

- **Pattern A: `postTransform` is the right place** — `data_policy` is static per preset, declared once at bronze and carried forward via `utils.unreferencedColumns.preserve: true` in silver
- **Pattern B: no `prefix`** — the lookup column arrives as `data_policy` VARIANT; carried forward automatically via `preserve: true`
- **Pattern C: no bronze or silver changes** — values go directly into gold `fields:` as literals; no `data_policy` column exists anywhere
- **Do NOT re-declare `data_policy` in silver `fields:`** — `preserve: true` carries it automatically in Patterns A and B
- **Gold mapping block is identical across all gold tables** — copy-paste into every table's `fields:` block
- **Patterns A and C: all `<placeholders>` must be filled** before committing — angle brackets in a live preset are a bug
- **Pattern A: all CASE branches must emit the same struct shape** — identical field names and types or Spark fails at analysis time
- **`metadata.reporter.org.type` is a non-OCSF extension** — bundled with org for logical grouping
- **`ou_uid` is always `CAST(NULL AS STRING)`** — reserved in the DDL but not populated from data_policy
