# DSL Lite — Data Policy

`data_policy` is an optional bronze-layer STRUCT declared in `postTransform` that carries organization context and data classification through Silver to Gold, where it fans out to native OCSF metadata fields.

Designed for enterprise deployments where every record must be tagged with the owning organization, classification level, and PII flags.

---

## Agent Toggle

When building or modifying a preset, ask the user:

> "Does this preset require a `data_policy` block for organization context and data classification (org name/ID/type, confidentiality level, PII flags)?"

Only add `data_policy` if the user confirms. It is **off by default**.

---

## Bronze postTransform Block

Add to `bronze:` in `preset.yaml`. Fill in all `<placeholders>` — do not leave angle brackets in a committed preset.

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
        'category_id',        <1|2|3|4|5|6|99>,
      ) as data_policy"
```

**The leading `"*"` is required** — `postTransform` runs as a single `selectExpr`
that replaces the dataframe with the listed expressions. Without `"*"`, the
output would contain only `data_policy`, dropping `dsl_id`, `time`, `data`, and
all other bronze columns.

---

## Multi-input ingestion

When `autoloader.inputs` lists multiple paths and they belong to **different**
organizations or have different classifications (e.g. multi-org, multi-tenant),
a single hardcoded `data_policy` doesn't fit — it would tag every row with the
same policy regardless of source.

**Pattern A: Path-aware `data_policy` via CASE on `_metadata.file_path`**

Branch on the source path inside the postTransform expression so each input
path emits a different `data_policy` struct:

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
          'confidentiality',    'Private',
          'confidentiality_id', 5,
          'category',           'Security',
          'category_id',        6
        )
      END as data_policy
```

**All branches must emit the same struct shape** — every `named_struct` in the
CASE must have identical field names and types so Spark can resolve a single
output schema. Mixing struct shapes across branches will fail at analysis time.

**Pattern B: One preset per policy**

When the policies differ enough that a CASE is unwieldy (different consent
flags, different regulated categories, different reporters), split into separate
presets — `okta/system_log_org_a/`, `okta/system_log_org_b/` — each with
a single input path and its own hardcoded `data_policy`. Both presets can write
to the same OCSF gold table (gold is shaped by the OCSF class, not the source).

Choose A when the only thing varying is org context. Choose B when policies
diverge meaningfully (different ingestion schedules, different retention,
different audit boundaries).

---

## Gold OCSF Mapping Block

Add this block to **every gold table** in the preset. It is identical across all gold tables — copy-paste once per table.

```yaml
    # ── data_policy → OCSF metadata ─────────────────────────────────────────
    - name: metadata.reporter
      expr: "named_struct(
        'name', data_policy.service,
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

- **`postTransform` is the right place** — `data_policy` is static per preset, declared once at bronze and carried forward automatically via `utils.unreferencedColumns.preserve: true` in silver
- **Do NOT re-declare `data_policy` in silver `fields:`** — `preserve: true` carries it automatically
- **Gold mapping block is identical across all gold tables** — copy-paste into every table's `fields:` block
- **All `<placeholders>` must be filled** before committing — angle brackets in a live preset are a bug
- **`metadata.reporter.org.type` is a non-OCSF extension** — bundled with org for logical grouping
- **`metadata.data_classifications` is a typed STRUCT in the DDL** — write the struct directly, do not wrap in `array()`
- **`confidentiality: "Unclassified"` uses `confidentiality_id: 1`** — `confidentiality_id: 1` is the closest OCSF enum value
