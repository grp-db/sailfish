# DSL Lite — Data Policy

`data_policy` is an optional bronze-layer STRUCT declared in `postTransform` that carries organization context and data classification through Silver to Gold, where it fans out to native OCSF metadata fields.

Designed for government and enterprise deployments where every record must be tagged with the owning organization, classification level, and PII/PCII flags.

---

## Agent Toggle

When building or modifying a preset, ask the user:

> "Does this preset require a `data_policy` block for organization context and data classification (org name/ID/type, confidentiality level, PII/PCII flags)?"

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
        'org_type',           '<federal|state|local|military|intelligence|law_enforcement>',
        'confidentiality',    '<Unclassified|Confidential|Secret|Top Secret|Private|Restricted|Other>',
        'confidentiality_id', <1|2|3|4|5|6|99>,
        'category',           '<Personal|Governmental|Financial|Business|Military and Law Enforcement|Security|Other>',
        'category_id',        <1|2|3|4|5|6|99>,
        'contains_pii',       <true|false>,
        'contains_pcii',      <true|false>
      ) as data_policy"
```

**The leading `"*"` is required** — `postTransform` runs as a single `selectExpr`
that replaces the dataframe with the listed expressions. Without `"*"`, the
output would contain only `data_policy`, dropping `dsl_id`, `time`, `data`, and
all other bronze columns.

---

## Multi-input ingestion

When `autoloader.inputs` lists multiple paths and they belong to **different**
organizations or have different classifications (e.g. multi-agency, multi-tenant),
a single hardcoded `data_policy` doesn't fit — it would tag every row with the
same policy regardless of source.

**Pattern A: Path-aware `data_policy` via CASE on `_metadata.file_path`**

Branch on the source path inside the postTransform expression so each input
path emits a different `data_policy` struct:

```yaml
autoloader:
  inputs:
    - /Volumes/security/raw/okta/system_log/agency-a/
    - /Volumes/security/raw/okta/system_log/agency-b/

bronze:
  postTransform:
    - "*"
    - |
      CASE
        WHEN _metadata.file_path RLIKE '/agency-a/' THEN named_struct(
          'service',            'okta_system_log',
          'org_name',           'Agency A',
          'org_id',             'AGENCY-A-001',
          'org_type',           'federal',
          'confidentiality',    'Confidential',
          'confidentiality_id', 2,
          'category',           'Governmental',
          'category_id',        2,
          'contains_pii',       true,
          'contains_pcii',      false
        )
        WHEN _metadata.file_path RLIKE '/agency-b/' THEN named_struct(
          'service',            'okta_system_log',
          'org_name',           'Agency B',
          'org_id',             'AGENCY-B-007',
          'org_type',           'state',
          'confidentiality',    'Unclassified',
          'confidentiality_id', 1,
          'category',           'Governmental',
          'category_id',        2,
          'contains_pii',       false,
          'contains_pcii',      false
        )
      END as data_policy
```

**All branches must emit the same struct shape** — every `named_struct` in the
CASE must have identical field names and types so Spark can resolve a single
output schema. Mixing struct shapes across branches will fail at analysis time.

**Pattern B: One preset per policy**

When the policies differ enough that a CASE is unwieldy (different consent
flags, different regulated categories, different reporters), split into separate
presets — `okta/system_log_agency_a/`, `okta/system_log_agency_b/` — each with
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
          'name', data_policy.org_name,
          'uid',  data_policy.org_id,
          'type', data_policy.org_type
        )
      )"

    - name: metadata.data_classifications
      expr: "named_struct(
        'confidentiality',    data_policy.confidentiality,
        'confidentiality_id', data_policy.confidentiality_id,
        'category',           data_policy.category,
        'category_id',        data_policy.category_id,
        'contains_pii',       data_policy.contains_pii,
        'contains_pcii',      data_policy.contains_pcii
      )"
```

---

## Field Reference

| `data_policy` field | OCSF path | Type | Notes |
|---|---|---|---|
| `service` | `metadata.reporter.name` | STRING | e.g. `"okta_system_log"` |
| `org_name` | `metadata.reporter.org.name` | STRING | Full agency name |
| `org_id` | `metadata.reporter.org.uid` | STRING | Agency identifier |
| `org_type` | `metadata.reporter.org.type` | STRING | Extended field — bundled with org |
| `confidentiality` | `metadata.data_classifications.confidentiality` | STRING | Human-readable label |
| `confidentiality_id` | `metadata.data_classifications.confidentiality_id` | INT | OCSF enum 1–6, 99 |
| `category` | `metadata.data_classifications.category` | STRING | Human-readable label |
| `category_id` | `metadata.data_classifications.category_id` | INT | OCSF enum 1–6, 99 |
| `contains_pii` | `metadata.data_classifications.contains_pii` | BOOLEAN | Extended — no native OCSF equivalent |
| `contains_pcii` | `metadata.data_classifications.contains_pcii` | BOOLEAN | Extended — no native OCSF equivalent |

---

## Enum Reference

### confidentiality / confidentiality_id

| confidentiality_id | confidentiality |
|---|---|
| 1 | Unclassified *(OCSF label is "Not Confidential" — use `"Unclassified"` for gov standard)* |
| 2 | Confidential |
| 3 | Secret |
| 4 | Top Secret |
| 5 | Private |
| 6 | Restricted |
| 99 | Other *(use for CUI, FOUO, etc.)* |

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
| `federal` | Federal government agency |
| `state` | State government agency |
| `local` | Local/municipal government |
| `military` | Military branch or command |
| `intelligence` | Intelligence community |
| `law_enforcement` | Law enforcement agency |

---

## Critical Rules

- **`postTransform` is the right place** — `data_policy` is static per preset, declared once at bronze and carried forward automatically via `utils.unreferencedColumns.preserve: true` in silver
- **Do NOT re-declare `data_policy` in silver `fields:`** — `preserve: true` carries it automatically
- **Gold mapping block is identical across all gold tables** — copy-paste into every table's `fields:` block
- **All `<placeholders>` must be filled** before committing — angle brackets in a live preset are a bug
- **`metadata.reporter.org.type` is a non-OCSF extension** — bundled with org for logical grouping
- **`contains_pii` and `contains_pcii` are non-OCSF extensions** — extended into `metadata.data_classifications` for logical grouping
- **`metadata.data_classifications` is a typed STRUCT in the DDL** — write the struct directly, do not wrap in `array()`
- **`confidentiality: "Unclassified"` uses `confidentiality_id: 1`** — "Unclassified" is the correct gov label; `confidentiality_id: 1` is the closest OCSF enum value
