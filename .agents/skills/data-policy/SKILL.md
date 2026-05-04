---
name: data-policy
description: >
  Add a data_policy block to DSL Lite presets for government and enterprise deployments
  that require organization context, data classification, and PII/PCII tracking.
  Use when the user mentions data policy, org name/id/type, confidentiality levels,
  contains_pii, contains_pcii, government agency tagging, or OCSF data classification.
  Generates the bronze postTransform block and gold OCSF mapping fields.
---

# DSL Lite Data Policy

## What Is data_policy

`data_policy` is a bronze-layer STRUCT declared in `postTransform` that carries
organization context and data classification through Silver to Gold, where it fans
out to native OCSF metadata fields.

It is designed for government and enterprise deployments where every record must be
tagged with the owning organization, classification level, and PII/PCII flags.

---

## Agent Toggle

When building or modifying a preset, ask the user:

> "Does this preset require a `data_policy` block for organization context and data
> classification (org name/ID/type, confidentiality level, PII/PCII flags)?"

Only add `data_policy` if the user confirms. It is **off by default**.

---

## Bronze postTransform Block

Add to `bronze:` in `preset.yaml`. Fill in all `<placeholders>` — do not leave
angle brackets in a committed preset.

```yaml
bronze:
  postTransform:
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

See [references/enums.md](references/enums.md) for full enum tables.

---

## Gold OCSF Mapping Block

Add this block to **every gold table** in the preset. It is identical across all
gold tables — copy-paste once per table.

```yaml
    # ── data_policy → OCSF metadata ─────────────────────────────────────────
    - name: metadata.source
      from: data_policy.service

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
| `service` | `metadata.source` + `metadata.reporter.name` | STRING | e.g. `"okta_system_log"` |
| `org_name` | `metadata.reporter.org.name` | STRING | Full agency name |
| `org_id` | `metadata.reporter.org.uid` | STRING | Agency identifier |
| `org_type` | `metadata.reporter.org.type` | STRING | Extended field — bundled with org |
| `confidentiality` | `metadata.data_classifications.confidentiality` | STRING | Human-readable label |
| `confidentiality_id` | `metadata.data_classifications.confidentiality_id` | INT | OCSF enum 1–6, 99 |
| `category` | `metadata.data_classifications.category` | STRING | Human-readable label |
| `category_id` | `metadata.data_classifications.category_id` | INT | OCSF enum 1–6, 99 |
| `contains_pii` | `metadata.data_classifications.contains_pii` | BOOLEAN | Extended field — no native OCSF equivalent |
| `contains_pcii` | `metadata.data_classifications.contains_pcii` | BOOLEAN | Extended field — no native OCSF equivalent |

---

## Critical Rules

- **`postTransform` is the right place** — `data_policy` is static per preset, declared once at bronze and carried forward automatically via `utils.unreferencedColumns.preserve: true` in silver
- **Do NOT re-declare `data_policy` in silver `fields:`** — `preserve: true` carries it automatically
- **Gold mapping block is identical across all gold tables** — copy-paste into every table's `fields:` block
- **All `<placeholders>` must be filled** before committing — angle brackets in a live preset are a bug
- **`metadata.reporter.org.type` is a non-OCSF extension** — `org_type` is bundled with org for logical grouping
- **`contains_pii` and `contains_pcii` are non-OCSF extensions** — extended into `metadata.data_classifications` alongside the native classification fields for logical grouping
- **`metadata.data_classifications` is a typed STRUCT in the DDL** — write the struct directly, do not wrap in `array()`
- **`confidentiality: "Unclassified"` uses `confidentiality_id: 1`** — "Unclassified" is the correct gov label; `confidentiality_id: 1` (Not Confidential) is the closest OCSF enum value
