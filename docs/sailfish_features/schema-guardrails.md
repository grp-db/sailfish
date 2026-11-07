# Sailfish — Schema Guardrails (Data Contracts and Quarantine)

How to keep silver and OCSF gold clean when the landing zone delivers things a preset wasn't built for: another file format, another log type, files with no extension, and no data contract from the provider.

Related: [Best Practices §1.4 — untrusted landing zones](../best-practices.md#14-when-the-landing-zone-cant-be-trusted-undeclared-deliveries) · [Drift Monitoring](drift-monitoring.md) · Full pattern and per-format contracts: [sailfish skill — Schema Guardrails](../../.agents/skills/sailfish/references/10-schema-guardrails.md)

## Contents

- [The problem](#the-problem)
- [The guardrail](#the-guardrail)
- [Contracts by format](#contracts-by-format)
- [Operating the quarantine](#operating-the-quarantine)
- [Three levels of defense](#three-levels-of-defense)

## The problem

Bronze stores the raw payload as VARIANT (or a raw `value` string), so it **absorbs anything**. When a provider changes delivery (a headerless VPC CSV feed starts receiving CloudWatch Logs JSON, or a second log type is dropped into the same path), nothing fails. The wrong rows flow through silver and pollute the OCSF gold tables.

The reader can't stop it. Parser modes (`PERMISSIVE`, `DROPMALFORMED`, `FAILFAST`) only react to text the parser can't make sense of, and the readers make *something* of almost any line:

- **JSON reader on CSV lines** (verified): each line silently becomes its leading value. `2 123456789012 eni-… OK` → `data = 2`, the rest discarded. That happens in every mode, with or without a `.csv` extension, batch and streaming alike.
- **CSV reader on JSON** (observed in production): each JSON line is split on the delimiter into `_c0 … _cN` junk.
- **Text reader:** every line is valid text.

File extensions don't filter either. The full behavior table, including what's verified vs. expected, is in the [skill reference](../../.agents/skills/sailfish/references/10-schema-guardrails.md#why-the-reader-wont-stop-it).

## The guardrail

Each preset carries its own **record contract**, enforced on the bronze → silver hop:

```
landing zone ──► BRONZE   keeps everything, raw (the audit trail)
                   │
                   │  record contract (per preset, silver `filter`):
                   │  "does this row look like MY log type?"
                   ├── yes ──► <name>_silver ──► gold (OCSF)   only clean rows
                   └── no  ──► <name>_quarantine               rejects, kept whole, never reach gold
```

```yaml
silver:
  transform:
    - name: aws_vpc_flowlogs_silver
      clusterBy: [time]
      # keep the contract identical to the quarantine copy (vault/validate_preset.py checks it)
      filter: >-
        coalesce(<contract>, false)
      fields: [...]
      utils: { unreferencedColumns: { preserve: true } }
    - name: aws_vpc_flowlogs_quarantine      # no fields: the whole bronze row is kept
      clusterBy: [time]
      filter: >-
        NOT coalesce(<contract>, false)
      utils: { unreferencedColumns: { preserve: true } }
```

- **Content, not names:** the contract tests the payload (`data` / `value`), never the file name.
- **Positive identification:** require what every genuine record of this log type has. Never just `data IS NOT NULL`, because a CSV line read as JSON is `data = 2`, which isn't NULL.
- **`coalesce(…, false)` in both copies,** or rows where the contract evaluates to NULL fall out of both tables.

Reference preset: [`pipelines/examples/aws/vpc_flowlogs/preset.yaml`](../../pipelines/examples/aws/vpc_flowlogs/preset.yaml).

## Contracts by format

| Format (Sailfish config) | Contract tests | Example |
|---|---|---|
| JSON / JSONL (`loadAsSingleVariant`) | the log type's identifying **keys** | CloudTrail: `eventVersion`, `eventSource`, `eventName` present |
| CSV with header (`header: "true"`) | the identifying **column names** | VPC: `srcaddr`, `dstaddr`, `action` present |
| CSV without header (positional `_cN`) | **values in key positions** (+ field count for fixed formats) | VPC v2: `_c0` numeric, `_c1` a 12-digit account, 14 fields |
| CSV with typed columns | identifying columns non-NULL **and** `_rescued_data IS NULL` | |
| Avro (`bodyField`) | the body's identifying keys / discriminator | Azure Activity: `category`, `operationName` |
| Text / syslog (`value`) | a **pattern** identifying the source | Cisco IOS: `%FACILITY-SEV-MNEMONIC:`; RFC 5424: `^<PRI>1 ` |

Ready-to-paste contracts for each, how to **sort** a feed that legitimately carries several log types, and what's possible when *file formats* are mixed in one path: [skill reference](../../.agents/skills/sailfish/references/10-schema-guardrails.md#contracts-by-format).

## Operating the quarantine

- **Alert:** the [drift monitor](drift-monitoring.md) discovers every `*_quarantine` table and fires the **Pollution** SQL alert on any quarantined row. The alert shows the share of bronze, the content kind (`json_in_csv`, `variant_scalar`, …) and a sample file.
- **Triage:** group the quarantine by `_metadata.file_path` to see which files, and which upstream, sent what.
- **Replay from the files, not the rows:** the reader may have mis-parsed the record before it was quarantined. Move the listed files to the landing prefix of the preset that owns them, then fix the delivery upstream.
- **Retention:** quarantine is an ordinary silver table; delete triaged rows past your retention window.

Queries for each: [skill reference — Operating the quarantine](../../.agents/skills/sailfish/references/10-schema-guardrails.md#operating-the-quarantine).

## Three levels of defense

1. **Delivery contract upstream:** format, delivery method, log type per prefix, filename pattern, and notice before changes. One landing prefix per source × format × delivery method ([Best Practices §1.4](../best-practices.md#14-when-the-landing-zone-cant-be-trusted-undeclared-deliveries)).
2. **Record contract + quarantine per preset** (this guide): keeps silver and gold clean whatever arrives.
3. **Drift monitor:** detects format, file-shape, key and quarantine changes across every table within the hour ([Drift Monitoring](drift-monitoring.md)).
