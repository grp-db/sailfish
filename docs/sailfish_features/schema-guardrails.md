# Sailfish — Schema Guardrails (Data Contracts and Quarantine)

How to keep silver and OCSF gold clean when the landing zone delivers things a preset wasn't built for: another file format, another log type, files with no extension, and no data contract from the provider.

Related: [Best Practices 1.4 — untrusted landing zones](../best-practices.md#14-when-the-landing-zone-cant-be-trusted-undeclared-deliveries) · Full pattern and per-format contracts: [sailfish skill — Schema Guardrails](../../.agents/skills/sailfish/references/10-schema-guardrails.md)

## Contents

- [The problem](#the-problem)
- [The guardrail](#the-guardrail)
- [Contracts by format](#contracts-by-format)
- [Alerting on quarantine](#alerting-on-quarantine)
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

## Alerting on quarantine

[`bundles/guardrails/`](../../bundles/guardrails/databricks.yml) deploys one SQL alert that fires when any row failed a record contract, across every `*_quarantine` table in the lakehouse. Deploy it once per workspace:

```bash
cd bundles/guardrails
databricks bundle deploy -t prd --var warehouse_id=<id> --var alert_email=secops@example.com
databricks bundle run sailfish_guardrails_views -t prd    # first run creates the views
```

- **How it works:** an hourly job ([`notebooks/guardrails/quarantine_views.py`](../../notebooks/guardrails/quarantine_views.py)) finds every quarantine table through `system.information_schema` and recreates three views in the ops schema (default `sailfish.ops`). It reads no data and runs nothing per table, so it costs the same with 5 presets or 500. The alert's query reads the quarantine tables when it evaluates. They're normally empty, so that's cheap, and it means the alert is current even between job runs.
- **What the email says:** one line per table, feed (`source` / `sourcetype`) and content kind, largest first: row count, first and last seen, and a sample file. Content kind tells you what arrived: `json_in_csv` is JSON read by a CSV preset; `variant_scalar` is text or CSV read by a JSON preset (the `data = 2` case).
- **When it fires and clears:** it fires when any row in the last `lookback_hours` (default 24) failed a contract, emails once per incident, and emails again when it clears. In `dev` / `stg` the job and the alert deploy paused.
- **Views** (in `<ops_catalog>.<ops_schema_name>`): `guardrails_alert_quarantine` (one row: `findings`, `detail`; what the alert reads), `guardrails_quarantine_recent` (every recent quarantined row with file, content kind and a payload sample: start triage here), and `guardrails_contract_coverage` (each `*_silver` table and whether a matching `*_quarantine` exists).
- **Variables:** `warehouse_id` and `alert_email` are required. Optional: `catalogs` (blank = every catalog the job can see), `ops_catalog` / `ops_schema_name`, `exclude_table_regex`, `lookback_hours`, `min_tables` (default 1: the job fails if it finds no quarantine table, because a missing grant would otherwise look like "nothing quarantined"; set 0 until your first contract ships), `views_cron` / `alert_cron`.
- **Permissions:** the job's run identity (a service principal in prd) needs read on `system.information_schema`, `SELECT` on the quarantine tables, and `USE` / `CREATE` on the ops schema.
- **What it can't see:** files the bronze reader drops entirely never reach quarantine. This happens when a file doesn't match the bronze explode, e.g. a CloudTrail file with no `Records`. Watch bronze volume per feed for that, or ask the landing-zone team to monitor delivery. A preset without a record contract has no quarantine table, so check `guardrails_contract_coverage`.

## Operating the quarantine

- **Alert:** see [Alerting on quarantine](#alerting-on-quarantine).
- **Triage:** group the quarantine by `_metadata.file_path` to see which files, and which upstream, sent what.
- **Replay from the files, not the rows:** the reader may have mis-parsed the record before it was quarantined. Move the listed files to the landing prefix of the preset that owns them, then fix the delivery upstream.
- **Retention:** quarantine is an ordinary silver table; delete triaged rows past your retention window.

Queries for each: [skill reference — Operating the quarantine](../../.agents/skills/sailfish/references/10-schema-guardrails.md#operating-the-quarantine).

## Three levels of defense

1. **Delivery contract upstream:** format, delivery method, log type per prefix, filename pattern, and notice before changes. One landing prefix per source × format × delivery method ([Best Practices 1.4](../best-practices.md#14-when-the-landing-zone-cant-be-trusted-undeclared-deliveries)).
2. **Record contract + quarantine per preset** (this guide): keeps silver and gold clean whatever arrives.
3. **Quarantine alert** (`bundles/guardrails/`): flags any contract-failing row across the lakehouse within the hour ([Alerting on quarantine](#alerting-on-quarantine)). Feed volume, freshness and delivery monitoring belong to whoever runs the landing zone and collection.
