# Sailfish — Schema Guardrails (Data Contracts and Quarantine)

How to keep silver and OCSF gold clean when the landing zone delivers things a preset wasn't built for: another file format, another log type, files with no extension, and no data contract from the provider.

Related: [Best Practices — untrusted landing zones](../best-practices.md#when-the-landing-zone-cant-be-trusted-undeclared-deliveries) · Full pattern and per-format contracts: [sailfish skill — Schema Guardrails](../../.agents/skills/sailfish/references/10-schema-guardrails.md)

## Contents

- [The problem](#the-problem)
- [The guardrail](#the-guardrail)
  - [Where the quarantine table lives](#where-the-quarantine-table-lives)
- [Contracts by format](#contracts-by-format)
- [Alerting on quarantine](#alerting-on-quarantine)
- [Operating the quarantine](#operating-the-quarantine)
- [Three levels of defense](#three-levels-of-defense)

---

## The problem

Bronze stores the raw payload as VARIANT (or a raw `value` string), so it **absorbs anything**. When a provider changes delivery (a headerless VPC CSV feed starts receiving CloudWatch Logs JSON, or a second log type is dropped into the same path), nothing fails. The wrong rows flow through silver and pollute the OCSF gold tables.

The reader can't stop it. Parser modes (`PERMISSIVE`, `DROPMALFORMED`, `FAILFAST`) only react to text the parser can't make sense of, and the readers make *something* of almost any line:

- **JSON reader on CSV lines** (verified): each line silently becomes its leading value. `2 123456789012 eni-… OK` → `data = 2`, the rest discarded. That happens in every mode, with or without a `.csv` extension, batch and streaming alike.
- **CSV reader on JSON** (observed in production): each JSON line is split on the delimiter into `_c0 … _cN` junk.
- **Text reader:** every line is valid text.

File extensions don't filter either. The full behavior table, including what's verified vs. expected, is in the [skill reference](../../.agents/skills/sailfish/references/10-schema-guardrails.md#why-the-reader-wont-stop-it).

---

## The guardrail

Each preset carries its own **record contract**, enforced on the bronze → silver hop. Rows that fail it go to **one shared quarantine table** for the whole lakehouse, the same way every preset's gold flows append to the shared OCSF tables:

```
landing zone ──► BRONZE   keeps everything, raw (the audit trail)
                   │
                   │  record contract (per preset, silver `filter`):
                   │  "does this row look like MY log type?"
                   ├── yes ──► <name>_silver ──► gold (OCSF)              only clean rows
                   └── no  ──► sailfish.data_ops.quarantine (shared)      rejects from every preset,
                                                                         kept whole, never reach gold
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
    - name: aws_vpc_flowlogs_quarantine      # writes to the shared quarantine table
      quarantine: true                       # name + filter only: no fields, utils or clusterBy
      filter: >-
        NOT coalesce(<contract>, false)
```

- **Content, not names:** the contract tests the payload (`data` / `value`), never the file name.
- **Positive identification:** require what every genuine record of this log type has. Never just `data IS NOT NULL`, because a CSV line read as JSON is `data = 2`, which isn't NULL.
- **`coalesce(…, false)` in both copies,** or rows where the contract evaluates to NULL fall out of both tables.
- **`quarantine: true`** makes the transform append to the shared table instead of creating its own. The engine writes a fixed shape so every preset's rejects fit one table: `preset`, `transform`, `input_table` (the bronze table it was read from; with `dsl_id`, finds the original row), `source`, `sourcetype`, `file_path`, the payload (`data` VARIANT or `value` STRING), the full `_metadata` (`metadata`), every other bronze column (`extra`), `time`, `processed_time` and `quarantined_time`. Gold can't read a quarantine transform (`vault/validate_preset.py` checks it).

### Where the quarantine table lives

Set it per pipeline bundle with three variables. Their defaults match the guardrails bundle's, so you only set them to move the table:

| Bundle variable | Default | Spark conf (SDP) / widget (SSS) |
|---|---|---|
| `quarantine_catalog` | `sailfish` | `dsl_lite.quarantine_catalog_name` / `quarantine_catalog` |
| `quarantine_database` | `data_ops` | `dsl_lite.quarantine_database_name` / `quarantine_database` |
| `quarantine_table` | `quarantine` | `dsl_lite.quarantine_table_name` / `quarantine_table` |

**Create the table before you deploy the first preset with a quarantine transform.** Pipelines append to an existing table, the same as with gold. Deploy `bundles/guardrails/` and run its setup job once (below), or run `notebooks/guardrails/quarantine_setup.py` by hand. Each pipeline's run identity needs `USE CATALOG` / `USE SCHEMA` and `MODIFY` + `SELECT` on the table, the same grants the gold tables need.

Reference preset: [`pipelines/examples/aws/vpc_flowlogs/preset.yaml`](../../pipelines/examples/aws/vpc_flowlogs/preset.yaml).

---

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

---

## Alerting on quarantine

[`bundles/guardrails/`](../../bundles/guardrails/databricks.yml) sets up the shared table and one SQL alert that fires when any row failed a record contract, from any preset. Deploy it once per workspace:

```bash
cd bundles/guardrails
databricks bundle deploy -t prd --var warehouse_id=<id> --var alert_email=secops@example.com
databricks bundle run sailfish_guardrails_setup -t prd    # creates the table + alert view
```

- **How it works:** a daily job ([`notebooks/guardrails/quarantine_setup.py`](../../notebooks/guardrails/quarantine_setup.py)) creates the table if missing, using the engine's own column list (`QUARANTINE_COLUMNS` in `src/dsl.py`), and adds any columns a newer engine expects. It also rebuilds the `<table>_alert` view and deletes rows older than `retention_days` (default 30). The alert queries that view, which reads the table directly, so the alert is always current. Nothing runs per preset, so it costs the same with 5 presets or 500.
- **What the email says:** one line per preset, feed (`source` / `sourcetype`) and content kind, largest first: row count, first and last seen, and a sample file. Content kind tells you what arrived: `json_in_csv` is JSON read by a CSV preset; `variant_scalar` is text or CSV read by a JSON preset (the `data = 2` case).
- **When it fires and clears:** it fires when any row was quarantined in the last `lookback_hours` (default 24), emails once per incident, and emails again when it clears. In `dev` / `stg` the job and the alert deploy paused.
- **Variables:** `warehouse_id` and `alert_email` are required. Optional: `quarantine_catalog` / `quarantine_database` / `quarantine_table` (keep them equal to the pipeline bundles'), `lookback_hours`, `retention_days`, `setup_cron` / `alert_cron`.
- **What it can't see:** files the bronze reader drops entirely never reach quarantine. This happens when a file doesn't match the bronze explode, e.g. a CloudTrail file with no `Records`. Watch bronze volume per feed for that, or ask the landing-zone team to monitor delivery. A preset without a record contract quarantines nothing; `vault/validate_preset.py` lists those presets after every run.

---

## Operating the quarantine

- **Alert:** see [Alerting on quarantine](#alerting-on-quarantine).
- **Triage:** filter the shared table by `preset` (or `sourcetype`) and group by `file_path` to see which files, and which upstream, sent what.
- **Replay from the files, not the rows:** the reader may have mis-parsed the record before it was quarantined. Move the listed files to the landing prefix of the preset that owns them, then fix the delivery upstream.
- **Retention:** the setup job deletes rows older than `retention_days`. Delete triaged rows sooner with `DELETE … WHERE preset = '…'` if you like. Nothing downstream reads the table except the alert view.
- **Reprocessing:** like gold, the shared table isn't owned by any one pipeline, so a pipeline's full refresh doesn't clear it, and re-reading old bronze quarantines those rows again with a new `quarantined_time`. Before a full refresh, delete that preset's rows (`DELETE FROM … WHERE preset = '<name>'`).

Queries for each: [skill reference — Operating the quarantine](../../.agents/skills/sailfish/references/10-schema-guardrails.md#operating-the-quarantine).

---

## Three levels of defense

1. **Delivery contract upstream:** format, delivery method, log type per prefix, filename pattern, and notice before changes. One landing prefix per source × format × delivery method ([Best Practices](../best-practices.md#when-the-landing-zone-cant-be-trusted-undeclared-deliveries)).
2. **Record contract per preset + one shared quarantine** (this guide): keeps silver and gold clean whatever arrives.
3. **Quarantine alert** (`bundles/guardrails/`): flags any contract-failing row across the lakehouse within the hour ([Alerting on quarantine](#alerting-on-quarantine)). Feed volume, freshness and delivery monitoring belong to whoever runs the landing zone and collection.
