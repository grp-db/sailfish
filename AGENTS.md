# Sailfish

This file provides guidance to AI-based development tools when working with files in this repository.

Sailfish *(Security Agentic Intelligence Lakehouse — Fast, Integrative, Secure, Harmonized · a.k.a. DSL Lite: Databricks Security Lakehouse — Lite)* is a declarative data pipeline framework for ingesting and normalizing raw security logs into OCSF-compliant tables using a medallion architecture (Bronze → Silver → Gold).

## Repository Structure

- `src/` — Core pipeline engine (DSL parser, medallion orchestration)
- `pipelines/<collection>/<source>/<source_type>/preset.yaml` — Data ingestion presets; `<collection>` is `examples`, `starters`, or `customers`
- `pipelines/starters/` — Ready-to-use starter presets for common log sources; copy one as the base for a new customer preset
- `pipelines/templates/preset.yaml` — Annotated scaffold for new presets
- `bundles/` — Declarative Automation Bundle definitions for deployment
- `ocsf/` — Ready-made OCSF field lists for all 25 event classes plus `base_event` (`uncategorized/`); `extensions/` subfolder for customer DDL extensions
- `docs/getting-started.md`, `docs/best-practices.md` — onboarding walkthrough and preset best-practices guide
- `docs/sailfish_features/` — Architecture overview, advanced deployment configuration, checkpoint management (resets, broken-flow recovery, reprocessing), schema guardrails (record contracts, quarantine, and the quarantine alert), and drift monitoring (experimental: format/schema change alerts)
- `docs/schemas/` — **Single source of truth** for the 26 OCSF gold table schemas — 25 event classes plus `base_event` (class_uid 0), a catch-all for non-OCSF data (one `.md` per class + README); spliced into the DDL notebook by `vault/schema_lib.py`
- `docs/ocsf_ddl_fields/` — DDL and field reference for common OCSF structs (metadata, endpoint, ids, cloud, connection_info, traffic, enrichments, IAM); `ocsf-ids.md` is the enum reference and `ocsf-1.7.0-enums.json` the machine-readable OCSF 1.7.0 authority (generated from the official schema files by `vault/build_ocsf_enums.py`)
- `notebooks/explorer/` — Interactive preset development and testing (`preset_explorer.py`)
- `notebooks/agent/` — Foundation-model-powered preset agent (`preset_agent.py`)
- `notebooks/profiler/` — Pipeline validation notebook (`pipeline_profiler.py`): schema diff, data profile, E2E sample run, OCSF coverage
- `notebooks/guardrails/` — Shared quarantine table support (`quarantine_setup.py`): creates / upgrades the table from `src/dsl.py` `QUARANTINE_COLUMNS`, rebuilds the `<table>_alert` view one SQL alert reads, applies retention; deployed by `bundles/guardrails/`. `bundles/dashboards/` deploys the six OCSF dashboards
- `notebooks/monitoring/` — *(experimental)* Lakehouse-wide drift monitor: profiling engine SDP (`sdp_drift_monitor.py`, default) or SSS (`sss_drift_monitor.py`), shared code in `drift_lib.py`, alert views in `drift_maintenance.py`: discovers all bronze/silver/gold tables and the shared quarantine table, profiles them incrementally, and creates `alert_*` views; deployed with SQL alerts and the drift dashboard (`notebooks/monitoring/drift_monitoring.lvdash.json`) by `bundles/monitoring/`
- `notebooks/ddl/` — OCSF table DDL and customer DDL extension support (`create_ocsf_tables.py`); the DDL is generated from `docs/schemas/` — edit the schema docs, not the notebook directly
- `vault/` — Preset validators, template sync scripts, `bronze_flow_names.py` (show / pin / verify bronze flow names against a live pipeline), source-lookup utilities, internal guides, and `schema_lib.py` (schema governance: `sync` splices `docs/schemas/` into the DDL notebook, `check` verifies they stay in sync and exits non-zero on drift) and `check_ocsf_enums.py` (checks every enum id/name and class identity across docs, skills, templates, presets and SQL against OCSF 1.7.0)
- `.agents/skills/sailfish/` — AI skill bundle (SKILL.md + 10 reference files) covering all aspects of preset development
- `raw_logs/` — Sample log files for testing presets

## Working on Presets

Presets are YAML files that define how raw logs flow through the three layers:

- **Bronze** — ingest raw files via Auto Loader, extract timestamp, tag source/sourcetype
- **Silver** — parse structured fields from `value` (text) or `data` VARIANT (JSON)
- **Gold** — map silver columns to OCSF-compliant field paths using dot notation

Start by copying the closest matching preset from `pipelines/starters/` as a base, then iterate using `notebooks/explorer/preset_explorer.py` against real sample data. Use the `sailfish` skill when developing or modifying presets — it contains the complete annotated YAML structure, bronze/silver/gold patterns, OCSF mapping reference, lookup join docs, SQL expression templates, and DNS scenario patterns.

## Key Conventions

- `sourcetype` (no underscore) is the Delta column name; `<source_type>` (with underscore) is the placeholder in templates
- `clusterBy: [time]` is required on every bronze and silver definition — always set explicitly
- `metadata.log_provider` and `metadata.log_name` must always use `literal:` — never `from: source` or `from: sourcetype`; hardcode the vendor/source type string
- Do NOT declare `date`, `processed_time`, or `dsl_id` in preTransform — the engine injects them automatically after all preTransform passes complete
- Do NOT declare `_metadata` in the **first** preTransform pass — the engine auto-injects it. For **multi-pass preTransform** (e.g. CloudTrail, Avro sources with a `bodyField` second parse), include `"_metadata"` explicitly in every pass after the first or it will be dropped by the `selectExpr`
- Silver `fields:` should only contain columns extracted or derived from the bronze payload — `preserve: true` carries all bronze columns forward automatically; do NOT re-declare bronze columns (`time`, `date`, `source`, `sourcetype`, `dsl_id`, `data`, `value`, etc.) in silver
- **Silver field naming — JSON sources**: `name:` must exactly match the source JSON key, preserving original case — do not snake_case or rename (`QueryName` stays `QueryName`; gold handles renaming to OCSF paths). For nested JSON paths, replace `.` with `_` as the separator and preserve the case of each segment: `$.dns.QueryName` → `dns_QueryName`, not `dns_query_name`
- **Silver field naming — text/syslog sources**: no source key to preserve; use descriptive snake_case by semantic meaning (`src_ip`, `facility`, `mnemonic`)
- **Gold table names must exactly match OCSF class names** — check `ocsf/` for the canonical name; a mismatch silently writes to the wrong sink
- **`dsl_id` is column 1, `time` is column 2** in every gold table — required for Delta liquid clustering to succeed without column reordering
- **`try_variant_get` over `data:field::TYPE` shorthand** — `::TYPE` fails silently on type mismatch; always use `try_variant_get(data, '$.field', 'TYPE')` for JSON extraction
- **`to_variant_object()` for `unmapped`** — preferred over `CAST(to_json(...) AS VARIANT)`; produces native VARIANT without JSON round-trip
- **Bronze flow names are checkpoints** — each `autoloader.inputs` path's flow is `bronze_<sanitized path>` (or its pinned `flow_name`); changing the path or the pin re-ingests the source, so never edit either. SDP pipelines deployed before 2026-07-16 run 20-char legacy names: pin them with per-input `flow_name` in the same deploy as an engine update, and verify with `python3 vault/bronze_flow_names.py <preset> --live <latest-update flow names>` (never pin a pipeline that already re-ingested). SDP only — SSS silver/gold checkpoints moved too and aren't covered
- **`"on"` must be quoted in YAML** for lookup join conditions — unquoted `on` is parsed as boolean `True` and breaks the join config
- **Record contract + quarantine for feeds you don't control** — VARIANT bronze silently absorbs other formats / log types delivered into the same path (files often lack extensions). The main silver transform's `filter` positively identifies this log type by content (`coalesce(<contract>, false)`); a `<name>_quarantine` transform with `quarantine: true` + `NOT coalesce(<contract>, false)` (nothing else) sends every reject, whole, to the one shared quarantine table (default `sailfish.data_ops.quarantine`; bundle vars `quarantine_catalog` / `quarantine_database` / `quarantine_table`) and keeps it out of gold. For JSON, require the log type's keys — never just `data IS NOT NULL` (a CSV line read as JSON becomes `data = 2`). See `.agents/skills/sailfish/references/10-schema-guardrails.md`, `docs/sailfish_features/schema-guardrails.md`, and `pipelines/examples/aws/vpc_flowlogs/preset.yaml`
- **Double backslashes in regex** — use `\\d`, `\\w`, `\\S` in YAML unquoted strings and `|` block scalars; avoid double-quoted YAML strings for regex patterns
- **Enum ids and names must match OCSF 1.7.0** — look them up in `docs/ocsf_ddl_fields/ocsf-ids.md`; a name paired with an id is the exact OCSF caption (only 99 = Other may carry a source-specific value). A source value that already is a caption maps to that id (`PATCH` → 9, `CAPTCHA` → 22). Class-specific traps: finding `status_id` is 1=New (not Success); `disposition_id` 15=Detected, 10=Exonerated; `activity_id` differs per class
- **`type_name` is the `type_uid` caption** — derive it, never repeat the activity CASE: `CONCAT('<Class>: ', CASE WHEN activity_id = 99 THEN 'Other' ELSE activity_name END)`

## Before Committing

Run the validators from the repo root; all must exit 0:

```bash
python3 vault/schema_lib.py check        # DDL column bodies == docs/schemas; class_uid headers agree
python3 vault/check_ocsf_enums.py        # every enum id/name + class identity vs OCSF 1.7.0 (docs, skills, templates, presets, SQL)
python3 vault/validate_preset.py         # preset structure, gold field order, well-formed SQL, base_event filter rule
python3 vault/check_preset_fields.py     # every preset gold field exists in the DDL
python3 vault/check_template_fields.py   # every DDL column has a template entry
```
