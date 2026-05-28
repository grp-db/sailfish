# DSL Lite

This file provides guidance to AI-based development tools when working with files in this repository.

DSL Lite is a declarative data pipeline framework for ingesting and normalizing raw security logs into OCSF-compliant tables using a medallion architecture (Bronze → Silver → Gold).

## Repository Structure

- `src/` — Core pipeline engine (DSL parser, medallion orchestration)
- `pipelines/<collection>/<source>/<source_type>/preset.yaml` — Data ingestion presets; `<collection>` is `examples`, `starters`, or `customers`
- `pipelines/starters/` — Ready-to-use starter presets for common log sources; copy one as the base for a new customer preset
- `pipelines/templates/preset.yaml` — Annotated scaffold for new presets
- `bundles/` — Declarative Automation Bundle definitions for deployment
- `ocsf/` — Ready-made OCSF field lists for all 22 event classes; `extensions/` subfolder for customer DDL extensions
- `docs/dsl_lite_features/` — Architecture overview and advanced deployment configuration
- `docs/ocsf_ddl_fields/` — DDL and field reference for common OCSF structs (metadata, endpoint, ids, cloud, connection_info, traffic, enrichments, IAM)
- `notebooks/explorer/` — Interactive preset development and testing (`preset_explorer.py`)
- `notebooks/agent/` — Foundation-model-powered preset agent (`preset_agent.py`)
- `notebooks/profiler/` — Pipeline validation notebook (`pipeline_profiler.py`): schema diff, data profile, E2E sample run, OCSF coverage
- `notebooks/ddl/` — OCSF table DDL and customer DDL extension support (`create_ocsf_tables.py`)
- `vault/` — Preset validators, template sync scripts, source-lookup utilities, internal guides
- `.agents/skills/dsl-lite/` — AI skill bundle (SKILL.md + 9 reference files) covering all aspects of preset development
- `raw_logs/` — Sample log files for testing presets

## Working on Presets

Presets are YAML files that define how raw logs flow through the three layers:

- **Bronze** — ingest raw files via Auto Loader, extract timestamp, tag source/sourcetype
- **Silver** — parse structured fields from `value` (text) or `data` VARIANT (JSON)
- **Gold** — map silver columns to OCSF-compliant field paths using dot notation

Start by copying the closest matching preset from `pipelines/starters/` as a base, then iterate using `notebooks/explorer/preset_explorer.py` against real sample data. Use the `dsl-lite` skill when developing or modifying presets — it contains the complete annotated YAML structure, bronze/silver/gold patterns, OCSF mapping reference, lookup join docs, SQL expression templates, and DNS scenario patterns.

## Key Conventions

- `sourcetype` (no underscore) is the Delta column name; `<source_type>` (with underscore) is the placeholder in templates
- `clusterBy: [time]` is required on every bronze and silver definition
- `metadata.log_provider` and `metadata.log_name` must always use `literal:` — never `from: source` or `from: sourcetype`
- Do NOT declare `date`, `processed_time`, or `dsl_id` in preTransform — the engine injects them automatically after all preTransform passes complete
- Do NOT declare `_metadata` in the **first** preTransform pass — the engine auto-injects it. For **multi-pass preTransform** (e.g. CloudTrail, Avro sources with a `bodyField` second parse), include `"_metadata"` explicitly in every pass after the first or it will be dropped by the `selectExpr`
- Silver `fields:` should only contain columns extracted or derived from the bronze payload — `preserve: true` carries all bronze columns forward automatically
