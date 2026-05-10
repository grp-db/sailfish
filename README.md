# DSL Lite — Cybersecurity Data Engineering & Agentic AI

> **🏗️ Databricks Accelerator** · **🛡️ Cybersecurity Data Engineering** · **🤖 Agentic AI**
>
> Built by Databricks Forward Deployed Engineering

## Overview

**DSL Lite** *(Databricks Security Lakehouse — Lite)* is a reusable Databricks accelerator for cybersecurity data engineering, with agentic AI tools for building [OCSF (Open Cybersecurity Schema Framework)](https://schema.ocsf.io/)-compliant medallion data pipelines.

This lightweight, self-deployable framework uses configuration files called "presets" to transform security logs into bronze, silver, and gold layers with OCSF-compliant schemas. It's designed for customers building complex cybersecurity projects and use cases that require:
- **Scalable data ingestion** from multiple security log sources
- **Standardized schema transformation** to OCSF data models
- **Flexible deployment** in self-managed or restricted environments
- **Production-ready pipelines** with minimal configuration

> **Builder & Author:** Garrett R Peternel, FDE | *Cybersecurity Data Engineering & Agentic AI @ Databricks*

---

## 📑 Table of Contents

- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Declarative Automation Bundles](#declarative-automation-bundles)
- [Getting Started](#how-to-use)
  - [Spark Declarative Pipeline (SDP)](#execute-as-spark-declarative-pipeline-sdp)
  - [Spark Structured Streaming (SSS)](#execute-as-spark-structured-streaming-sss-job)
- [Development Workflow](#development-workflow)
- [Development & Testing Tools](#development--testing-tools)
- [Key Features](#key-features)
- [Supported Data Sources](#supported-data-sources)
- [Limitations](#limitations)
- [Further Reading](#further-reading)
- [License & Attribution](#license--attribution)

---

## Architecture

DSL Lite implements a three-layer medallion architecture — **Bronze** (ingest & amend), **Silver** (parse & curate), **Gold** (map & normalize to OCSF) — optimized for cybersecurity data pipelines.

> For full architecture details including the layer-by-layer schema table, data flow examples by format, OCSF metadata field mappings, schema version tracking, and performance guidelines, see [docs/dsl_lite_features/architecture.md](docs/dsl_lite_features/architecture.md).

### Example Pipeline Graph

![Example pipeline graph (bronze, silver, gold)](docs/sdp_pipeline_graph.png)

*Figure: Example DSL Lite pipeline graph showing Auto Loader (bronze), silver transform, and multiple OCSF gold table sinks.*

### Example Pipeline Outputs

| Pipeline | Bronze | Silver | Gold (OCSF) |
|----------|--------|--------|-------------|
| **Cisco IOS** | `cisco_ios_bronze` | `cisco_ios_silver` | `authentication`, `authorize_session`, `network_activity`, `process_activity` |
| **Cloudflare Gateway DNS** | `cloudflare_gateway_dns_bronze` | `cloudflare_gateway_dns_silver` | `dns_activity` |
| **GitHub Audit Logs** | `github_audit_logs_bronze` | `github_audit_logs_silver` | `account_change`, `authentication`, `authorize_session`, `user_access`, `group_management`, `entity_management`, `api_activity` |
| **Okta System Log** | `okta_system_log_bronze` | `okta_system_log_silver` | `authentication`, `account_change`, `group_management` |
| **Zeek Conn** | `zeek_conn_bronze` | `zeek_conn_silver` | `network_activity` |
| **AWS VPC Flow Logs** | `aws_vpc_flowlogs_bronze` | `aws_vpc_flowlogs_silver` | `network_activity` |

---

## Project Structure

```
dsl_lite/
├── src/                          # Python engine
│   ├── dsl.py                   # Core DSL Lite logic
│   ├── utils.py                 # Utility functions
│   ├── sdp_medallion.py         # Entry point for SDP pipelines
│   ├── sss_bronze.py            # Bronze layer task (SSS mode)
│   ├── sss_silver.py            # Silver layer task (SSS mode)
│   ├── sss_gold.py              # Gold (OCSF) layer task (SSS mode)
│   └── sss_medallion.py         # Combined Bronze→Silver→Gold task (SSS mode)
├── pipelines/                    # Preset YAML configurations
│   ├── examples/                 #   reference presets (Cisco, Zeek, Cloudflare, GitHub, Okta, AWS)
│   ├── starters/                 #   starter kit presets for customer deployments
│   ├── customers/                #   customer-private presets
│   └── templates/                #   starting scaffold for new presets
├── bundles/                      # Declarative Automation Bundles (see bundles/README.md)
│   ├── examples/                 #   reference bundles shipped with the repo
│   ├── customers/                #   customer-private bundles
│   └── templates/                #   starting scaffolds for new bundles
├── notebooks/                    # Databricks notebooks
│   ├── ddl/
│   │   └── create_ocsf_tables.py    # OCSF gold table creation + customer DDL extensions
│   ├── explorer/
│   │   ├── explorer_helpers.py      # Batch transform functions (loaded via %run)
│   │   └── preset_explorer.py       # Interactive preset development notebook
│   ├── agent/
│   │   ├── agent_helpers.py        # Agent helper functions (loaded via %run)
│   │   └── preset_agent.py         # Agent notebook to build presets via Databricks Foundation Model API
│   └── profiler/
│       ├── profiler_helpers.py      # Profiler helper functions (loaded via %run)
│       └── pipeline_profiler.py     # Schema diff, data profile, E2E sample run, OCSF coverage
├── ocsf/                         # OCSF field templates (22 event classes + customer extensions)
│   └── extensions/               #   customer DDL extension example (ocsf_extensions_example.yaml)
├── docs/                         # Reference documentation
│   ├── dsl_lite_features/        # Pipeline & framework guides
│   │   ├── architecture.md       # Medallion architecture, data flow, OCSF metadata, performance
│   │   └── advanced-configuration.md  # Skipping layers, per-table catalog/DB, checkpoint resets, SSS job config
│   ├── ocsf_ddl_fields/          # DDL/reference for common OCSF structs (metadata, endpoint, ids, etc.)
│   └── sdp_pipeline_graph.png    # Pipeline graph visualization
├── .agents/                      # AI agent skills (Claude Code / Augment)
│   └── skills/
│       └── dsl-lite/             # Preset authoring skill (SKILL.md + 9 reference files)
├── vault/                        # Operational scripts, internal guides, and customer primer (HTML + PDF)
├── raw_logs/                     # Sample logs for local development (one per source/source_type)
├── .github/
│   └── CODEOWNERS                # Requires maintainer approval for all PRs to main
├── requirements.txt              # Python dependencies
├── Makefile                      # Dev shortcuts (validate-presets, etc.)
└── README.md                     # This file
```

---

## Declarative Automation Bundles

The `bundles/` directory contains ready-to-deploy Declarative Automation Bundles. Each bundle deploys independently to any Databricks workspace with no cross-pipeline dependencies.

```bash
cd bundles/examples/cisco/ios
databricks bundle deploy -t dev
databricks bundle run cisco_ios_sdp -t dev
```

> For full setup instructions, variable reference, catalog routing, and a tutorial for adding new bundles see [bundles/README.md](bundles/README.md).

---

## How to Use

To deploy a new data streaming pipeline you need:

- **Databases**: Bronze, silver, and gold layers with OCSF-compliant tables (create using `notebooks/ddl/create_ocsf_tables.py`).
- **Preset configuration**: YAML files defining data transformations for your log source (located in `pipelines/`). Starter templates are in `pipelines/starters/`.
- **Input location(s)**: Configure data source paths in the preset's `autoloader.inputs` section (only required if not skipping bronze layer).

---

### Execute as Spark Declarative Pipeline (SDP)

> **Note**: Apache Spark™ includes **declarative pipelines** beginning in Spark 4.1 via the `pyspark.pipelines` module. Databricks Runtime extends these capabilities with additional APIs and integrations.

1. Upload the `src` directory to your workspace.
2. Create a Lakeflow Spark Declarative Pipeline referencing `src/sdp_medallion.py` as the entry point.
3. Set the following pipeline configuration:
   - `dsl_lite.config_file` **(required)** — full path to your preset YAML
   - `dsl_lite.silver_database_name` **(required)** — UC database for silver tables
   - `dsl_lite.bronze_database_name`, `dsl_lite.gold_database_name`, `dsl_lite.bronze_catalog_name`, `dsl_lite.gold_catalog_name` (optional) — catalog/database routing
   - `dsl_lite.skip_bronze`, `dsl_lite.skip_silver` (optional, default `false`)

**Example configuration:**
```json
{
  "configuration": {
    "dsl_lite.bronze_database_name": "bronze",
    "dsl_lite.silver_database_name": "silver",
    "dsl_lite.gold_database_name": "gold",
    "dsl_lite.gold_catalog_name": "dsl_lite",
    "dsl_lite.config_file": "/Workspace/Users/user@email.com/dsl_lite/pipelines/examples/cisco/ios/preset.yaml"
  }
}
```

> For Gold Only / skipping layers examples, see [docs/dsl_lite_features/advanced-configuration.md](docs/dsl_lite_features/advanced-configuration.md).

---

### Execute as Spark Structured Streaming (SSS) Job

Two options:
- **Multi-Task Job** — 3 tasks (`sss_bronze.py` → `sss_silver.py` → `sss_gold.py`). Better separation of concerns; skip layers by removing tasks.
- **Single-Task Medallion Job** — one task (`sss_medallion.py`) running all layers. Simpler configuration; use `skip_bronze`/`skip_silver` parameters.

> For full task parameter reference and example job JSON, see [docs/dsl_lite_features/advanced-configuration.md](docs/dsl_lite_features/advanced-configuration.md).

---

## Development Workflow

The recommended loop for authoring a new preset end-to-end:

1. **Generate** — use [`notebooks/agent/preset_agent.py`](notebooks/agent/preset_agent.py) to produce a first-draft `preset.yaml` from a UC table or raw log samples via the Databricks Foundation Model API.
2. **Validate** — open [`notebooks/explorer/preset_explorer.py`](notebooks/explorer/preset_explorer.py) against real sample data and iterate on the YAML until each layer's output looks correct.
3. **Deploy** — promote the preset into `pipelines/<collection>/<source>/<source_type>/preset.yaml` and deploy the matching bundle under `bundles/<collection>/`. See [`bundles/README.md`](bundles/README.md) for details.
4. **Profile** *(migration / QA)* — use [`notebooks/profiler/pipeline_profiler.py`](notebooks/profiler/pipeline_profiler.py) to compare schemas, check null rates, run an E2E sample, and verify OCSF coverage before cutover.

**Two-pass variant:** set `target_layers=bronze_silver` in the agent notebook to generate just the ingestion + normalization layers first, then come back with `target_layers=gold` + `existing_preset_path` to splice in the OCSF gold mappings.

> **⚠️ Serverless environment version** — both notebooks require PyYAML (included in environment **v2+**). If you hit `ModuleNotFoundError: No module named 'yaml'`, switch the environment version to the latest in the notebook's **Environment** side panel.

---

## Development & Testing Tools

- **[Preset Explorer](notebooks/explorer/preset_explorer.py)** — run bronze, silver, and gold transforms in batch against sample logs, preview outputs, and iterate on YAML before production deployment.
- **[Preset Agent](notebooks/agent/preset_agent.py)** — generates a first-draft `preset.yaml` via the Databricks Foundation Model API directly inside the workspace — useful when raw data cannot leave the customer environment.
- **[Pipeline Profiler](notebooks/profiler/pipeline_profiler.py)** — schema diff, data profile (null rates), E2E sample run, and OCSF coverage check. Outputs a timestamped Markdown report to a Volume path.

---

## Key Features

- **Agentic AI preset authoring**: Generate first-draft presets from UC table schemas and raw log samples via the Databricks Foundation Model API
- **Self-contained deployment**: No dependencies on external DSL infrastructure
- **OCSF-compliant**: Outputs data in Open Cybersecurity Schema Framework format
- **Multiple execution modes**: Spark Declarative Pipelines (SDP) or standalone Spark jobs
- **Flexible input sources**: Read from multiple locations, supports Databricks Volumes, S3, ADLS, etc.
- **Secret management**: Reference Databricks Secrets in configurations via `{{secrets/<scope>/<key>}}`
- **Streaming or batch**: Run continuously or in batch mode with `availableNow` trigger
- **High performance**: Optimized `dsl_id` generation (3x faster than UDF-based approach)

---

## Supported Data Sources

DSL Lite uses Databricks Auto Loader to ingest data from file-based sources:
- **Cloud Storage**: S3, ADLS Gen2, Google Cloud Storage
- **Databricks Volumes**: Unity Catalog volumes
- **DBFS**: Databricks File System
- **Log Formats**: JSON, JSON Lines, CSV, Parquet, text/syslog, and more

---

## Limitations

- **File-based ingestion only.** Ingestion is via Databricks Auto Loader. There is no built-in support for Kafka, Event Hubs, Kinesis, or other streaming sources; those would require custom integration.
- **No interactive `display()` in pipeline execution.** Use [`notebooks/explorer/preset_explorer.py`](notebooks/explorer/preset_explorer.py) to preview layer outputs during development.
- **One pipeline per log source.** Multi-source aggregation happens in the gold OCSF tables, not in a single preset.
- **Lookups are static.** Bronze and silver lookups are batch/static (Delta, CSV, etc.). There is no streaming lookup or real-time enrichment from a changing reference table.
- **Schema and preset changes.** When a source schema or OCSF mapping changes, preset YAML and possibly gold table DDL need to be updated; there is no automatic schema migration.

---

## Further Reading

| Topic | Doc |
|-------|-----|
| Medallion architecture, data flow, OCSF metadata, performance | [docs/dsl_lite_features/architecture.md](docs/dsl_lite_features/architecture.md) |
| SSS job configuration, task parameters, example JSON | [docs/dsl_lite_features/advanced-configuration.md](docs/dsl_lite_features/advanced-configuration.md) |
| Skipping layers, per-table catalog/DB, fully qualified paths | [docs/dsl_lite_features/advanced-configuration.md](docs/dsl_lite_features/advanced-configuration.md) |
| Checkpoint resets (SDP & SSS) + gold table cleanup | [docs/dsl_lite_features/advanced-configuration.md#checkpoint-resets-in-sdp-spark-declarative-pipeline](docs/dsl_lite_features/advanced-configuration.md#checkpoint-resets-in-sdp-spark-declarative-pipeline) |
| Schema maintenance (column renaming, Delta column mapping) | [docs/dsl_lite_features/advanced-configuration.md#schema-maintenance](docs/dsl_lite_features/advanced-configuration.md#schema-maintenance) |
| Lookup joins (geolocation, user mapping, threat intel) | [.agents/skills/dsl-lite/references/7-lookup-joins.md](.agents/skills/dsl-lite/references/7-lookup-joins.md) |
| OCSF struct DDL reference (metadata, endpoint, ids, etc.) | [docs/ocsf_ddl_fields/](docs/ocsf_ddl_fields/) |
| Declarative Automation Bundles | [bundles/README.md](bundles/README.md) |

---

## License & Attribution

**Copyright © Databricks, Inc.** — Developed and maintained by Databricks Forward Deployed Engineering. Available to support customers and the broader community in building cybersecurity solutions on Databricks. For production support and customization, contact your Databricks account team.

---

**Built with 💜 by Databricks Forward Deployed Engineering**
