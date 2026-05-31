# DSL Lite · SAILFISH
### Cybersecurity Data Engineering & Agentic AI on Databricks

> **🏗️ Databricks Accelerator** · **🛡️ Cybersecurity Data Engineering** · **🤖 Agentic AI**
>
> Built by Databricks Forward Deployed Engineering
>
> **Builder & Author:** Garrett R Peternel, FDE | *Cybersecurity Data Engineering & Agentic AI @ Databricks*

## Overview

**DSL Lite** (a.k.a. **SAILFISH**) is a reusable Databricks accelerator for cybersecurity data engineering. Preset YAML files drive a Bronze → Silver → Gold medallion pipeline that normalizes raw security logs into [OCSF](https://schema.ocsf.io/) 1.7.0-compliant gold tables — production-grade pipelines with minimal configuration.

---

## What is SAILFISH?

| | Word | What it means in DSL Lite |
|--|------|--------------------------|
| **S** | **Security** | Normalizes any security log source — endpoint, network, identity, cloud audit, email, DNS, and more — into typed [OCSF](https://schema.ocsf.io/) 1.7.0 gold tables across 23 event classes, giving detection engineers, threat hunters, and compliance teams a governed, schema-enforced data foundation in Unity Catalog. |
| **A** | **Agentic** | `AGENTS.md` + `.agents/skills/dsl-lite/` gives AI coding assistants deep preset authoring context; the [Preset Agent](notebooks/agent/preset_agent.py) generates first-draft preset YAML from raw logs or UC table schemas via Databricks Foundation Model API and the [Preset Explorer](notebooks/explorer/preset_explorer.py) iterates on it — onboarding a new source in minutes, not hours. |
| **I** | **Intelligence** | Built on the Databricks Data Intelligence Platform — Unity Catalog governs every gold table, Genie Spaces enables natural language querying over normalized security data semantics, and Foundation Model APIs drive the agentic authoring loop. |
| **L** | **Lakehouse** | Bronze → Silver → Gold on Delta Lake — ACID transactions, time travel, deletion vectors, and liquid clustering in one open format, governed by Unity Catalog with no separate data warehouse required. |
| **F** | **Fast** | Databricks Auto Loader + [Spark Declarative Pipelines](docs/dsl_lite_features/architecture.md) with continuous or `availableNow` micro-batch ingestion; `dsl_id` deterministic deduplication via `eventId` makes pipeline reruns and historical backfills safe without duplicating bronze rows. |
| **I** | **Integrative** | One preset YAML per source, one OCSF gold schema for all — ingests diverse cybersecurity vendor logs from cloud-agnostic object storage, curates and reshapes each source into OCSF to unify cross-vendor analytics. |
| **S** | **Secure** | Serverless compute, Unity Catalog RBAC on every gold table, and DAB `run_as` service principals for least-privilege execution; the Preset Agent generates presets from schema metadata so raw logs never leave the customer environment during authoring. |
| **H** | **Harmonized** | [Declarative Automation Bundles](bundles/README.md) manage the full Dev → Staging → Production lifecycle from a single `databricks.yml`; Auto Loader checkpoints guarantee exactly-once delivery; the [OCSF DDL](notebooks/ddl/create_ocsf_tables.py) provisions all 23 gold tables; the [Pipeline Profiler](notebooks/profiler/pipeline_profiler.py) and DDL validators keep data quality and OCSF coverage measurable before every deployment. |

---

## Architecture

DSL Lite implements a **Bronze** (ingest & amend) → **Silver** (parse & curate) → **Gold** (map & normalize to OCSF) medallion architecture optimized for security data pipelines.

<p align="center">
  <img src="docs/sdp_pipeline_graph.png" alt="Example pipeline graph (bronze, silver, gold)" width="360"/>
</p>

*Figure: Example DSL Lite pipeline graph showing Auto Loader (bronze), silver transform, and multiple OCSF gold table sinks.*

> For full architecture details, data flow examples, OCSF metadata field mappings, and performance guidelines see [docs/dsl_lite_features/architecture.md](docs/dsl_lite_features/architecture.md).

---

## Project Structure

```
dsl_lite/
├── src/              # Python engine (DSL core, SDP + SSS entry points)
├── pipelines/        # Preset YAML configurations
│   ├── starters/     #   ready-to-use presets for customer deployments
│   ├── examples/     #   reference presets (Cisco, Zeek, Cloudflare, GitHub, Okta, AWS)
│   ├── customers/    #   customer-private presets
│   └── templates/    #   scaffold for new presets
├── bundles/          # Declarative Automation Bundles (see bundles/README.md)
│   ├── examples/     #   reference bundles
│   ├── customers/    #   customer-private bundles
│   └── templates/    #   scaffold for new bundles
├── notebooks/        # Databricks notebooks
│   ├── ddl/          #   OCSF gold table creation + customer DDL extensions
│   ├── explorer/     #   interactive preset development
│   ├── agent/        #   agentic preset authoring
│   └── profiler/     #   schema diff, data profile, OCSF coverage
├── ocsf/             # OCSF field templates (23 event classes + extensions)
├── docs/             # Architecture and advanced configuration guides
├── vault/            # Operational scripts and guides
└── raw_logs/         # Sample logs for local development
```

---

## Deployment

Pipelines are deployed via **Declarative Automation Bundles** — one bundle per log source, each deploying independently with no cross-pipeline dependencies. Use [`vault/new_preset_bundle.py`](vault/new_preset_bundle.py) in your Databricks workspace to set up the preset and bundle for a new log source.

```bash
cd bundles/examples/cisco/ios
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run cisco_ios_sdp -t dev
```

> For full setup, variable reference, catalog routing, available bundles, and adding new pipelines see [bundles/README.md](bundles/README.md).

---

## Development Tools

- **[OCSF DDL](notebooks/ddl/create_ocsf_tables.py)** — creates the OCSF gold tables in Unity Catalog; run once per environment before deploying any pipeline. Supports customer DDL extensions for adding custom columns.
- **[Preset Agent](notebooks/agent/preset_agent.py)** — generates a first-draft `preset.yaml` from a UC table or raw log samples via the Databricks Foundation Model API; useful when raw data cannot leave the customer environment.
- **[Preset Explorer](notebooks/explorer/preset_explorer.py)** — run bronze, silver, and gold transforms in batch against sample data, preview outputs, and iterate on YAML before production deployment.
- **[Pipeline Profiler](notebooks/profiler/pipeline_profiler.py)** — schema diff, null-rate profile, E2E sample run, and OCSF coverage check. Outputs a timestamped Markdown report to a Volume path.

> All notebooks require PyYAML — available in serverless environment **v2+**. If you see `ModuleNotFoundError: No module named 'yaml'`, switch to the latest environment version in the notebook's Environment panel.

---

## Key Features

- **`dsl_id` deduplication** — deterministic event ID (`xxhash64` of a native source UID) makes pipeline reruns and historical backfills safe without duplicating rows
- **Preset validation tooling** — `vault/validate_preset.py` checks structure and `vault/check_preset_fields.py` validates every gold field against the live DDL before deployment
- **Customer DDL extensions** — add custom columns to any OCSF gold table via `ocsf/extensions/` without touching core DDL
- **Pipeline Profiler** — schema diff, null-rate profile, E2E sample run, and OCSF coverage report output as a timestamped Markdown artifact
- **Independent bundle deployments** — one DAB per log source; no cross-pipeline dependencies; deploy, update, or tear down any source without touching others
- **`unmapped` VARIANT catch-all** — every gold table carries an `unmapped` VARIANT column so no source field is ever silently dropped

---

## Supported Data Sources

DSL Lite ingests from file-based sources via Databricks Auto Loader:
- **Cloud Storage**: S3, ADLS Gen2, Google Cloud Storage
- **Databricks Volumes**: Unity Catalog volumes
- **Log Formats**: JSON, JSON Lines, CSV, Parquet, Avro, text/syslog, and more

---

## License & Attribution

**Copyright © Databricks, Inc.** — Developed and maintained by Databricks Forward Deployed Engineering. Available to support customers and the broader community in building cybersecurity solutions on Databricks. For production support and customization, contact your Databricks account team.

---

**Built with 💜 by Databricks Forward Deployed Engineering**
