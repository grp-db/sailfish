# DSL Lite — Cybersecurity Data Engineering & Agentic AI

> **🏗️ Databricks Accelerator** · **🛡️ Cybersecurity Data Engineering** · **🤖 Agentic AI**
>
> Built by Databricks Forward Deployed Engineering

## Overview

**DSL Lite** *(Databricks Security Lakehouse — Lite)* is a reusable Databricks accelerator for cybersecurity data engineering. It uses configuration files called "presets" to transform security logs into bronze, silver, and gold layers with [OCSF (Open Cybersecurity Schema Framework)](https://schema.ocsf.io/)-compliant schemas via a three-layer medallion architecture — designed for customers building production-grade cybersecurity pipelines with minimal configuration.

---

## Architecture

DSL Lite implements a **Bronze** (ingest & amend) → **Silver** (parse & curate) → **Gold** (map & normalize to OCSF) medallion architecture optimized for security data pipelines.

![Example pipeline graph (bronze, silver, gold)](docs/sdp_pipeline_graph.png)

*Figure: Example DSL Lite pipeline graph showing Auto Loader (bronze), silver transform, and multiple OCSF gold table sinks.*

> For full architecture details, data flow examples, OCSF metadata field mappings, and performance guidelines see [docs/dsl_lite_features/architecture.md](docs/dsl_lite_features/architecture.md).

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
│   ├── ddl/create_ocsf_tables.py        # OCSF gold table creation + customer DDL extensions
│   ├── explorer/preset_explorer.py      # Interactive preset development notebook
│   ├── agent/preset_agent.py            # Agentic preset authoring via Databricks Foundation Model API
│   └── profiler/pipeline_profiler.py    # Schema diff, data profile, E2E sample run, OCSF coverage
├── ocsf/                         # OCSF field templates (22 event classes + customer extensions)
├── docs/                         # Reference documentation
│   ├── dsl_lite_features/        # Architecture and advanced configuration guides
│   └── ocsf_ddl_fields/          # DDL reference for common OCSF structs
├── vault/                        # Operational scripts, internal guides, and customer primer
└── raw_logs/                     # Sample logs for local development
```

---

## Deployment

Pipelines are deployed via **Declarative Automation Bundles** — one bundle per log source, each deploying independently with no cross-pipeline dependencies.

```bash
cd bundles/examples/cisco/ios
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run cisco_ios_sdp -t dev
```

> For full setup, variable reference, catalog routing, available bundles, and adding new pipelines see [bundles/README.md](bundles/README.md).

---

## Development Tools

- **[Preset Agent](notebooks/agent/preset_agent.py)** — generates a first-draft `preset.yaml` from a UC table or raw log samples via the Databricks Foundation Model API; useful when raw data cannot leave the customer environment.
- **[Preset Explorer](notebooks/explorer/preset_explorer.py)** — run bronze, silver, and gold transforms in batch against sample data, preview outputs, and iterate on YAML before production deployment.
- **[Pipeline Profiler](notebooks/profiler/pipeline_profiler.py)** — schema diff, null-rate profile, E2E sample run, and OCSF coverage check. Outputs a timestamped Markdown report to a Volume path.

> Both notebooks require PyYAML — available in serverless environment **v2+**. If you see `ModuleNotFoundError: No module named 'yaml'`, switch to the latest environment version in the notebook's Environment panel.

---

## Key Features

- **Agentic AI preset authoring** — generate first-draft presets from UC table schemas and raw log samples
- **Self-contained deployment** — no dependencies on external DSL infrastructure
- **OCSF-compliant** — outputs data in Open Cybersecurity Schema Framework format
- **Multiple execution modes** — Spark Declarative Pipelines (SDP) or standalone Spark jobs (SSS)
- **Flexible input sources** — Databricks Volumes, S3, ADLS, GCS, and more via Auto Loader
- **Secret management** — reference Databricks Secrets via `{{secrets/<scope>/<key>}}`
- **Streaming or batch** — run continuously or triggered with `availableNow`

---

## Supported Data Sources

DSL Lite ingests from file-based sources via Databricks Auto Loader:
- **Cloud Storage**: S3, ADLS Gen2, Google Cloud Storage
- **Databricks Volumes**: Unity Catalog volumes
- **Log Formats**: JSON, JSON Lines, CSV, Parquet, text/syslog, and more

---

## License & Attribution

**Copyright © Databricks, Inc.** — Developed and maintained by Databricks Forward Deployed Engineering. Available to support customers and the broader community in building cybersecurity solutions on Databricks. For production support and customization, contact your Databricks account team.

---

**Built with 💜 by Databricks Forward Deployed Engineering**
