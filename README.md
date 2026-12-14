# Sailfish · DSL Lite
### Cybersecurity Data Engineering & Agentic AI on Databricks

> **🏗️ Databricks Accelerator** · **🛡️ Cybersecurity Data Engineering** · **🤖 Agentic AI**
>
> Built by Databricks Forward Deployed Engineering
>
> **Builder & Author:** Garrett R Peternel | *Cybersecurity Data Engineering & Agentic AI, FDE @ Databricks*

## Overview

**Sailfish** (a.k.a. **DSL Lite**) is a reusable Databricks accelerator for cybersecurity data engineering. Preset YAML files drive a Bronze → Silver → Gold medallion pipeline that normalizes raw security logs into [OCSF](https://schema.ocsf.io/) 1.7.0-compliant gold tables — production-grade pipelines with minimal configuration.

> **🚀 New to ⛵🐟? → [Getting Started guide](docs/getting-started.md)** — deploy your first OCSF pipeline end-to-end in ~15 minutes using the sample data bundled in this repo.
>
> **🧭 Building a production cyber lakehouse? → [Best Practices guide](docs/best-practices.md)** — landing-zone layout, log-delivery-method identification, Unity Catalog naming, and the pipeline/data-management practices that keep a deployment trustworthy at scale.
>
> **🌊 Designing the data flow? → [Architecture guide](docs/sailfish_features/architecture.md)** — the medallion layers, data flow by log format, OCSF metadata mapping, and performance guidelines.
>
> **⚙️ Customizing a deployment? → [Advanced Configuration guide](docs/sailfish_features/advanced-configuration.md)** — skipping layers, per-table catalog/database routing, fully qualified table paths, SSS job setup, and schema maintenance.
>
> **🔁 Resetting or reprocessing a pipeline? → [Checkpoint Management guide](docs/sailfish_features/checkpoint-management.md)** — resets, broken-stream recovery, pipeline moves/splits, and reprocessing history without losing data or duplicating gold rows.
>
> **🥅 Keeping data pollution out of silver and gold? → [Schema Guardrails guide](docs/sailfish_features/schema-guardrails.md)** — per-preset record contracts that stop other formats, other log types, and mis-parsed rows (from feeds with no data contract) at the bronze → silver hop, one shared quarantine table for every reject, ready-made contracts for JSON, CSV, Avro, and syslog, and one lakehouse-wide SQL alert.
>
> **🚨 Catching format or schema changes? (experimental) → [Drift Monitoring guide](docs/sailfish_features/drift-monitoring.md)** — a lakehouse-wide monitor (SDP pipeline or SSS job) + SQL alerts and a dashboard that flag new file shapes, payload formats, keys, null-rate jumps, quarantined rows and silent feeds across bronze, silver and OCSF gold.

---

## What is Sailfish?

| | Word | What it means in Sailfish |
|--|------|--------------------------|
| **S** | **Security** | Normalizes any security log source into [OCSF](https://schema.ocsf.io/) 1.7.0 gold tables across 25 event classes — an open, schema-enforced data foundation in Unity Catalog for detection engineering, threat hunting, and compliance. |
| **A** | **Agentic** | Built-in AI coding assistant context drives preset authoring; the [Preset Agent](notebooks/agent/preset_agent.py) generates first-draft YAML from raw logs or UC table schemas and the [Preset Explorer](notebooks/explorer/preset_explorer.py) iterates on it interactively — onboarding a new source in minutes, not hours. |
| **I** | **Intelligence** | Built on the Databricks Data Intelligence Platform — Unity Catalog governs every gold table and Genie Agents enables natural language querying over normalized security data semantics. |
| **L** | **Lakehouse** | Bronze → Silver → Gold on Delta Lake — ACID transactions, time travel, and liquid clustering in one open, cloud-agnostic format; the [OCSF DDL](notebooks/ddl/create_ocsf_tables.py) provisions 26 typed gold tables governed by Unity Catalog. |
| **F** | **Fast** | Databricks Auto Loader + Spark Declarative Pipelines with continuous or `availableNow` micro-batch ingestion; `dsl_id` deterministic deduplication via optional `eventId` makes reruns and backfills safe without duplicating rows. |
| **I** | **Integrative** | One preset YAML is the single integration point for any cybersecurity vendor log from cloud-agnostic object storage — curating and reshaping heterogeneous data sources into a shared OCSF schema so every vendor feeds the same analytics framework. |
| **S** | **Secure** | Serverless compute, Unity Catalog RBAC on every gold table, and DAB `run_as` service principals enforce least-privilege execution; raw logs never leave the customer environment during agentic preset authoring. |
| **H** | **Harmonized** | All framework components — Auto Loader ingestion, preset transforms, OCSF gold tables, and validation tooling — are tied together under [Declarative Automation Bundles](bundles/README.md) with a single `databricks.yml` per SDP/SSS pipeline; the [Pipeline Profiler](notebooks/profiler/pipeline_profiler.py) ensures schema correctness and data quality across every deployment. |

---

## Architecture

Sailfish implements a **Bronze** (ingest & amend) → **Silver** (parse & curate) → **Gold** (map & normalize to OCSF) medallion architecture optimized for security data pipelines.

<p align="center">
  <img src="docs/sdp_pipeline_graph.png" alt="Example pipeline graph (bronze, silver, gold)" width="427"/>
</p>

*Figure: Example Sailfish pipeline graph showing Auto Loader (bronze), silver transform, and multiple OCSF gold table sinks.*

---

## Project Structure

```
sailfish/
├── src/              # Python engine (DSL core, SDP + SSS entry points)
├── pipelines/        # Preset YAML configurations
│   ├── starters/     #   31 ready-to-use presets — AWS, Azure, GCP, Cloudflare, Corelight, Microsoft Defender, Zscaler ZIA
│   ├── examples/     #   reference presets (Cisco, Zeek, Cloudflare, GitHub, Okta, AWS)
│   ├── customers/    #   customer-private presets
│   └── templates/    #   scaffold for new presets
├── bundles/          # Declarative Automation Bundles (see bundles/README.md)
│   ├── examples/     #   reference bundles
│   ├── customers/    #   customer-private bundles
│   ├── dashboards/   #   the six OCSF dashboards
│   ├── guardrails/   #   shared quarantine table + alert (record-contract failures)
│   ├── monitoring/   #   drift monitor, experimental (pipeline or job, SQL alerts, dashboard)
│   └── templates/    #   scaffold for new bundles
├── notebooks/        # Databricks notebooks
│   ├── ddl/          #   OCSF gold table creation + customer DDL extensions
│   ├── explorer/     #   interactive preset development
│   ├── agent/        #   agentic preset authoring
│   ├── genie/        #   Genie Agent preset mapping & authoring (no coding agent)
│   ├── profiler/     #   schema diff, data profile, OCSF coverage
│   ├── delta_lake/   #   Delta Lake maintenance utilities (ALTER TABLE, DDL backfill)
│   ├── guardrails/   #   quarantine table setup, alert view, retention
│   ├── monitoring/   #   drift monitor (experimental): format/schema/parse changes across layers
│   ├── sql_queries/  #   OCSF detection & hunting queries (auth, network, IAM, findings, threat)
│   └── sql_dashboards/ # Lakeview dashboards for OCSF event classes
├── ocsf/             # OCSF field templates (25 event classes + base_event + extensions)
├── docs/             # Guides: getting started, best practices, architecture, advanced config, checkpoints
│   └── schemas/      #   OCSF gold table schemas — single source of truth for the DDL
├── vault/            # Operational scripts, validators and guides
└── raw_logs/         # Sample logs for local development
```

---

## Validation

Every change to presets, templates, schemas, skills or queries is checked offline (no workspace needed); all must exit 0 before you commit:

```bash
python3 vault/schema_lib.py check        # DDL column bodies == docs/schemas; class_uid headers agree
python3 vault/check_ocsf_enums.py        # every enum id/name + class identity vs OCSF 1.7.0 (docs, skills, templates, presets, SQL)
python3 vault/validate_preset.py         # preset structure, gold field order, well-formed SQL, base_event filter rule
python3 vault/check_preset_fields.py     # every preset gold field exists in the DDL
python3 vault/check_template_fields.py   # every DDL column has a template entry
```

See [vault/README.md](vault/README.md) for what each one checks.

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
- **[Preset Mapping Genie](notebooks/genie/preset_genie_builder.py)** — stands up a **Genie Agent** scoped to a bronze table and its OCSF gold target(s) to explore the live payload, measure field coverage, and suggest variant→OCSF mappings.
- **[Pipeline Profiler](notebooks/profiler/pipeline_profiler.py)** — schema diff, null-rate profile, E2E sample run, and OCSF coverage check. Outputs a timestamped Markdown report to a Volume path.
- **[SQL Queries](notebooks/sql_queries/)** — ready-to-run detection and threat hunting queries across OCSF event classes: authentication, network, IAM, endpoint, findings, and correlation.
- **[SQL Dashboards](notebooks/sql_dashboards/)** — Lakeview dashboards for each OCSF domain (identity, network, endpoint, findings, application, overview); deploy all six with [`bundles/dashboards/`](bundles/dashboards/databricks.yml), which points their queries (bare OCSF table names) at your gold tables via `gold_catalog` / `gold_database` (default `sailfish.ocsf`) and can refresh them on a schedule. To import one by hand, set each dataset's catalog and schema to your gold location in the dashboard editor. Deploy steps: [Dashboards](bundles/README.md#dashboards).
- **[Drift Monitor](notebooks/monitoring/)** *(experimental)* — hourly, lakehouse-wide format/schema/parse drift profiling with one alert view per check, as an SDP pipeline (`sdp_drift_monitor.py`, default) or an SSS job (`sss_drift_monitor.py`), sharing `drift_lib.py`; `drift_monitor_sbx.py` proves it on synthetic data in a sandbox. Deployed with SQL alerts and the drift dashboard by [`bundles/monitoring/`](bundles/monitoring/databricks.yml).
- **[Delta Lake Utilities](notebooks/delta_lake/)** — ALTER TABLE scripts for schema evolution and DDL backfill helpers for existing OCSF gold tables.

> All notebooks require PyYAML — available in serverless environment **v2+**. If you see `ModuleNotFoundError: No module named 'yaml'`, switch to the latest environment version in the notebook's Environment panel.

---


## Supported Data Sources

Sailfish ingests from file-based sources via Databricks Auto Loader:
- **Cloud Storage**: S3, ADLS Gen2, Google Cloud Storage
- **Databricks Volumes**: Unity Catalog volumes
- **Log Formats**: JSON, JSON Lines, CSV, Parquet, Avro, text/syslog, and more

---

## License & Attribution

**Copyright © Databricks, Inc.** — Developed and maintained by Databricks Forward Deployed Engineering. Available to support customers and the broader community in building cybersecurity solutions on Databricks. For production support and customization, contact your Databricks account team.

---

**Built with 💜 by Databricks Forward Deployed Engineering**
