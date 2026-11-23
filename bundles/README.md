# Sailfish — Declarative Automation Bundles

Each subdirectory under `bundles/examples/` and `bundles/customers/` is a self-contained Declarative Automation Bundle for a single Sailfish pipeline. Bundles are isolated by `source/source_type`, matching the structure of the `pipelines/` directory.

```
bundles/
  examples/                  ← reference bundles shipped with the repo (public)
    cisco/ios/
    cloudflare/gateway_dns/
    github/audit_logs/
    okta/system_log/
    zeek/conn/
    aws/vpc_flowlogs/
  customers/                 ← customer-private bundles
    <source>/<source_type>/
  dashboards/                ← the six OCSF dashboards (one per workspace)
  guardrails/                ← shared quarantine table + alert (one per workspace)
  monitoring/                ← drift monitor, experimental (one per workspace)
  templates/                 ← starting scaffolds for new bundles
```

Each bundle deploys and operates independently — changes to one pipeline never affect another.

---

## Prerequisites

- **Databricks CLI** — **v1.0+ recommended**. All bundles set `engine: direct` (see [Deployment engine](#deployment-engine)); the direct engine and the `bundle deployment migrate` command require a recent CLI. [install](https://docs.databricks.com/dev-tools/cli/install.html)
- **Authentication** — configure a CLI profile:
  ```bash
  databricks configure --profile DEFAULT
  ```
- **Unity Catalog** — required for all modes
- **DBR 16.0+ / Spark 4.1+** — required for SDP mode
- **sailfish available in Databricks Workspace** — the bundle references source files by workspace path (see `repo_path` below); the repo must be accessible in the workspace via Repos or Workspace Files
- **OCSF gold tables created** — run [`notebooks/ddl/create_ocsf_tables.py`](../notebooks/ddl/create_ocsf_tables.py) once per environment before deploying any pipeline (it drops and recreates every table; to add a new table such as `base_event` to an existing environment, follow [Upgrading an existing environment](../docs/best-practices.md#upgrading-an-existing-environment) instead). Bronze/silver schemas are not created automatically — either run `CREATE DATABASE IF NOT EXISTS` yourself, or enable `resources/db.yml` (see [Creating the vendor schema](#creating-the-vendor-schema-optional) below) to have the bundle create it on deploy.

---

## Bundle Structure

Every bundle follows the same structure:

```
bundles/<collection>/<source>/<source_type>/
  databricks.yml          ← bundle config: variables, targets, execution mode
  resources/
    sdp.yml               ← SDP pipeline resource (Lakeflow, serverless)
    sss.yml               ← SSS job resource (classic compute, Bronze→Silver→Gold)
    db.yml                ← optional: creates the bronze/silver vendor schema
    schedule.yml          ← optional: job that runs a triggered pipeline on schedule_cron (see Scheduling)
```

Where `<collection>` is `examples` (reference presets) or `customers` (private customer presets). The `collection` variable in `databricks.yml` selects the matching `pipelines/<collection>/...` path at deploy time.

### Execution mode

Each `databricks.yml` has an `include` block that selects the execution mode, plus optional lines for schema creation and a schedule. Edit it to switch between SDP and SSS, and uncomment `db.yml` / `schedule.yml` if you want them:

```yaml
# Option 1: SDP — Lakeflow Spark Declarative Pipeline (recommended, serverless)
# Option 2: SSS — Spark Structured Streaming, classic compute (swap the line below)
# Option 3: db.yml — optional. Has this bundle create the bronze/silver vendor
#   schema (bronze_catalog/bronze_database) on deploy, instead of running
#   `CREATE DATABASE IF NOT EXISTS` manually. Requires bronze_catalog to be set
#   to a real Unity Catalog catalog (not left blank).
# Option 4: schedule.yml — optional. A job that runs the pipeline on a schedule
#   (cadence set by schedule_cron). Only for triggered runs: skip it if the
#   pipeline is continuous. Defaults to SDP; for SSS swap the task inside it.
include:
  - resources/sdp.yml
  # - resources/sss.yml
  # - resources/db.yml
  # - resources/schedule.yml
```

---

## Deployment engine

Every bundle sets `engine: direct` in the `bundle:` block of its `databricks.yml`:

```yaml
bundle:
  name: dsl_lite_<source>_<source_type>
  engine: direct
```

The **direct** engine deploys resources straight through the Databricks REST APIs instead of Terraform — no `terraform` binary or provider download, so deploys are faster and work in locked-down networks with no egress to the HashiCorp/Terraform registry. It is the CLI default on v1.12+, but every bundle pins it explicitly so behavior is identical regardless of which CLI version deploys it.

New bundles scaffolded from `bundles/templates/` or the [New Preset Bundle notebook](../vault/new_preset_bundle.py) include it automatically — nothing extra to do.

### Converting an existing (Terraform-deployed) bundle

If a bundle was already deployed with the older Terraform engine, adding `engine: direct` alone is **not** enough — you must convert the deployment state so the direct engine *adopts* the existing resources by ID instead of recreating them. (Recreating a pipeline would give it a brand-new pipeline ID and lose its update history.)

```bash
cd bundles/<collection>/<source>/<source_type>

# 1. Ensure engine: direct is set in databricks.yml (already set in all shipped bundles)

# 2. Convert the Terraform state to a direct-engine state file — local only, nothing deployed yet
databricks bundle deployment migrate -t <target>

# 3. (optional) Preview — confirm resources are UPDATE, not CREATE
databricks bundle plan -t <target>

# 4. Finalize — pushes the new state (resources.json) to the workspace
databricks bundle deploy -t <target>
```

`bundle deployment migrate` reads resource IDs from the existing Terraform state and writes a direct-engine state file (`resources.json`) with the same lineage — it does **not** touch deployed resources. After the finalizing `deploy`, subsequent deploys use the direct engine automatically.

**Notes:**
- **Run it per target.** State is stored per-target in each workspace, so migrate + deploy once for every target you previously deployed with Terraform (`dev`, `stg`, `prd`) in its respective workspace.
- **CLI version matters in the environment you deploy from.** `bundle deployment migrate` requires CLI **v1.0+**. If you deploy from a Databricks cluster terminal, check `databricks -v` *there*, not just on your laptop.
- **Never-deployed bundles need nothing.** A bundle scaffolded but never `deploy`ed has no Terraform state to migrate — just `databricks bundle deploy` and it uses the direct engine from the start.
- **Verify after:** `databricks bundle summary -t <target>` — the pipeline ID should be unchanged.

---

## Quick Start (SDP — Recommended)

```bash
# Navigate to the bundle for your pipeline
cd bundles/examples/cisco/ios

# 1. Set repo_path, workspace host, and catalog variables in databricks.yml
#    repo_path example: /Workspace/Repos/user@domain.com/sailfish
#    Update autoloader.inputs path in preset.yaml to your UC Volume (CHANGE ME)

# 2. Validate
databricks bundle validate -t dev

# 3. Deploy
databricks bundle deploy -t dev

# 4. Run
databricks bundle run cisco_ios_sdp -t dev
```

---

## Available Bundles

All paths below are under `bundles/examples/`.

| Path | Resource key (SDP) | Resource key (SSS) | Gold tables (OCSF) |
|---|---|---|---|
| `cisco/ios` | `cisco_ios_sdp` | `cisco_ios_sss` | authentication, authorize_session, network_activity, process_activity |
| `cloudflare/gateway_dns` | `cloudflare_gateway_dns_sdp` | `cloudflare_gateway_dns_sss` | dns_activity |
| `github/audit_logs` | `github_audit_logs_sdp` | `github_audit_logs_sss` | account_change, authentication, authorize_session, user_access, group_management, entity_management, api_activity |
| `okta/system_log` | `okta_system_log_sdp` | `okta_system_log_sss` | authentication, account_change, group_management |
| `zeek/conn` | `zeek_conn_sdp` | `zeek_conn_sss` | network_activity |
| `aws/vpc_flowlogs` | `aws_vpc_flowlogs_sdp` | `aws_vpc_flowlogs_sss` | network_activity |

Three lakehouse-wide bundles sit outside `examples/`, one per workspace rather than one per pipeline:

| Path | Deploys |
|---|---|
| `monitoring/` | *(experimental)* drift monitor (SDP pipeline or SSS job), 4 grouped SQL alerts (pollution / parse quality / flow / info), and the drift monitoring dashboard ([guide](../docs/sailfish_features/drift-monitoring.md)) |
| `dashboards/` | the six OCSF security dashboards from `notebooks/sql_dashboards/`, pointed at your gold tables by `gold_catalog` / `gold_database` (default `sailfish` / `ocsf`) |
| `guardrails/` | the shared quarantine table (rows that failed any preset's record contract), one SQL alert on it, and a daily setup & retention job ([guide](#guardrails-quarantine-alert)) |

---

## Dashboards

Sailfish ships seven AI/BI dashboards, deployed by **two separate bundles**. Deploy one or both; neither creates or changes the other's dashboards.

| Bundle | Dashboards | Reads | Source files |
|---|---|---|---|
| `bundles/dashboards/` | the six OCSF dashboards: Overview, Identity & Access, Network, Endpoint & Execution, Findings & Risk, Application / Data / Email | your OCSF gold tables | `notebooks/sql_dashboards/*.lvdash.json` |
| `bundles/monitoring/` | **Sailfish - Drift Monitoring** (with the drift monitor's pipeline/job and SQL alerts) | the drift monitor's profile tables and `alert_*` views | `notebooks/monitoring/drift_monitoring.lvdash.json` |

Both need a SQL warehouse (serverless or pro). Dashboards are created with `embed_credentials: false`, so every viewer queries with their own identity and needs `SELECT` on the tables behind it. `users` gets `CAN_READ`.

### OCSF dashboards (`bundles/dashboards/`)

| Variable | Required | Default | Set it to |
|---|---|---|---|
| `warehouse_id` | yes | none | the warehouse the dashboards run on |
| `gold_catalog` | no | `sailfish` | the catalog of your OCSF gold tables |
| `gold_database` | no | `ocsf` | the schema of your OCSF gold tables |
| `refresh_cron` | no | `0 15 * * * ?` (hourly at :15) | how often the refresh job refreshes all six dashboards (Quartz cron) |
| `refresh_timezone` | no | `UTC` | the timezone `refresh_cron` is evaluated in |

```bash
cd bundles/dashboards
databricks bundle validate -t dev --var warehouse_id=<id> --var gold_catalog=<catalog> --var gold_database=<schema>
databricks bundle deploy   -t dev --var warehouse_id=<id> --var gold_catalog=<catalog> --var gold_database=<schema>
databricks bundle summary  -t dev        # prints each dashboard's URL
databricks bundle run sailfish_ocsf_dashboards_refresh -t dev   # optional: refresh all six once now
```

The bundle deploys the six dashboards plus one job, **Sailfish - OCSF Dashboards (refresh)** (`resources/refresh.yml`).

- **Workspace Deploy button:** it can't pass `--var`. Uncomment and fill in `warehouse_id` (and `gold_catalog` / `gold_database` if your gold tables aren't in `sailfish.ocsf`) under the target's `variables:` block in `bundles/dashboards/databricks.yml`.
- **Data:** the dashboards show data as soon as your Sailfish pipelines have written gold rows. Widgets for OCSF classes you don't ingest stay empty.
- **Refresh schedule:** the refresh job refreshes all six dashboards in parallel on `refresh_cron`. The default, hourly at :15, runs 15 minutes after the pipelines' default hourly `schedule_cron`, so gold has new rows by then. Examples: every 2 min `0 0/2 * * * ?`, every 10 min `0 0/10 * * * ?`, every Friday 17:00 `0 0 17 ? * FRI`. For continuous refresh, replace the job's `schedule:` block with `continuous: {}` (the warehouse never idles, so it costs the most). The job is paused in `dev`/`stg` and live in `prd` (each target's `trigger_pause_status`). To deploy the dashboards without it, comment out `resources/refresh.yml` in `include:`.
- **Importing one by hand** (no bundle): the queries use bare table names (`FROM authentication`), so after importing a `.lvdash.json`, set each dataset's catalog and schema to your gold location in the dashboard editor.

### Drift monitoring dashboard (`bundles/monitoring/`)

The dashboard comes with the drift monitor, so deploying it also creates the profiling pipeline (or job) and the 4 grouped SQL alerts. Full setup is in the [Drift Monitoring guide](../docs/sailfish_features/drift-monitoring.md#deploy).

| Variable | Required | Default | Set it to |
|---|---|---|---|
| `warehouse_id` | yes | none | the warehouse the alerts and dashboard run on |
| `alert_email` | yes | none | who receives drift alerts and job-failure emails |
| `ops_catalog` | no | `sailfish` | where the monitor writes its profile tables and views |
| `ops_schema_name` | no | `ops` (per user in `dev`) | the schema for those tables |

```bash
cd bundles/monitoring
databricks bundle validate -t dev --var warehouse_id=<id> --var alert_email=<you@example.com>
databricks bundle deploy   -t dev --var warehouse_id=<id> --var alert_email=<you@example.com>
databricks bundle run sailfish_drift_monitor_sdp_schedule -t dev   # first run fills the dashboard
databricks bundle summary  -t dev                                   # prints the dashboard URL
```

- **Workspace Deploy button:** uncomment and fill in `warehouse_id` and `alert_email` (and the ops variables if needed) under the target's `variables:` block in `bundles/monitoring/databricks.yml`.
- **Data:** the dashboard stays empty until the monitor has run at least once against its ops schema. In `dev` the job and alerts deploy **paused**, so run the job by hand (above).
- **Demo without production drift:** run `notebooks/monitoring/drift_monitor_sbx.py` in a sandbox catalog with `engine = sdp` (the engine this bundle includes by default; an ops schema remembers its engine and refuses a silent switch), then deploy with `--var ops_catalog=<sandbox catalog> --var ops_schema_name=sailfish_drift_sbx_ops --var catalogs=<sandbox catalog>` to see every chart light up on synthetic data. The sandbox already filled that ops schema, so skip the `bundle run`. Afterwards, rerun the sandbox with `cleanup = yes`: its `demo_*` tables are built to fire every alert, and any monitor that scans their catalog will pick them up.

### Finding and removing the dashboards

- **Find:** `databricks bundle summary -t <target>` lists each dashboard with its URL. In the UI they're under **Dashboards**, named `Sailfish - …`; `dev` deployments carry a `[dev …]` prefix.
- **Remove:** `databricks bundle destroy -t <target>` in that bundle's folder removes only that bundle's dashboards and jobs (the refresh job for `bundles/dashboards`; the pipeline/job and alerts for `bundles/monitoring`). Tables are never dropped.

---

## Guardrails (quarantine alert)

Presets with a [record contract](../docs/sailfish_features/schema-guardrails.md) send the rows that fail it (a silver transform with `quarantine: true`) to **one shared quarantine table**, the same way gold flows append to the shared OCSF tables. `bundles/guardrails/` creates that table and alerts when it receives rows. Deploy it once per workspace, **before** the first preset with a quarantine transform, because pipelines append to an existing table.

| Variable | Required | Default | Set it to |
|---|---|---|---|
| `warehouse_id` | yes | none | the warehouse the alert runs on |
| `alert_email` | yes | none | who gets the alert and job-failure emails |
| `quarantine_catalog` / `quarantine_database` / `quarantine_table` | no | `sailfish` / `data_ops` / `quarantine` | where the shared table lives; keep equal to the pipeline bundles' variables of the same names |
| `lookback_hours` | no | `24` | how recent a quarantined row must be to keep the alert triggered |
| `retention_days` | no | `30` | delete quarantined rows older than this; `0` keeps everything |

```bash
cd bundles/guardrails
databricks bundle validate -t dev --var warehouse_id=<id> --var alert_email=<you@example.com>
databricks bundle deploy   -t dev --var warehouse_id=<id> --var alert_email=<you@example.com>
databricks bundle run sailfish_guardrails_setup -t dev     # creates the table + alert view
```

- **What it deploys:** the job **Sailfish - Guardrails (quarantine setup & retention)**, daily at 03:00 UTC. It creates or upgrades the table from the engine's column list, rebuilds the `<table>_alert` view and applies retention. It also deploys the alert **Sailfish guardrails — rows failed a record contract (quarantined)**, evaluated at :10 past the hour against that view. Nothing runs per preset.
- **Permissions:** each pipeline with a quarantine transform needs `USE CATALOG` / `USE SCHEMA` and `MODIFY` + `SELECT` on the table, like gold. The setup job needs `CREATE SCHEMA` / `CREATE TABLE` the first time.
- **Paused targets:** in `dev` / `stg` the job and the alert deploy paused. Run the job once by hand, then unpause both together.
- **Triage:** `SELECT * FROM sailfish.data_ops.quarantine WHERE preset = '<name>' ORDER BY quarantined_time DESC` shows every rejected row with its source file, payload and bronze metadata.
- Full details, including what the alert can't see: [Alerting on quarantine](../docs/sailfish_features/schema-guardrails.md#alerting-on-quarantine).

---

## Variables

Each bundle's `databricks.yml` defines the same set of variables. All root-level defaults are **placeholders** — set real values in the `targets` section.

| Variable | Default | Used by | Notes |
|---|---|---|---|
| `collection` | `"examples"` | SDP + SSS | Selects which `pipelines/` subfolder the bundle points at — `examples` for reference presets, `customers` for private presets |
| `source` | varies | SDP + SSS | Log source identifier (e.g. `aws`, `cisco`, `cloudflare`) — used to locate the preset and name tables |
| `source_type` | varies | SDP + SSS | Log source type identifier (e.g. `vpc_flowlogs`, `ios`, `gateway_dns`) — paired with `source` to form the pipeline path |
| `repo_path` | `${workspace.file_path}` | SDP + SSS | Resolves to the bundle's deployed file path by default; override for CI/CD or Repos checkouts |
| `bronze_catalog` | `""` | SDP only | Leave empty to use database name only |
| `silver_catalog` | `""` | SDP only | Leave empty to use database name only |
| `gold_catalog` | `""` | SDP only | Required for SDP — must be a valid UC catalog |
| `bronze_database` | varies | SDP + SSS | Bronze schema (e.g. `cisco`, `github`) |
| `silver_database` | varies | SDP + SSS | Silver schema (e.g. `cisco`, `github`) |
| `gold_database` | `"ocsf"` | SDP + SSS | Gold (OCSF) schema |
| `quarantine_catalog` | `"sailfish"` | SDP + SSS | Catalog of the shared quarantine table that `quarantine: true` silver transforms append to ([Guardrails](#guardrails-quarantine-alert)) |
| `quarantine_database` | `"data_ops"` | SDP + SSS | Schema of the shared quarantine table |
| `quarantine_table` | `"quarantine"` | SDP + SSS | Name of the shared quarantine table. Keep all three equal to `bundles/guardrails`' |
| `sss_checkpoints_base` | placeholder | SSS only | Base Volume path for streaming checkpoints |
| `spark_version` | `"16.4.x-scala2.12"` | SSS only | DBR version for classic job clusters |
| `node_type_id` | `"i3.xlarge"` | SSS only | AWS default — Azure: `Standard_D4ds_v5`, GCP: `n2-highmem-4` |

### `collection` — pipeline collection

The `collection` variable controls which subfolder under `pipelines/` the bundle reads its preset from. It defaults to `examples` (reference presets shipped with the repo). For customer-private presets, set it to `customers`:

```yaml
# bundles/customers/okta/system_log/databricks.yml
variables:
  collection:
    default: customers   # points to pipelines/customers/okta/system_log/preset.yaml
```

The bundle path (`bundles/examples/` or `bundles/customers/`) and the pipeline path (`pipelines/examples/` or `pipelines/customers/`) always mirror each other — the `collection` variable keeps them in sync at deploy time without duplicating any source code.

---

### `repo_path` — workspace path to sailfish

The bundle references all source files (`sdp_medallion.py`, `sss_bronze.py`, preset YAMLs, etc.) by their absolute workspace path via `${var.repo_path}`. This avoids DABs sync boundary restrictions — the bundle deploys the pipeline/job *configuration* and points it at code that already lives in your workspace.

Set `repo_path` to wherever sailfish is accessible in your workspace:

```yaml
# Databricks Repos checkout:
repo_path: /Workspace/Repos/user@domain.com/sailfish

# Workspace Files upload:
repo_path: /Workspace/Users/user@domain.com/sailfish
```

Set this per-target in `databricks.yml`:

```yaml
targets:
  dev:
    variables:
      repo_path: /Workspace/Repos/user@domain.com/sailfish
  prd:
    variables:
      repo_path: /Workspace/Repos/svc-account@domain.com/sailfish
```

### Catalog routing in SDP

SDP supports independent catalog per layer. Set in the `targets` section of `databricks.yml`:

```yaml
targets:
  dev:
    variables:
      bronze_catalog:  "cyber_lakehouse"
      silver_catalog:  "cyber_lakehouse"
      gold_catalog:    "cyber_lakehouse"
      # bronze/silver/gold_database default to ${workspace.current_user.short_name} in dev
  stg:
    variables:
      bronze_catalog:  "cyber_lakehouse"
      silver_catalog:  "cyber_lakehouse"
      gold_catalog:    "cyber_lakehouse"
      bronze_database: "cisco"
      silver_database: "cisco"
      gold_database:   "ocsf"
  prd:
    variables:
      bronze_catalog:  "cyber_lakehouse"
      silver_catalog:  "cyber_lakehouse"
      gold_catalog:    "cyber_lakehouse"
      bronze_database: "cisco"
      silver_database: "cisco"
      gold_database:   "ocsf"
```

Tables will be created at:
- Bronze: `cyber_lakehouse.cisco.<bronze_table>`
- Silver: `cyber_lakehouse.cisco.<silver_table>`
- Gold:   `cyber_lakehouse.ocsf.<ocsf_table>`

### Catalog routing in SSS

SSS notebooks accept a single database string — there is no separate catalog parameter. To include a catalog, use `catalog.database` format in the database variable:

```yaml
variables:
  source_database: "cyber_lakehouse.cisco"   # catalog.database
  gold_database:   "cyber_lakehouse.ocsf"
```

### Creating the vendor schema (optional)

Bronze and silver tables for a pipeline share a single schema — the "vendor db" (e.g. `cisco`, `github`). By default this schema is not created for you; either run `CREATE DATABASE IF NOT EXISTS` yourself, or uncomment `resources/db.yml` in the `include` block to have the bundle create it on deploy:

```yaml
resources:
  schemas:
    cisco_ios_db:
      catalog_name: ${var.bronze_catalog}
      name: ${var.bronze_database}
      lifecycle:
        prevent_destroy: true
```

Notes:
- `catalog_name` requires `bronze_catalog` to be set to a real Unity Catalog catalog — it cannot be left blank like the SDP-only default.
- This resource only creates the bronze/silver schema, not the gold (`ocsf`) schema, which is shared across every pipeline and created once via [`notebooks/ddl/create_ocsf_tables.py`](../notebooks/ddl/create_ocsf_tables.py).
- `lifecycle.prevent_destroy: true` stops `databricks bundle destroy` from dropping the schema (and the data in it) when you tear down a pipeline.

---

## Targets

Each bundle has three pre-configured targets:

| Target | Mode | Notes |
|---|---|---|
| `dev` | development | Default; pipelines in dev mode, triggers paused, databases scoped to current user |
| `stg` | production | Pre-production validation; triggers paused |
| `prd` | production | Triggers unpaused |

Update `workspace.host` and `workspace.profile` in each target to match your workspace and CLI profile.

---

## SDP — Additional Options

### Skipping layers

To reuse existing Bronze or Silver tables, edit the `configuration` block in `resources/sdp.yml`:

```yaml
configuration:
  dsl_lite.skip_bronze: "true"    # skip ingestion, use existing bronze table
  dsl_lite.skip_silver: "false"
```

### Continuous mode

SDP pipelines run in triggered (batch) mode by default. To stream continuously, set `continuous: true` in `resources/sdp.yml`. This can also be toggled in the Lakeflow UI after deployment.

### Scheduling

SDP pipelines can't carry a schedule themselves, so the schedule lives on a small **job** in `resources/schedule.yml` (template: `bundles/templates/schedule.yml`). Turn it on by uncommenting its line in `databricks.yml`:

```yaml
include:
  - resources/sdp.yml
  - resources/schedule.yml
```

The job runs the pipeline with a `pipeline_task` on the cadence set by two variables (the OCSF dashboards have their own `refresh_cron` / `refresh_timezone`; see [Dashboards](#dashboards)):

| Variable | Default | Examples |
|---|---|---|
| `schedule_cron` | `0 0 * * * ?` (hourly) | every 2 min `0 0/2 * * * ?`, every 10 min `0 0/10 * * * ?`, every Friday 17:00 `0 0 17 ? * FRI` |
| `schedule_timezone` | `UTC` | `America/New_York` |

```bash
databricks bundle deploy -t prd --var schedule_cron="0 0/10 * * * ?"
databricks bundle run <source>_<source_type>_schedule -t dev    # one-off run
```

- **Triggered pipelines only:** with `continuous: true` the pipeline runs nonstop and picks up files as they land, so leave `schedule.yml` out. It only applies with `continuous: false`.
- **SSS:** swap the job's `pipeline_task` for the commented `run_job_task`, which runs the `<source>_<source_type>_sss` job.
- **Per-target behavior:** each target's `trigger_pause_status` preset applies, so the job deploys paused in `dev`/`stg` and runs in `prd`.
- **Overlapping runs:** `max_concurrent_runs: 1` with queueing off. If an update outlasts the interval, the triggers that fire meanwhile are skipped, not stacked.
- **Dashboards:** the OCSF dashboard refresh defaults to :15 past the hour, so it runs after the hourly pipeline schedule has written gold. Keep that offset if you change either cadence.
- **UI alternative:** the pipeline's **Schedule** button creates the same wrapper job, but the bundle doesn't track it.

### Email alerts (prd only)

To send failure alerts by email — but only in production, so `dev`/`stg` stay silent — add a per-target `resources` override under the `prd` target in `databricks.yml` (a commented example ships in `bundles/templates/databricks.yml`):

```yaml
targets:
  prd:
    # ... existing prd config ...
    resources:
      pipelines:
        <source>_<source_type>_sdp:      # must match the key in resources/sdp.yml
          notifications:
            - email_recipients:
                - secops@yourcompany.com
              alerts:
                - on-update-failure
                - on-update-fatal-failure
                - on-flow-failure
```

- **Why per-target**: DAB deep-merges the target `resources` block onto the base pipeline. Because `notifications` is absent from `resources/sdp.yml` and only defined under `prd`, dev and stg deploy with no alerts while prd gets them.
- **Pipeline key must match** the resource key in `resources/sdp.yml` exactly, or DAB creates a second pipeline instead of merging.
- **Alert values**: `on-update-failure`, `on-update-fatal-failure`, `on-flow-failure`, `on-update-success` (omit success for a scheduled pipeline to avoid noise).
- **Verify the scoping** before relying on it:
  ```bash
  databricks bundle validate -t prd -o json   # notifications present
  databricks bundle validate -t dev -o json   # notifications absent
  ```

> **Note**: This `notifications` block is for **SDP pipelines**, which run as standalone (often continuous) pipeline resources — no wrapping job. SSS runs as a **job** and uses a different schema; see [Email alerts (prd only)](#email-alerts-prd-only-1) under SSS below.

---

## SSS — Additional Options

### Continuous mode

By default SSS jobs run in batch mode (`availableNow`). To run continuously, change `continuous: "False"` to `continuous: "True"` in `resources/sss.yml` and remove the `depends_on` blocks so all three tasks start simultaneously.

### Scheduling

Either option works:

- **`resources/schedule.yml`** (same `schedule_cron` / `schedule_timezone` variables as SDP): include it, then swap its `pipeline_task` for the commented `run_job_task`, which runs the `<source>_<source_type>_sss` job. See [SDP Scheduling](#scheduling).
- **Directly on the SSS job:** the SSS job can carry its own schedule, so you can skip the wrapper job and add a `schedule` block to `resources/sss.yml`:

```yaml
resources:
  jobs:
    cisco_ios_sss:
      schedule:
        quartz_cron_expression: "0 0 2 * * ?"   # 2am daily
        timezone_id: "America/Los_Angeles"
        pause_status: UNPAUSED
```

### Email alerts (prd only)

SSS runs as a **job**, so it uses the job `email_notifications` schema (keyed by run outcome) — *not* the pipeline `notifications` block used by SDP. As with SDP, scope it to prd only via a per-target `resources` override in `databricks.yml`:

```yaml
targets:
  prd:
    # ... existing prd config ...
    resources:
      jobs:
        <source>_<source_type>_sss:      # must match the key in resources/sss.yml
          email_notifications:
            on_failure:
              - secops@yourcompany.com
            # on_success / on_start also available; on_duration_warning_threshold_exceeded
            # requires a health rule. Omit on_success to avoid noise.
```

- **Job vs pipeline schema**: jobs use `email_notifications` with `on_start` / `on_success` / `on_failure` recipient lists. Pipelines (SDP) use `notifications` with `email_recipients` + `alerts`. Don't mix them.
- **Per-target + key-match** rules are identical to the SDP case above: define it only under `prd`, and the job key must match `resources/sss.yml`.
- **Task-level alternative**: `email_notifications` can also be set per-task inside the job for finer-grained alerts (e.g. only the gold task).

### Checkpoint volume

A Unity Catalog Volume must exist before running SSS jobs:

```sql
CREATE VOLUME IF NOT EXISTS <catalog>.<schema>.checkpoints;
```

Then set `sss_checkpoints_base` in `databricks.yml` to point to it.

---

## Adding a New Bundle

The fastest way to scaffold a new preset + bundle is the **[New Preset Bundle notebook](../vault/new_preset_bundle.py)**. Run it in your workspace with `SOURCE`, `SOURCE_TYPE`, `VENDOR`, and `LOG_TYPE` set — it creates the full directory structure and fills in all placeholders automatically.

For a manual step-by-step walkthrough see **[CONTRIBUTING.md](../CONTRIBUTING.md#adding-a-new-pipeline)**.

Templates for all five bundle files (`databricks.yml`, `sdp.yml`, `sss.yml`, `db.yml`, `schedule.yml`) also live in `bundles/templates/` if you prefer to copy and edit directly.

---

## Teardown

```bash
cd bundles/examples/cisco/ios
databricks bundle destroy -t dev

databricks bundle destroy -t prd --auto-approve
```
