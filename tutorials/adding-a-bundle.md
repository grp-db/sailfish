# Adding a Bundle for a New Pipeline

This tutorial walks through adding a Declarative Automation Bundle for a new DSL Lite pipeline.
It assumes you have already built the preset for your pipeline (see [building-a-preset-end-to-end.md](building-a-preset-end-to-end.md)).

Throughout this tutorial, replace `<source>` and `<source_type>` with your actual values
(e.g. `source=palo_alto`, `source_type=firewall`).

Bundles live under one of two collections:
- **`bundles/customers/<customer-name>/<source>/<source_type>/`** — customer-private bundles (gitignored, never pushed to the public repo). The matching preset must live at `pipelines/customers/<customer-name>/<source>/<source_type>/preset.yaml`. **Use this for any real customer work.**
- **`bundles/examples/<source>/<source_type>/`** — reference bundles shipped with the repo (public). Only add here if you're contributing a new public example.

This tutorial assumes you're adding a customer bundle — substitute `examples`
for `customers` if you're adding a public example.

---

## Step 1: Create the bundle directory

```bash
mkdir -p bundles/customers/<customer-name>/<source>/<source_type>/resources
```

---

## Step 2: Copy the templates

Templates live in `bundles/templates/`. Copy all three into your new bundle:

```bash
DEST=bundles/customers/<customer-name>/<source>/<source_type>
cp bundles/templates/databricks.yml $DEST/databricks.yml
cp bundles/templates/sdp.yml        $DEST/resources/sdp.yml
cp bundles/templates/sss.yml        $DEST/resources/sss.yml
```

---

## Step 3: Replace placeholders

Each template uses `<source>`, `<source_type>`, `<SOURCE>`, and `<SOURCE_TYPE>` as placeholders.
Replace them in all three files:

| Placeholder | Example value |
|---|---|
| `<source>` | `palo_alto` |
| `<source_type>` | `firewall` |
| `<SOURCE>` | `Palo Alto` |
| `<SOURCE_TYPE>` | `Firewall` |

**`databricks.yml`** — update these fields:

| Find | Replace with |
|---|---|
| `dsl_lite_<source>_<source_type>` | `dsl_lite_palo_alto_firewall` |
| `bundles/customers/<source>/<source_type>` (quick-start path comment) | `bundles/customers/<customer-name>/palo_alto/firewall` |
| `<source>_<source_type>_sdp` (quick start run key) | `palo_alto_firewall_sdp` |
| `default: "<source>"` (bronze/silver database) | `default: "palo_alto"` |
| `collection` default | already `customers` (template default) — change to `examples` only if adding a public example |

**`resources/sdp.yml`** — update these fields:

| Find | Replace with |
|---|---|
| `<source>_<source_type>_sdp` | `palo_alto_firewall_sdp` |
| `<SOURCE> <SOURCE_TYPE> (SDP)` | `Palo Alto Firewall (SDP)` |

The `dsl_lite.config_file` line uses `${var.collection}/${var.source}/${var.source_type}` automatically — no manual path edit needed.

**`resources/sss.yml`** — update these fields:

| Find | Replace with |
|---|---|
| `<source>_<source_type>_sss` | `palo_alto_firewall_sss` |
| `<SOURCE> <SOURCE_TYPE> (SSS)` | `Palo Alto Firewall (SSS)` |
| `pipelines/<source>/<source_type>/preset.yaml` | `pipelines/customers/<customer-name>/palo_alto/firewall/preset.yaml` |
| `<source>_<source_type>` (checkpoint subdirectory) | `palo_alto_firewall` |

---

## Step 4: Set your variables

Open `bundles/customers/<customer-name>/<source>/<source_type>/databricks.yml` and fill in the `targets` section. Each target needs a `workspace.host` and its catalog/database variables:

```yaml
targets:

  dev:
    workspace:
      host: "https://<your-workspace>.azuredatabricks.net"
      profile: DEFAULT
    variables:
      bronze_catalog: "cyber_lakehouse"
      silver_catalog: "cyber_lakehouse"
      gold_catalog:   "cyber_lakehouse"
      # bronze_database/silver_database/gold_database default to ${workspace.current_user.short_name}
    presets:
      pipelines_development: true
      trigger_pause_status: PAUSED

  stg:
    workspace:
      host: "https://<your-stg-workspace>.azuredatabricks.net"
      profile: DEFAULT
      root_path: "/Workspace/dsl_lite_bundles/.bundle/${bundle.name}/${bundle.target}"
    variables:
      bronze_catalog: "cyber_lakehouse"
      silver_catalog: "cyber_lakehouse"
      gold_catalog:   "cyber_lakehouse"
      bronze_database: "palo_alto"
      silver_database: "palo_alto"
      gold_database:   "ocsf"
    presets:
      trigger_pause_status: PAUSED

  prd:
    workspace:
      host: "https://<your-prd-workspace>.azuredatabricks.net"
      profile: DEFAULT
      root_path: "/Workspace/dsl_lite_bundles/.bundle/${bundle.name}/${bundle.target}"
    variables:
      bronze_catalog: "cyber_lakehouse"
      silver_catalog: "cyber_lakehouse"
      gold_catalog:   "cyber_lakehouse"
      bronze_database: "palo_alto"
      silver_database: "palo_alto"
      gold_database:   "ocsf"
    presets:
      trigger_pause_status: UNPAUSED
```

`repo_path` resolves automatically to the bundle's synced workspace path — leave it at the default unless your dsl_lite files live at a different location (e.g. a separate Repos checkout used by a service account in `stg`/`prd`).

---

## Step 5: Select execution mode

In `databricks.yml`, uncomment the mode you want to deploy:

```yaml
# SDP (recommended, serverless):
include:
  - resources/sdp.yml

# SSS (classic compute):
# include:
#   - resources/sss.yml
```

---

## Step 6: Validate and deploy

```bash
cd bundles/customers/<customer-name>/<source>/<source_type>

# Validate — catches config errors before deploying
databricks bundle validate -t dev

# Deploy
databricks bundle deploy -t dev

# Run the pipeline
databricks bundle run <source>_<source_type>_sdp -t dev
```

---

## Step 7: Tear down (optional)

```bash
databricks bundle destroy -t dev

# For stg/prd — add --auto-approve to skip the confirmation prompt
databricks bundle destroy -t prd --auto-approve
```
