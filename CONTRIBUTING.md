# Contributing to DSL Lite

DSL Lite is a Databricks Forward Deployed Engineering accelerator. The most common contributions are:

- **New pipeline presets** — adding support for a new log source
- **New DAB bundles** — adding deployment config for a new pipeline
- **Bug fixes** — correcting field expressions, regex patterns, or OCSF mappings
- **Documentation** — improving tutorials, docs, or inline comments
- **Augmentation** — improve or extend agent skills

---

## Quick Start

```bash
git clone https://github.com/<org>/dsl_lite
cd dsl_lite
git checkout -b feature/my-source-sourcetype
```

> **Deploying to a customer environment?** See [vault/github_sync_guide.md](vault/github_sync_guide.md) for the repo mirroring workflow.

---

## Adding a New Pipeline

### Step 1 — Build the preset

Throughout these steps, replace `<source>` and `<source_type>` with your actual values (e.g. `source=palo_alto`, `source_type=firewall`).

**Option A — Agent-assisted (recommended for new sources)**

Use the **Preset Agent** notebook (`notebooks/agent/preset_agent.py`) in your Databricks workspace to generate a first-draft `preset.yaml` from a UC table or raw log samples via the Databricks Foundation Model API:

1. Open `notebooks/agent/preset_agent.py` in your workspace.
2. Set `source_name`, `source_type`, and point `source_table` or `raw_sample_path` at your data.
3. Run — the agent produces a complete `preset.yaml` draft with bronze, silver, and gold layers.
4. Copy the output into `pipelines/examples/<source>/<source_type>/preset.yaml` and fill in the `author` placeholder.

**Option B — Manual (copy the template)**

```bash
# Customer preset (most common):
mkdir -p pipelines/customers/<source>/<source_type>
cp pipelines/templates/preset.yaml pipelines/customers/<source>/<source_type>/preset.yaml

# OR public example:
# mkdir -p pipelines/examples/<source>/<source_type>
# cp pipelines/templates/preset.yaml pipelines/examples/<source>/<source_type>/preset.yaml
```

Replace every `<source>`, `<source_type>`, and other placeholder values. The template includes commented alternatives for text/syslog and JSON formats.

> Public contributions go under `pipelines/examples/`. Customer-private work belongs under `pipelines/customers/` and isn't part of the public contribution flow.

**Iterate with the Preset Explorer**

Use the **Preset Explorer** notebook (`notebooks/explorer/preset_explorer.py`) to run bronze, silver, and gold transforms interactively against real sample data before committing.

| Widget | Value |
|--------|-------|
| `preset_file` | `/Workspace/Users/<you>/dsl_lite/pipelines/customers/<source>/<source_type>/preset.yaml` |
| `sample_data_path` | `/Volumes/.../sample.log` (or leave blank to use `autoloader.inputs[0]`) |
| `display_limit` | `50` (increase for edge-case validation) |

Click **Run All** and verify each layer:

- **Bronze** — `time`, `source`, `sourcetype` populated; engine-injected fields (`date`, `_metadata`, `processed_time`, `dsl_id`) present. If `time` is null, fix the timestamp regex/cast in `preTransform`.
- **Silver** — parsed fields extracted with correct types. Empty strings → adjust `REGEXP_EXTRACT` pattern or JSON path. Wrong type → add an explicit `TRY_CAST`.
- **Gold** — OCSF struct populated. Null `metadata` fields → check `source`/`sourcetype` flowed from bronze. Missing nested fields (e.g. `src_endpoint.ip`) → check dot-notation field name in YAML.

**Tips:**
- Start with `silver.utils.unreferencedColumns.preserve: true` — keeps all bronze columns available in gold while building the mapping.
- Use `display_limit: 200+` when validating edge cases (multiline logs, null fields, rare event types).
- Set `metadata.log_version` from the start (e.g. `my_source@my_type:version@1.0`) — incrementing it on breaking mapping changes enables targeted record cleanup.

---

### Step 2 — Validate the preset

```bash
python3 vault/validate_preset.py pipelines/examples/<source>/<source_type>/preset.yaml
```

All checks must pass (no `✗` errors) before opening a PR. Warnings (`⚠`) are advisory.

For migration scenarios (replacing a legacy table), also run the **Pipeline Profiler** (`notebooks/profiler/pipeline_profiler.py`) to compare schemas, null rates, and OCSF coverage against the legacy table before cutover.

---

### Step 3 — Add a bundle

Bundles live under `bundles/customers/<source>/<source_type>/` (customer-private) or `bundles/examples/<source>/<source_type>/` (public reference). Use `customers` for any real customer work.

**Option A — Notebook scaffold (recommended)**

Run **[vault/new_preset_bundle.py](vault/new_preset_bundle.py)** in your workspace. Set `SOURCE`, `SOURCE_TYPE`, `VENDOR`, and `LOG_TYPE` — it creates the full directory structure and fills in all placeholders automatically, then move on to the variables step below.

**Option B — Copy the templates manually:**

```bash
DEST=bundles/customers/<source>/<source_type>
mkdir -p $DEST/resources
cp bundles/templates/databricks.yml $DEST/databricks.yml
cp bundles/templates/sdp.yml        $DEST/resources/sdp.yml
cp bundles/templates/sss.yml        $DEST/resources/sss.yml
```

**Replace placeholders** — each template uses `<source>`, `<source_type>`, `<SOURCE>`, and `<SOURCE_TYPE>`:

| Placeholder | Example |
|---|---|
| `<source>` | `palo_alto` |
| `<source_type>` | `firewall` |
| `<SOURCE>` | `Palo Alto` |
| `<SOURCE_TYPE>` | `Firewall` |

`databricks.yml` fields to update:

| Find | Replace with |
|---|---|
| `dsl_lite_<source>_<source_type>` | `dsl_lite_palo_alto_firewall` |
| `default: "<source>"` (bronze/silver database) | `default: "palo_alto"` |
| `collection` default | already `customers` in template — change to `examples` only for public examples |

`resources/sdp.yml` fields to update:

| Find | Replace with |
|---|---|
| `<source>_<source_type>_sdp` | `palo_alto_firewall_sdp` |
| `<SOURCE> <SOURCE_TYPE> (SDP)` | `Palo Alto Firewall (SDP)` |

`resources/sss.yml` fields to update:

| Find | Replace with |
|---|---|
| `<source>_<source_type>_sss` | `palo_alto_firewall_sss` |
| `<SOURCE> <SOURCE_TYPE> (SSS)` | `Palo Alto Firewall (SSS)` |
| `<source>_<source_type>` (checkpoint subdirectory) | `palo_alto_firewall` |

**Set variables** — fill in the `targets` section of `databricks.yml`:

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
      # bronze/silver/gold_database default to ${workspace.current_user.short_name} in dev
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

**Select execution mode** — in `databricks.yml`, uncomment the mode you want:

```yaml
# SDP (recommended, serverless):
include:
  - resources/sdp.yml

# SSS (classic compute):
# include:
#   - resources/sss.yml
```

**Validate and deploy:**

```bash
cd bundles/customers/<source>/<source_type>
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run <source>_<source_type>_sdp -t dev
```

---

### Step 4 — Update the Available Bundles table

Add a row to the **Available Bundles** table in [bundles/README.md](bundles/README.md):

```markdown
| `<source>/<source_type>` | `<source>_<source_type>_sdp` | `<source>_<source_type>_sss` | <ocsf_tables> |
```

---

### Step 5 — Open a PR

```bash
git add pipelines/examples/<source>/<source_type>/preset.yaml
git add bundles/examples/<source>/<source_type>/
git add bundles/README.md
git commit -m "add <source>/<source_type> pipeline and bundle"
git push origin feature/my-source-sourcetype
```

---

## Validating All Presets

```bash
# Validate all presets under pipelines/
python3 vault/validate_preset.py

# Validate a single preset
python3 vault/validate_preset.py pipelines/examples/<source>/<source_type>/preset.yaml
```

---

## Updating OCSF Templates

If you add or change fields in `notebooks/ddl/create_ocsf_tables.py`, run the vault
utilities to keep `ocsf/` in sync:

```bash
# Check which templates are missing fields
python3 vault/check_template_fields.py

# Automatically add missing fields (review changes before committing)
python3 vault/add_missing_fields.py
```

---

## Conventions

| Area | Convention |
|---|---|
| Pipeline names | `<source>_<source_type>` (snake_case) |
| Bronze table | `<source>_<source_type>_bronze` |
| Silver table | `<source>_<source_type>_silver` |
| Gold tables | OCSF class name, e.g. `network_activity`, `authentication` |
| Bundle name | `dsl_lite_<source>_<source_type>` |
| Resource keys | `<source>_<source_type>_sdp` / `<source>_<source_type>_sss` |
| OCSF version | `1.7.0` (update `metadata.version` if upgrading) |

### Gold field ordering

Follow the ordering in `ocsf/` — category/class/type first, then activity,
then action/status, then time fields, then metadata, then endpoint/object structs,
then `raw_data` and `unmapped` last.

---

## Questions

Open an issue or reach out to **Garrett R Peternel, Databricks Forward Deployed Engineering**.
