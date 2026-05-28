# Contributing to DSL Lite

DSL Lite is a Databricks Forward Deployed Engineering accelerator. This guide is for FDE team members adding new pipeline presets, bundles, or maintaining the framework.

---

## Adding a New Pipeline

Replace `<source>` and `<source_type>` with your actual values throughout (e.g. `source=palo_alto`, `source_type=firewall`).

### Step 1 — Build the preset

**Option A — Agent-assisted (recommended)**

Use the **Preset Agent** notebook (`notebooks/agent/preset_agent.py`) in your Databricks workspace to generate a first-draft `preset.yaml` from a UC table or raw log samples via the Databricks Foundation Model API. Useful when raw data cannot leave the customer environment.

**Option B — Manual**

```bash
mkdir -p pipelines/customers/<source>/<source_type>
cp pipelines/templates/preset.yaml pipelines/customers/<source>/<source_type>/preset.yaml
```

Replace all placeholder values. The template includes commented alternatives for text/syslog and JSON formats.

**Iterate with the Preset Explorer**

Use `notebooks/explorer/preset_explorer.py` to run bronze, silver, and gold transforms interactively against real sample data before committing.

| Widget | Value |
|--------|-------|
| `preset_file` | `/Workspace/Users/<you>/dsl_lite/pipelines/customers/<source>/<source_type>/preset.yaml` |
| `sample_data_path` | `/Volumes/.../sample.log` |
| `display_limit` | `50` |

Verify each layer:
- **Bronze** — `time`, `source`, `sourcetype` populated; `date`, `_metadata`, `processed_time`, `dsl_id` present
- **Silver** — parsed fields extracted with correct types
- **Gold** — OCSF structs populated; nested fields (e.g. `src_endpoint.ip`) resolve correctly

---

### Step 2 — Validate the preset

```bash
# Check YAML structure
python3 vault/validate_preset.py pipelines/customers/<source>/<source_type>/preset.yaml

# Check all gold fields exist in the OCSF DDL
python3 vault/check_preset_fields.py pipelines/customers/<source>/<source_type>/preset.yaml
```

All errors (`✗`) must be resolved before deploying. Warnings (`⚠`) are advisory.

---

### Step 3 — Add a bundle

**Option A — Notebook scaffold (recommended)**

Run `vault/new_preset_bundle.py` in your workspace with `SOURCE`, `SOURCE_TYPE`, `VENDOR`, and `LOG_TYPE` set — it creates the full directory structure and fills in all placeholders automatically.

**Option B — Manual**

```bash
DEST=bundles/customers/<source>/<source_type>
mkdir -p $DEST/resources
cp bundles/templates/databricks.yml $DEST/databricks.yml
cp bundles/templates/sdp.yml        $DEST/resources/sdp.yml
cp bundles/templates/sss.yml        $DEST/resources/sss.yml
```

Fill in placeholders (`<source>`, `<source_type>`, `<SOURCE>`, `<SOURCE_TYPE>`) and set target variables in `databricks.yml`. See [bundles/README.md](bundles/README.md) for the full variable reference.

**Validate and deploy:**

```bash
cd bundles/customers/<source>/<source_type>
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run <source>_<source_type>_sdp -t dev
```

---

### Step 4 — Open a PR

```bash
git checkout -b feature/<source>-<source_type>
git add pipelines/customers/<source>/<source_type>/
git add bundles/customers/<source>/<source_type>/
git commit -m "add <source>/<source_type> pipeline and bundle"
git push origin feature/<source>-<source_type>
```

PRs require approval from a maintainer (`@grp-db`) before merging to `main`.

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

If you add or change fields in `notebooks/ddl/create_ocsf_tables.py`, run the vault utilities to keep `ocsf/` in sync:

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
| Gold tables | OCSF class name — e.g. `network_activity`, `authentication` |
| Bundle name | `dsl_lite_<source>_<source_type>` |
| Resource keys | `<source>_<source_type>_sdp` / `<source>_<source_type>_sss` |
| OCSF version | `1.7.0` (update `metadata.version` if upgrading) |

### Gold field ordering

Follow the ordering in `ocsf/` — category/class/type first, then activity, then action/status, then time fields, then metadata, then endpoint/object structs, then `raw_data` and `unmapped` last.

---

## Questions

Reach out to **Garrett R Peternel, Databricks Forward Deployed Engineering**.
