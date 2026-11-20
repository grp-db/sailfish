# Contributing to Sailfish · DSL Lite

**Sailfish** (a.k.a. **DSL Lite**) is a Databricks Forward Deployed Engineering accelerator for Databricks employees, team members, and customers building cybersecurity data pipelines. This guide covers adding new pipeline presets, bundles, and maintaining the framework.

---

## Adding a New Pipeline

Replace `<source>` and `<source_type>` with your actual values throughout (e.g. `source=palo_alto`, `source_type=firewall`).

### Step 1 — Scaffold

Optionally, run `vault/new_preset_bundle.py` in your Databricks workspace with `SOURCE`, `SOURCE_TYPE`, `VENDOR`, and `LOG_TYPE` set — it creates the preset directory and bundle scaffold in one step. If you prefer, you can skip this and manually create the directory structure by copying from `pipelines/starters/` and `bundles/templates/`.

### Step 2 — Build the preset

Copy a starter preset from `pipelines/starters/` as your base and edit it for your log source. Use `notebooks/explorer/preset_explorer.py` to run bronze, silver, and gold transforms interactively against real sample data.

Verify each layer:
- **Bronze** — `time`, `source`, `sourcetype` populated; `date`, `_metadata`, `processed_time`, `dsl_id` present
- **Silver** — parsed fields extracted with correct types
- **Gold** — OCSF structs populated; nested fields (e.g. `src_endpoint.ip`) resolve correctly

### Step 3 — Validate

```bash
# Check YAML structure
python3 vault/validate_preset.py pipelines/customers/<source>/<source_type>/preset.yaml

# Check all gold fields exist in the OCSF DDL
python3 vault/check_preset_fields.py pipelines/customers/<source>/<source_type>/preset.yaml

# Check every enum id/name and class identity against OCSF 1.7.0
python3 vault/check_ocsf_enums.py
```

All errors (`✗`) must be resolved before deploying.

### Step 4 — Deploy

```bash
cd bundles/customers/<source>/<source_type>
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run <source>_<source_type>_sdp -t dev
```

See [bundles/README.md](bundles/README.md) for the full variable and target reference.

### Step 5 — Open a PR

```bash
git checkout -b feature/<source>-<source_type>
git add pipelines/customers/<source>/<source_type>/
git add bundles/customers/<source>/<source_type>/
git commit -m "add <source>/<source_type> pipeline and bundle"
git push origin feature/<source>-<source_type>
```

PRs require approval from a maintainer (`@grp-db`) before merging to `main`.

---

## Validating Everything

Run the full suite before every commit; all must exit 0:

```bash
python3 vault/schema_lib.py check        # DDL column bodies == docs/schemas; class_uid headers agree
python3 vault/check_ocsf_enums.py        # every enum id/name + class identity vs OCSF 1.7.0 (docs, skills, templates, presets, SQL)
python3 vault/validate_preset.py         # preset structure, gold field order, well-formed SQL, base_event filter rule
python3 vault/check_preset_fields.py     # every preset gold field exists in the DDL
python3 vault/check_template_fields.py   # every DDL column has a template entry
```

---

## Updating OCSF Templates

Schema changes go in `docs/schemas/<table>.md` (the source of truth), then `python3 vault/schema_lib.py sync` splices them into `notebooks/ddl/create_ocsf_tables.py`. After adding or changing fields, run the vault utilities to keep `ocsf/` in sync:

```bash
python3 vault/check_template_fields.py   # check which templates are missing fields
python3 vault/add_missing_fields.py      # add missing fields (review before committing)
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

Gold field ordering: category/class/type → activity → action/status → time → metadata → endpoint/object structs → `raw_data` → `unmapped`.

---

## Questions

Reach out to **Garrett R Peternel, Databricks Forward Deployed Engineering**.
