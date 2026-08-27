# Vault — Operational Scripts & Guides

Utility scripts for scaffolding, validating, and maintaining Sailfish presets and OCSF templates, plus reference guides and customer materials.

---

## Scripts

### `new_preset_bundle.py`
Databricks notebook that scaffolds a new preset directory and bundle in one step. Run in the workspace — set `SOURCE`, `SOURCE_TYPE`, `VENDOR`, and `LOG_TYPE` and it creates the full directory structure with all placeholders filled in.

---

### `validate_preset.py`
Validates preset YAML files for structural correctness. Run before deploying a new or modified preset.

```bash
# Validate all presets under pipelines/
python3 vault/validate_preset.py

# Validate a single preset
python3 vault/validate_preset.py pipelines/starters/aws@cloudtrail.yaml
```

Checks required keys, non-empty `autoloader.inputs`, `bronze.name`, silver transform structure, gold field/input references, and un-replaced `<placeholder>` values. Exit code 0 on pass, 1 on errors.

---

### `check_preset_fields.py`
**Preset → DDL** validator. Checks that every field a preset's gold tables write actually exists in the OCSF DDL (`notebooks/ddl/create_ocsf_tables.py`). Run when adding or modifying a preset to catch invalid field paths before deployment.

```bash
# Check all starters
python3 vault/check_preset_fields.py

# Check a single preset
python3 vault/check_preset_fields.py pipelines/starters/aws@cloudtrail.yaml
```

---

### `check_template_fields.py`
**DDL → OCSF templates** validator. Checks that every column in `create_ocsf_tables.py` has a corresponding entry in the `ocsf/` YAML templates. Run after updating the DDL to see if templates need updating.

```bash
python3 vault/check_template_fields.py
```

---

### `add_missing_fields.py`
Automatically adds missing fields from `create_ocsf_tables.py` to the `ocsf/` YAML templates. Run after `check_template_fields.py` identifies gaps. Modifies templates in place — review changes before committing.

```bash
python3 vault/add_missing_fields.py
```

---

### `standardize_category_class.py`
Standardizes the `category_name`, `category_uid`, `class_name`, `class_uid` block across all `ocsf/` YAML templates to match the [OCSF schema](https://schema.ocsf.io/) UIDs and ordering. Also contains the canonical category/class UID reference table — useful when adding a new OCSF event class.

```bash
python3 vault/standardize_category_class.py
```

Modifies templates in place — review changes before committing.

---

## When to Use

| Situation | Script |
|---|---|
| Adding or modifying a preset | `validate_preset.py` + `check_preset_fields.py` |
| Adding a new OCSF event class to DDL | `check_template_fields.py` → `add_missing_fields.py` |
| Need canonical OCSF category/class UIDs | Reference `standardize_category_class.py` mapping table |
| Starting a new source/source_type from scratch | `new_preset_bundle.py` notebook |

---

## lookups/

Reference data for stream-static lookup joins in Sailfish presets.

| File | Purpose |
|---|---|
| `data_policy_lookup.sql` | DDL + INSERT example for the data policy lookup table (`feed_id STRING, data_policy VARIANT`) |
| `data_policy_lookup_example.yaml` | Full preset example showing the data policy lookup join and gold OCSF mapping |

See `.agents/skills/dsl-lite/references/9-data-policy.md` (Pattern B) for the full join configuration and gold mapping.

---

## Reference Materials

| File | Purpose |
|---|---|
| `github_sync_guide.md` | Repo mirroring workflow for customer environments without GitHub access |
| `vscode_databricks_setup.md` | Local-laptop VS Code + Databricks CLI setup (macOS & Windows) |
| `Sailfish_Primer.html` | Customer-facing primer (HTML) |
| `Sailfish · DSL Lite — Cybersecurity Data Engineering & Agentic AI Accelerator.pdf` | Customer-facing deck (PDF) |
