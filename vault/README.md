# Vault — Operational Scripts & Guides

Utility scripts for scaffolding, validating, and maintaining Sailfish presets and OCSF templates, plus reference guides and customer materials.

**Before committing**, run the validation suite from the repo root; all must exit 0 (no workspace or Spark needed):

```bash
python3 vault/schema_lib.py check        # DDL column bodies == docs/schemas; class_uid headers agree
python3 vault/check_ocsf_enums.py        # every enum id/name + class identity vs OCSF 1.7.0
python3 vault/validate_preset.py         # preset structure, gold field order, well-formed SQL
python3 vault/check_preset_fields.py     # every preset gold field exists in the DDL
python3 vault/check_template_fields.py   # every DDL column has a template entry
```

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

Checks required keys, non-empty `autoloader.inputs`, `bronze.name`, silver transform structure, gold field/input references, and un-replaced `<placeholder>` values. Also fails a `base_event` gold entry that shares its silver input with another gold entry but has no `filter`/`postFilter` (every row mapped to the specific class would be written twice), a gold field declared twice, a gold field that references another gold field declared below it (gold compiles into one `selectExpr`, so `type_uid` / `type_name` must come after `activity_id` / `activity_name`), a malformed silver `dedup:` block (key and `within` shape, a key that references no column, a key using `dsl_id` without `bronze.eventId`, `dedup` on a quarantine transform), and any malformed SQL expression or filter (unbalanced quotes, backticks or parentheses, unpaired `CASE`/`END` or `WHEN`/`THEN`, an empty branch, a trailing comma) — problems Spark would otherwise report only at pipeline start. Exit code 0 on pass, 1 on errors.

---

### `bronze_flow_names.py`
Shows, pins, and verifies the bronze flow names an SDP preset will deploy (SDP only — SSS silver/gold checkpoints aren't covered). Each `autoloader.inputs` path's flow name **is** its checkpoint, so a changed name re-ingests that source from scratch. Use it before redeploying a pipeline that was deployed before 2026-07-16 (20-char legacy names) — see [Pinning Bronze Flow Names](../docs/sailfish_features/checkpoint-management.md#pinning-bronze-flow-names-legacy-pipelines).

```bash
python3 vault/bronze_flow_names.py <preset.yaml>                  # each input: deployed name, legacy name, CHANGED?
python3 vault/bronze_flow_names.py <preset.yaml> --live flows.csv --pin-legacy > pins.yaml  # pinned inputs: block (YAML to stdout)
python3 vault/bronze_flow_names.py <preset.yaml> --live flows.csv # verify vs the live pipeline's event log; exit 1 if any flow is new
```

`--live` takes the bronze flow names of the pipeline's **latest update** — the query in [step 1 of the procedure](../docs/sailfish_features/checkpoint-management.md#pinning-bronze-flow-names-legacy-pipelines); not all history, which also holds names the pipeline no longer runs — in any format (or `-` for stdin). `--allow-new` permits flows for genuinely new inputs. `validate_preset.py` uses the same input checks (known keys only, well-formed `flow_name`, no two inputs resolving to one flow name).

---

### `check_preset_fields.py`
**Preset → DDL** validator. Checks that every field a preset's gold tables write actually exists in the OCSF DDL (`notebooks/ddl/create_ocsf_tables.py`). Run when adding or modifying a preset to catch invalid field paths before deployment.

```bash
# Check every preset (starters + examples)
python3 vault/check_preset_fields.py

# Check specific presets
python3 vault/check_preset_fields.py pipelines/starters/aws@cloudtrail.yaml pipelines/examples/zeek/conn/preset.yaml
```

---

### `check_ocsf_enums.py`
**Everything → OCSF 1.7.0** validator. Checks every class identity (`class_uid`, `class_name`, `category_uid`, `category_name`) and every enum id/name pair against `docs/ocsf_ddl_fields/ocsf-1.7.0-enums.json`, across: `ocsf-ids.md`, the schema docs / DDL comments, `comment_ocsf_tables.py`, the `ocsf/` templates (values and hint comments), every preset (top-level enums, struct enums such as `connection_info.direction_id`, ids inside `named_struct(...)`, `type_uid` / `type_name`), the skill references, and the SQL queries and dashboards. It also runs every preset through the engine's field generation (`src/dsl.py`). Rules: a name paired with an id must be the exact OCSF caption, case included (only 99 = Other may carry a source-specific value, and never another id's caption); a source value that is itself a caption (`'PATCH'`, `'CAPTCHA'`, `'RemoteInteractive'`) must map to that caption's id; an id that falls back to 0 (Unknown) must not pair with a source-value name; no unreachable CASE branches (a value an earlier `LIKE 'prefix%'` already matches); `type_name` is the `type_uid` caption, derived from `activity_name` / `activity_id` with `'<Class>: Other'` for 99; `(e.g., …)` examples, template hints, skill code examples and by-class lists must use real captions; a name must not be copied from a field with a different enum; no YAML `#` text inside SQL block scalars; SQL must not use range predicates on enums that contain 99, must count failures as `status_id = 2`, must match captions case-sensitively, and enum legends must match OCSF.

```bash
python3 vault/check_ocsf_enums.py   # exit 1 on any error
```

---

### `build_ocsf_enums.py`
Regenerates `docs/ocsf_ddl_fields/ocsf-1.7.0-enums.json` from the official OCSF schema files (class → profile → dictionary precedence for top-level enums; OCSF objects for struct enums). Run only when moving to a new OCSF version (change `OCSF_VERSION`), then run `check_ocsf_enums.py` and fix what it reports. Needs network access to raw.githubusercontent.com.

```bash
python3 vault/build_ocsf_enums.py
```

---

### `schema_lib.py`
Schema governance for the gold tables. `docs/schemas/*.md` are the source of truth; `sync` splices their column bodies into `notebooks/ddl/create_ocsf_tables.py`, and `check` fails on any drift between the two, on a DDL header `Class UID` that disagrees with the `class_uid` column comment, and on a schema doc without a DDL table (or the reverse). `proof` round-trips docs → DDL → docs (it rewrites `docs/schemas/`, so run it after `sync`).

```bash
python3 vault/schema_lib.py sync    # after editing docs/schemas/
python3 vault/schema_lib.py check   # before committing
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
Standardizes the `category_name`, `category_uid`, `class_name`, `class_uid` block across all `ocsf/` YAML templates to match the [OCSF schema](https://schema.ocsf.io/) UIDs and ordering. Also contains the canonical category/class UID reference table — useful when adding a new OCSF event class. Idempotent: templates that are already standard are left untouched, and comments after the block are kept.

```bash
python3 vault/standardize_category_class.py
```

Modifies templates in place — review changes before committing.

---

## Pipeline & Deployment Ops

These are Databricks notebooks for the DDL-maintenance lifecycle (stop pipelines → run DDL → deploy → resume). Run them in the workspace; the CLI/SDK authenticate automatically using the cluster identity.

### `pause_resume_ocsf_pipelines.py`
Identifies every SDP pipeline that has actually written to the OCSF gold tables (by inspecting Delta table history, not `spec.target`), then stops or resumes them as a group. The reliable choice for wrapping a DDL upgrade — matches by `pipelineId`, so it doesn't depend on pipeline names. Run cells individually (stop, poll, DDL work, resume); the `dry_run` switch gates both stop and resume.

### `stop_ocsf_pipelines.py` / `start_ocsf_pipelines.py`
Stop (before) and resume (after) SDP pipelines by **name filter** + catalog/gold database. Simpler than the Delta-history approach but name-based: `pipeline_filter` defaults to `Sailfish`, matching every pipeline deployed from the bundles. Both support a `dry_run` preview — verify the match count before running destructive DDL.

**Schedule jobs (all three notebooks):** stopping also pauses every job that runs one of these pipelines through a `pipeline_task` and has a live schedule (a bundle's `resources/schedule.yml`, or one made with the pipeline's **Schedule** button), so a schedule can't start a new update mid-maintenance. Each paused job gets a `sailfish_maintenance_paused` tag, and resuming unpauses only those jobs, so schedules that were already paused stay paused. The tag lives on the job, so stop and resume can run in different notebooks or sessions. A `bundle deploy` in between (the `bundle_deploy.py` step) resets each bundle job to its target's pause preset and may drop the tag. If the tag survives, resume unpauses the job as usual; if not, resume leaves the job as deployed. SSS schedules aren't covered.

### `bundle_deploy.py`
Discovers and deploys one or more customer bundles (`bundles/customers/<source>/<source_type>/databricks.yml`) from within the workspace, typically between the DDL step and resuming pipelines. `filter` takes a comma-separated list of `<source>/<source_type>` paths, or blank to deploy all.

---

## When to Use

| Situation | Script |
|---|---|
| Adding or modifying a preset | `validate_preset.py` + `check_preset_fields.py` + `check_ocsf_enums.py` |
| Editing a gold table schema | edit `docs/schemas/<table>.md` → `schema_lib.py sync` → `schema_lib.py check` |
| Changing any enum, template, skill text, doc or SQL that mentions OCSF ids | `check_ocsf_enums.py` |
| Adding a new OCSF event class to DDL | `check_template_fields.py` → `add_missing_fields.py`, then `build_ocsf_enums.py` + `check_ocsf_enums.py` |
| Moving to a new OCSF version | `build_ocsf_enums.py` → `check_ocsf_enums.py` |
| Need canonical OCSF category/class UIDs | Reference `standardize_category_class.py` mapping table |
| Starting a new source/source_type from scratch | `new_preset_bundle.py` notebook |
| Running a DDL upgrade against gold tables | `pause_resume_ocsf_pipelines.py` (stop → DDL → `bundle_deploy.py` → resume) |
| Stopping/resuming pipelines by name | `stop_ocsf_pipelines.py` / `start_ocsf_pipelines.py` |

---

## lookups/

Reference data for stream-static lookup joins in Sailfish presets.

| File | Purpose |
|---|---|
| `data_policy_lookup.sql` | DDL + INSERT example for the data policy lookup table (`feed_id STRING, data_policy VARIANT`) |
| `data_policy_lookup_example.yaml` | Full preset example showing the data policy lookup join and gold OCSF mapping |

See `.agents/skills/sailfish/references/9-data-policy.md` (Pattern B) for the full join configuration and gold mapping.

---

## Reference Materials

| File | Purpose |
|---|---|
| `github_sync_guide.md` | Repo mirroring workflow for customer environments without GitHub access |
| `vscode_databricks_setup.md` | Local-laptop VS Code + Databricks CLI setup (macOS & Windows) |
| `databrickscfg.template` | `~/.databrickscfg` template — per-workspace service-principal (M2M) profiles for dev/stg/prd, with DEFAULT pinned to dev |
| `run_sdp_from_cli.md` | Operating an SDP pipeline from the CLI — start/stop/monitor/refresh a run, `bundle run` vs `pipelines start-update`, SP ownership |
| `perf_cost_analysis.md` | Proving value with SQL — liquid-clustering data-skipping benchmarks (`system.query.history`: `pruned_files`/`read_bytes`) and serverless-vs-classic cost analysis (`system.billing.*`; why EC2-vs-DBU is the wrong comparison) |
| `Sailfish_Primer.html` | Customer-facing primer (HTML) |
| `Sailfish · DSL Lite — Cybersecurity Data Engineering & Agentic AI Accelerator.pdf` | Customer-facing deck (PDF) |
