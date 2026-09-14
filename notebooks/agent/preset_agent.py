# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish — Preset Author Agent
# MAGIC
# MAGIC Generate a `preset.yaml` from either a Unity Catalog table or raw log files on a
# MAGIC volume, using the **Databricks Foundation Model API**. Runs entirely inside your
# MAGIC workspace — schema and samples never leave your environment.
# MAGIC
# MAGIC **How it works**
# MAGIC 1. Load the preset-authoring skill (`SKILL.md` + `references/`) from a workspace path or
# MAGIC    Unity Catalog volume — and, if `ocsf_docs_path` is set, the OCSF field/enum reference
# MAGIC    docs (`docs/ocsf_ddl_fields/`) that live outside the skill bundle.
# MAGIC 2. Introspect the input — a UC table (`DESCRIBE` + sample rows) or a volume path of
# MAGIC    raw log files (read file contents directly).
# MAGIC 3. If the input is an already-built silver table and you point at an existing
# MAGIC    `preset.yaml`, load its `bronze:` + `silver:` sections as read-only context.
# MAGIC 4. Build a single system + user prompt. In `silver` mode, ask the model for ONLY the
# MAGIC    `gold:` section. In `raw` mode, ask for a full bronze/silver/gold preset.
# MAGIC 5. Call a Databricks-hosted foundation model via the serving endpoint.
# MAGIC 6. In silver mode, splice the generated `gold:` into the existing preset via a
# MAGIC    text-level concat — your bronze/silver bytes, key order, and comments stay intact.
# MAGIC 7. Review the final `preset.yaml` and (optionally) save it into the repo tree.
# MAGIC
# MAGIC **When to use**
# MAGIC - The customer cannot share sample data externally, and no local IDE-based agent is
# MAGIC   available in their environment.
# MAGIC - You want a first-draft preset grounded in the real schema of a live UC table, which
# MAGIC   you then refine in `notebooks/explorer/preset_explorer.py`.
# MAGIC
# MAGIC **Prerequisites**
# MAGIC - Foundation Model API access enabled on the workspace (a pay-per-token serving
# MAGIC   endpoint such as `databricks-meta-llama-3-3-70b-instruct`).
# MAGIC - The skill bundle uploaded to a workspace folder or UC volume — typically a copy of
# MAGIC   `.agents/skills/sailfish/` from this repo.
# MAGIC - One of: `SELECT` on the source UC table, or `READ VOLUME` on the raw-sample volume.
# MAGIC
# MAGIC > **⚠️ Serverless environment version**
# MAGIC > This notebook imports `pyyaml`, which is bundled in serverless environment **v2+**.
# MAGIC > If you see `ModuleNotFoundError: No module named 'yaml'`, open the **Environment**
# MAGIC > side panel on the right and switch to the latest environment version.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widget reference
# MAGIC
# MAGIC ### Source identity (required)
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `source_name` | _(empty)_ | Preset source slug (e.g. `cisco`, `zeek`, `cloudflare`). Required. |
# MAGIC | `source_type` | _(empty)_ | Preset source_type slug (e.g. `ios`, `conn`, `gateway_dns`). Required. |
# MAGIC
# MAGIC ### Repo location (usually leave as-is)
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `repo_root` | `/Workspace/Users/<you>/sailfish` | Auto-detected from `current_user()`. Every sailfish-repo path (`skill_path`, `schema_docs_path`, `ocsf_docs_path`, `ddl_path`, `output_path`) derives from this when left blank. Edit only if your checkout lives elsewhere. |
# MAGIC | `preset_collection` | `examples` | `pipelines/<collection>/` subfolder the generated preset is written to — `examples` (public), `customers` (private), or `starters`. |
# MAGIC
# MAGIC ### Input — one of these must be set
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `source_table` | _(empty)_ | UC table `catalog.schema.table`. Use for an already-parsed silver table or a variant-style raw landing table. |
# MAGIC | `raw_sample_path` | _(empty)_ | Volume path to a file **or folder** of raw log samples. Use when no UC table exists yet. |
# MAGIC | `input_layer` | `raw` | What you already have: `raw` = log files; `bronze` = landing table (unparsed payload in `data`/`value`); `silver` = parsed UC table. |
# MAGIC
# MAGIC ### Output control
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `target_layers` | `auto` | Highest layer to build, inclusive (`auto` = `gold`). Layer names `bronze`/`silver`/`gold`; must be **downstream** of `input_layer` (order: raw → bronze → silver → gold). E.g. `raw`+`silver` = bronze+silver; `bronze`+`gold` = silver+gold; `silver`+`gold` = gold only. |
# MAGIC | `ocsf_classes` | _(empty)_ | Comma-separated OCSF class(es) to map to. Leave blank to let the model infer 1–3. |
# MAGIC | `existing_preset_path` | _(empty)_ | For the splice modes (`bronze`/`silver` input → `silver`/`gold`): path to an existing `preset.yaml`. The newly generated block(s) are merged in, preserving the earlier layers verbatim. |
# MAGIC
# MAGIC ### Additional context (optional)
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `source_docs` | _(empty)_ | Vendor field documentation injected after sample data. Accepts a **URL** (fetched at runtime, best-effort) or **pasted text** (schema tables, field descriptions, enum values). Fall back to pasted text if the URL fetch fails (e.g. outbound access blocked). |
# MAGIC | `schema_docs_path` | _(auto: `repo_root/docs/schemas`)_ | **Preferred.** The OCSF gold schema source of truth. When set, the agent is constrained to only generate gold fields defined there, preventing invented OCSF fields that fail on pipeline deployment. Blank derives from `repo_root`. |
# MAGIC | `ddl_path` | _(auto: `repo_root/notebooks/ddl/create_ocsf_tables.py`)_ | Fallback for `schema_docs_path` — same constraint effect, sourced from the DDL notebook. Blank derives from `repo_root`. |
# MAGIC
# MAGIC ### Sampling (raw mode especially)
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `sample_rows` | `auto` | Rows / files to sample. Integer, `auto` (pack to prompt budget, capped at 200), or `all` (no count cap). |
# MAGIC | `sample_filter` | _(empty)_ | UC-table mode only. Optional SQL `WHERE` clause body (no leading `WHERE`) to filter sample rows before sampling. Use to skip rows where key columns are NULL so the model sees meaningful data — e.g. `dns_record IS NOT NULL`. |
# MAGIC | `max_file_bytes` | `65536` | Raw mode only. Max bytes read per file (default 64KB). `0` = full opt-out of per-file and cumulative caps. |
# MAGIC
# MAGIC ### Environment
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `skill_path` | _(auto: `repo_root/.agents/skills/sailfish`)_ | Folder containing `SKILL.md` + `references/*.md`. Blank derives from `repo_root`. |
# MAGIC | `ocsf_docs_path` | _(auto: `repo_root/docs/ocsf_ddl_fields`)_ | Authoritative `activity_id`/enum values + struct shapes that live outside the skill bundle. Blank derives from `repo_root`. Most useful when emitting a `gold:` section. |
# MAGIC | `model_endpoint` | `databricks-claude-opus-4-7` | Serving endpoint name. Opus 4.7 is the most reliable for complex OCSF mappings; Sonnet 4.7 works and is cheaper; Llama 3.3 frequently fails YAML parse. |
# MAGIC
# MAGIC ### Save
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `output_path` | _(auto: `repo_root/pipelines/<collection>/<source>/<source_type>/preset.yaml`)_ | Where to write the final YAML. Blank derives from `repo_root` + `preset_collection` + source/source_type. Override to write elsewhere. |
# MAGIC | `save_output` | `false` | Preview only by default (review the YAML before writing). Set `true` to write the preset to `output_path`. |
# MAGIC | `overwrite` | `false` | Allow overwriting an existing file at `output_path`. |
# MAGIC | `data_policy` | `false` | When `true`, instructs the model to add a `data_policy` bronze `postTransform` block and gold OCSF mapping fields (`metadata.reporter`, `metadata.data_classifications`) per `references/9-data-policy.md`. For enterprise deployments requiring org context and data classification. |

# COMMAND ----------

# Auto-detect the current user so every sailfish-repo path defaults correctly.
# Edit `repo_root` only if your checkout lives somewhere other than
# /Workspace/Users/<you>/sailfish; the individual path widgets below stay blank
# and derive from it (fill one in only to override that single path).
try:
    _current_user = spark.sql("SELECT current_user()").first()[0]
except Exception as _e:
    _current_user = "first.last@email.com"
    print(f"⚠ Could not auto-detect current user ({_e}). Edit the repo_root widget — the "
          f"placeholder '{_current_user}' will not resolve to a real path.")
dbutils.widgets.text(    "repo_root",             f"/Workspace/Users/{_current_user}/sailfish", "Sailfish repo root on this workspace — all repo paths derive from this")
dbutils.widgets.dropdown("preset_collection",     "examples", ["examples", "customers", "starters"], "pipelines/<collection>/ subfolder the generated preset is written to")

dbutils.widgets.text(    "source_table",          "",                                    "(Optional if raw_sample_path set) Source UC Table (catalog.schema.table) — used for silver input or raw landing table")
dbutils.widgets.text(    "raw_sample_path",       "",                                    "(Raw mode, no table yet) volume path to a file or folder of raw log samples")
dbutils.widgets.text(    "source_name",           "",                                    "Preset source (e.g. cisco)")
dbutils.widgets.text(    "source_type",           "",                                    "Preset source_type (e.g. ios)")
dbutils.widgets.text(    "ocsf_classes",          "",                                    "(Optional) target OCSF class(es), comma-separated — leave blank to let the model infer")
dbutils.widgets.dropdown("input_layer",           "raw",    ["raw", "bronze", "silver"], "What you already have: raw = files; bronze = landing table (unparsed payload); silver = parsed table")
dbutils.widgets.dropdown("target_layers",         "auto",   ["auto", "bronze", "silver", "gold"], "Highest layer to build, inclusive (auto = gold). Must be downstream of input_layer")
dbutils.widgets.text(    "existing_preset_path",  "",                                    "(Optional, gold target) existing preset.yaml — splices the new gold: block in")
dbutils.widgets.text(    "skill_path",            "",                                    "(blank = auto: repo_root/.agents/skills/sailfish) Skill folder with SKILL.md + references/")
dbutils.widgets.text(    "ocsf_docs_path",        "",                                    "(blank = auto: repo_root/docs/ocsf_ddl_fields) OCSF enum values (activity_id, …) + struct shapes the refs cite")
dbutils.widgets.text(    "model_endpoint",        "databricks-claude-opus-4-7",          "Serving endpoint name")
dbutils.widgets.text(    "sample_rows",           "auto",                                "Rows / files to sample — integer, 'auto' (pack to prompt budget), or 'all' (no cap)")
dbutils.widgets.text(    "sample_filter",         "",                                    "(UC-table mode) optional SQL WHERE clause body to filter sample rows, e.g. `dns_record IS NOT NULL`")
dbutils.widgets.text(    "max_file_bytes",        "65536",                               "(Raw mode) max bytes per file; 0 disables both per-file and cumulative caps — full opt-out")
dbutils.widgets.text(    "source_docs",           "",                                    "(Optional) vendor docs URL (fetched at runtime) or pasted text — schema tables, field descriptions, enum values")
dbutils.widgets.text(    "schema_docs_path",      "",                                    "(blank = auto: repo_root/docs/schemas) OCSF gold schema SSOT; constrains gold fields to defined columns")
dbutils.widgets.text(    "ddl_path",              "",                                    "(blank = auto: repo_root/notebooks/ddl/create_ocsf_tables.py) fallback for schema_docs_path")
dbutils.widgets.text(    "output_path",           "",                                    "(blank = auto: repo_root/pipelines/<collection>/<source>/<source_type>/preset.yaml) full path to write preset.yaml")
dbutils.widgets.dropdown("save_output",           "false", ["false", "true"],           "Preview only by default; set true to write the preset to output_path")
dbutils.widgets.dropdown("overwrite",             "false", ["false", "true"],           "Allow overwrite if output_path already exists")
dbutils.widgets.dropdown("data_policy",          "false", ["false", "true"],           "(Optional) Add data_policy block — org context and data classification for enterprise deployments")

# COMMAND ----------

# MAGIC %run ./agent_helpers

# COMMAND ----------

# Read widgets once, up front.
source_table         = dbutils.widgets.get("source_table").strip()
raw_sample_path      = dbutils.widgets.get("raw_sample_path").strip()
source_name          = dbutils.widgets.get("source_name").strip()
source_type          = dbutils.widgets.get("source_type").strip()
ocsf_classes         = [c.strip() for c in dbutils.widgets.get("ocsf_classes").split(",") if c.strip()]
input_layer          = dbutils.widgets.get("input_layer").strip()
target_layers_raw    = dbutils.widgets.get("target_layers").strip()
existing_preset_path = dbutils.widgets.get("existing_preset_path").strip()
skill_path           = dbutils.widgets.get("skill_path").strip().rstrip("/")
ocsf_docs_path       = dbutils.widgets.get("ocsf_docs_path").strip().rstrip("/")
model_endpoint       = dbutils.widgets.get("model_endpoint").strip()
sample_rows_raw      = dbutils.widgets.get("sample_rows")
sample_filter        = dbutils.widgets.get("sample_filter").strip()
max_file_bytes       = int(dbutils.widgets.get("max_file_bytes").strip() or "65536")
source_docs          = dbutils.widgets.get("source_docs").strip()
ddl_path             = dbutils.widgets.get("ddl_path").strip()
schema_docs_path     = dbutils.widgets.get("schema_docs_path").strip().rstrip("/")
output_path          = dbutils.widgets.get("output_path").strip()
data_policy          = dbutils.widgets.get("data_policy").strip().lower() == "true"
repo_root            = dbutils.widgets.get("repo_root").strip().rstrip("/")
preset_collection    = dbutils.widgets.get("preset_collection").strip()
save_output          = dbutils.widgets.get("save_output").strip().lower() == "true"

_SOURCE_DOCS_CHAR_CAP = 20_000  # ~5K tokens — enough for a field reference table

if source_docs.startswith("http"):
    try:
        import urllib.request, re as _re
        _req = urllib.request.Request(
            source_docs,
            headers={"User-Agent": "Mozilla/5.0 (compatible; DSLLiteAgent/1.0)"},
        )
        with urllib.request.urlopen(_req, timeout=10) as _r:
            _raw = _re.sub(r"<[^>]+>", " ", _r.read().decode("utf-8", errors="replace"))
            source_docs = _re.sub(r"[ \t]{2,}", " ", _re.sub(r"\n{3,}", "\n\n", _raw)).strip()
        if len(source_docs) > _SOURCE_DOCS_CHAR_CAP:
            source_docs = source_docs[:_SOURCE_DOCS_CHAR_CAP]
            print(f"  source_docs: truncated to {_SOURCE_DOCS_CHAR_CAP:,} chars (full page was larger)")
        else:
            print(f"  source_docs: fetched {len(source_docs):,} chars")
    except Exception as _e:
        print(f"  ⚠ source_docs URL fetch failed ({_e}) — paste text directly into the widget instead")
        source_docs = ""
elif len(source_docs) > _SOURCE_DOCS_CHAR_CAP:
    source_docs = source_docs[:_SOURCE_DOCS_CHAR_CAP]
    print(f"  source_docs: truncated pasted text to {_SOURCE_DOCS_CHAR_CAP:,} chars")

source_docs_block = (
    f"\n## Source Field Reference\n\n{source_docs}\n"
    if source_docs else ""
)
data_policy_block = (
    "\ndata_policy requirement: REQUIRED — include the bronze `postTransform` block and/or "
    "gold OCSF mapping fields (`metadata.reporter`, `metadata.data_classifications`) per "
    "`references/9-data-policy.md`. Only include sections applicable to the layers being "
    "generated. Fill all `<placeholders>` with realistic values.\n"
) if data_policy else ""
overwrite            = dbutils.widgets.get("overwrite").strip().lower() == "true"

assert source_name and source_type, "source_name and source_type widgets are required"

# Derive every sailfish-repo path from repo_root when its widget is left blank.
# Fill an individual widget only to override that one path.
skill_path       = skill_path       or f"{repo_root}/.agents/skills/sailfish"
schema_docs_path = schema_docs_path or f"{repo_root}/docs/schemas"
ocsf_docs_path   = ocsf_docs_path   or f"{repo_root}/docs/ocsf_ddl_fields"
ddl_path         = ddl_path         or f"{repo_root}/notebooks/ddl/create_ocsf_tables.py"
output_path      = output_path      or f"{repo_root}/pipelines/{preset_collection}/{source_name}/{source_type}/preset.yaml"
print(f"repo_root        = {repo_root}")
print(f"  skill_path       = {skill_path}")
print(f"  schema_docs_path = {schema_docs_path}")
print(f"  ocsf_docs_path   = {ocsf_docs_path}")
print(f"  ddl_path         = {ddl_path}")
print(f"  output_path      = {output_path}")

# Resolve (input_layer, target_layers) → emit-mode {bronze | bronze_silver | full |
# silver | silver_gold | gold} and validate ordering. Use this value everywhere downstream.
target_layers = resolve_target_layers(input_layer, target_layers_raw)
print(f"input_layer={input_layer}  →  target_layers={target_layers}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Load the preset-authoring skill

# COMMAND ----------

skill_context = load_skill(skill_path)

# OCSF field/enum reference docs live under docs/ (outside the skill bundle), so load_skill
# can't see them and the notebook agent otherwise can't resolve the `docs/ocsf_ddl_fields/...`
# pointers the refs cite. If a copy is provided, fold it into skill_context — it then flows
# into the system prompt AND compute_sample_budget with no other wiring.
if ocsf_docs_path:
    ocsf_docs = load_ocsf_docs(ocsf_docs_path)
    if ocsf_docs:
        skill_context += ("\n\n---\n\n# OCSF FIELD & ENUM REFERENCE "
                          "(docs/ocsf_ddl_fields — authoritative activity_id/enum values + struct shapes)\n\n"
                          + ocsf_docs)

# COMMAND ----------

# Gold schema source of truth = docs/schemas/ (preferred). ddl_path is a fallback
# for older deployments that only have the DDL notebook on the workspace.
if schema_docs_path:
    ocsf_schemas = load_ocsf_schemas_from_docs(schema_docs_path)
elif ddl_path:
    ocsf_schemas = load_ocsf_ddl_schemas(ddl_path)
else:
    ocsf_schemas = {}
schema_constraints_block = build_ocsf_schema_constraints(ocsf_classes, ocsf_schemas) if ocsf_schemas else ""
if schema_constraints_block:
    print(f"  OCSF schema constraints: {len(schema_constraints_block):,} chars "
          f"({len(ocsf_classes) if ocsf_classes else len(ocsf_schemas)} table(s) constrained)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Introspect the input
# MAGIC
# MAGIC Two supported inputs:
# MAGIC - **`source_table`** (UC table) — we pull schema + JSON-encoded sample rows. For any
# MAGIC   VARIANT column we also derive the **exhaustive** merged schema via
# MAGIC   `schema_of_variant_agg` (every key across all rows, not just the sampled ones) so
# MAGIC   rarely-populated keys still reach the model and get plucked into silver.
# MAGIC - **`raw_sample_path`** (volume path) — raw file contents, for `input_layer=raw`.
# MAGIC
# MAGIC Data stays in the workspace — only schema/samples reach the serving endpoint.

# COMMAND ----------

n_sample, auto_sample = resolve_sample_rows(sample_rows_raw)
intro = introspect_input(source_table, raw_sample_path, n_sample, max_file_bytes, sample_filter)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Load existing preset (optional, gold-target only)
# MAGIC
# MAGIC When `target_layers=gold` and `existing_preset_path` is set, we keep the existing
# MAGIC `bronze:` + `silver:` sections verbatim and only ask the model to (re)generate the
# MAGIC `gold:` section. Useful for the two-pass workflow: deploy `bronze_silver` first,
# MAGIC then come back and add `gold` against the now-populated silver table.

# COMMAND ----------

existing_preset_text, existing_bronze_silver = load_existing_preset(existing_preset_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Pack sample rows against the prompt budget

# COMMAND ----------

budget = compute_sample_budget(skill_context, intro["schema_text"], existing_bronze_silver, source_docs, schema_constraints_block)
sample = pack_samples(intro["sample_items"], intro["sample_kind"], budget)

print_input_summary(intro, sample["packed_count"], sample["total_count"], auto_sample)
print(f"\npacked {sample['packed_count']}/{sample['total_count']} sample item(s) → "
      f"{len(sample['block']):,} chars (budget {budget:,} chars)")
print(f"\n── {sample['label'].upper()} (preview) ────────────────────")
print(sample["block"][:2000] + ("..." if len(sample["block"]) > 2000 else ""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Build the prompts — **edit this cell to tune the agent**
# MAGIC
# MAGIC The system prompt holds the skill bundle; the user prompt varies by the resolved
# MAGIC emit-mode (`input_layer` → highest `target_layers`):
# MAGIC
# MAGIC | input → target | emit-mode | Produces | Notes |
# MAGIC |----------------|-----------|----------|-------|
# MAGIC | raw → bronze    | `bronze`        | `bronze:` only                  | Just the ingestion recipe. |
# MAGIC | raw → silver    | `bronze_silver` | `bronze:` + `silver:`           | Deploy/iterate B+S first; revisit gold later. |
# MAGIC | raw → gold      | `full`          | `bronze:` + `silver:` + `gold:` | Complete preset from raw files. |
# MAGIC | bronze → silver | `silver`        | `silver:`                       | Splices onto existing bronze via `existing_preset_path`. |
# MAGIC | bronze → gold   | `silver_gold`   | `silver:` + `gold:`             | Splices onto existing bronze. |
# MAGIC | silver → gold   | `gold`          | `gold:` only                    | Splices onto existing bronze/silver. |
# MAGIC
# MAGIC Tweak the wording, bullets, or scope below — re-run this cell and the model call
# MAGIC cell without re-introspecting the source.

# COMMAND ----------

# bronze/silver input require a UC table — raw files alone have no table to read from.
if input_layer in ("bronze", "silver") and intro["sample_kind"] == "raw_files":
    raise ValueError(
        f"input_layer={input_layer} requires a UC source_table. For raw files, use input_layer=raw."
    )

# OCSF directive — inferred by the model if `ocsf_classes` is empty.
if ocsf_classes:
    ocsf_line = ", ".join(ocsf_classes)
    ocsf_note = "Map fields to the listed OCSF classes using the skill's gold-table rules."
else:
    ocsf_line = "(not specified — infer 1–3 appropriate classes from the schema + sample)"
    ocsf_note = (
        "No OCSF classes were specified. Pick 1–3 appropriate OCSF gold classes from the "
        "skill's class catalog based on the schema and sample rows, emit a gold section for "
        "each, and include a top-of-file YAML comment listing the classes you selected and why."
    )

# Only include OCSF-specific requirements when we're actually emitting a gold section.
emits_gold   = target_layers in ("full", "gold", "silver_gold")
reqs         = OUTPUT_FORMAT_REQUIREMENTS + (GOLD_REQUIREMENTS if emits_gold else [])
reqs_bullets = "\n".join(f"- {r}" for r in reqs)
reqs_header  = ("Universal preset requirements (apply to every gold class):"
                if emits_gold else "Universal preset requirements:")

sample_fenced = (f"```{sample['fence']}\n{sample['block']}\n```"
                 if sample["fence"] else sample["block"])

# --- Generalized prompt builder (covers all six emit-modes) -------------------------
# Which top-level layer blocks this run emits, in canonical order.
emitted_keys    = _MODE_KEYS[target_layers]
emitted_ordered = [k for k in ("bronze", "silver", "gold") if k in emitted_keys]
skipped_keys    = [k for k in ("bronze", "silver", "gold") if k not in emitted_keys]
sections_phrase = " and ".join(f"`{k}:`" for k in emitted_ordered)
skip_phrase     = ", ".join(f"`{k}:`" for k in skipped_keys)
is_splice       = target_layers in _SPLICE_MODES and existing_preset_text is not None

# System prompt — what to emit, what to leave alone, and what the input already is.
sys_intro = (
    "You are a Sailfish preset author. You produce ONLY a valid YAML document — "
    "no prose, no code fences, no commentary outside the YAML. "
)
if input_layer == "silver":
    sys_intro += "The input UC table is ALREADY the silver layer (parsed, typed, normalized). "
elif input_layer == "bronze":
    sys_intro += ("The input UC table is the BRONZE layer — the raw payload lives in a `data` "
                  "(VARIANT) or `value` (STRING) column and is NOT yet parsed. ")
sys_intro += f"You MUST emit ONLY these top-level keys: {sections_phrase}. "
if skip_phrase:
    if input_layer == "raw":
        sys_intro += f"DO NOT emit {skip_phrase} — those layers are out of scope for this run. "
    else:
        sys_intro += f"DO NOT emit {skip_phrase} — those layers already exist and must not be altered. "
sys_intro += "Follow every convention in the skill reference below exactly.\n\n"
system_prompt = sys_intro + skill_context

# Input description — raw files vs an existing UC table.
if input_layer == "raw":
    input_block = (
        f"Input: {intro['sample_source_desc']}\n\n"
        f"No parsed UC table exists yet — design the bronze ingestion (e.g. Auto Loader over the "
        f"volume path, variant/string column for the unparsed payload) from the raw contents below.\n\n"
        f"{sample['label']}:\n{sample_fenced}\n"
    )
else:
    layer_word = ("SILVER (already parsed, typed)" if input_layer == "silver"
                  else "BRONZE (unparsed payload in a `data`/`value` column)")
    input_block = (
        f"Input: {intro['sample_source_desc']}\n\n"
        f"The input table below is the {layer_word} layer.\n\n"
        f"Input table schema (col_name / data_type / comment):\n```\n{intro['schema_text']}\n```\n\n"
        f"{sample['label']}:\n{sample_fenced}\n"
    )

# Earlier layers already in the preset (splice modes only) — read-only reference.
existing_ref_block = (
    f"\nExisting sections already in the preset (read-only reference — DO NOT re-emit or alter):\n"
    f"```yaml\n{existing_bronze_silver}```\n"
) if (is_splice and existing_bronze_silver) else ""

target_ocsf_line = f"Target OCSF gold classes: {ocsf_line}\n\n" if emits_gold else ""

# Mode-specific requirement bullets.
mode_reqs = [f"- Output a YAML document whose top-level keys are EXACTLY {sections_phrase}."]
if skip_phrase:
    mode_reqs.append(f"- Do NOT include {skip_phrase} under any circumstance.")
if "bronze" in emitted_keys:
    mode_reqs.append("- Bronze should preserve the raw payload (variant or string) and capture ingestion metadata.")
if "silver" in emitted_keys:
    if input_layer == "bronze":
        mode_reqs.append("- Silver should parse/normalize the bronze `data`/`value` payload into typed columns ready for OCSF mapping.")
    else:
        mode_reqs.append("- Silver should parse/normalize into typed columns ready for downstream OCSF mapping.")
if "gold" in emitted_keys:
    mode_reqs.append(f"- {ocsf_note}")
mode_reqs_block = "\n".join(mode_reqs)

user_prompt = f"""Author the {sections_phrase} section(s) of `preset.yaml` for this data source.

Source identifiers:
- source:      {source_name}
- source_type: {source_type}
- target path: pipelines/{preset_collection}/{source_name}/{source_type}/preset.yaml

{target_ocsf_line}{input_block}{existing_ref_block}{source_docs_block}{schema_constraints_block}
Mode-specific requirements ({input_layer} → {target_layers}):
{mode_reqs_block}
{data_policy_block}
{reqs_header}
{reqs_bullets}
"""

print_prompt_summary(system_prompt, user_prompt)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Call the Databricks Foundation Model API

# COMMAND ----------

w = WorkspaceClient()

preset_yaml = strip_fences(query_model(w, model_endpoint, [
    ChatMessage(role=ChatMessageRole.SYSTEM, content=system_prompt),
    ChatMessage(role=ChatMessageRole.USER,   content=user_prompt),
]))

print(preset_yaml)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Assemble final preset (splice if gold target + existing preset)
# MAGIC
# MAGIC With `target_layers=gold` and an existing preset, the model returned only a `gold:`
# MAGIC block. We validate it and do a text-level splice: everything up to the old `gold:`
# MAGIC line is kept verbatim, and the new `gold:` block replaces whatever came after.

# COMMAND ----------

final_yaml = assemble_final(
    preset_yaml=preset_yaml,
    existing_preset_text=existing_preset_text,
    target_layers=target_layers,
)

print_header = ("── SPLICED PRESET (existing layers + newly generated) ──"
                if target_layers in _SPLICE_MODES and existing_preset_text is not None
                else "── FINAL PRESET ────────────────────────────────────────")
print(print_header)
# Print BEFORE validating so that a parse failure still shows the assembled text —
# you can hand-edit `final_yaml` in a scratch cell and re-run validate + section 8.
print(final_yaml[:4000] + ("..." if len(final_yaml) > 4000 else ""))

parsed = validate_final_yaml(final_yaml, target_layers, existing_preset_text)

# Prepend the human-readable file header (skip for any splice — existing header stays).
if not (target_layers in _SPLICE_MODES and existing_preset_text is not None):
    file_header = build_preset_header(
        model_endpoint=model_endpoint,
        source_name=source_name,
        source_type=source_type,
        raw_sample_path=raw_sample_path,
        source_table=source_table,
        preset_parsed=parsed,
    )
    final_yaml = file_header + final_yaml

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. (Optional) Save the final preset
# MAGIC
# MAGIC Preview-first: `save_output` defaults to `false`, so nothing is written until you set it
# MAGIC `true`. `output_path` then defaults to `repo_root/pipelines/<collection>/<source>/<source_type>/preset.yaml`
# MAGIC (parent dirs are created automatically; override the widget to write elsewhere).

# COMMAND ----------

if save_output:
    write_preset(output_path, final_yaml, overwrite)
else:
    print("save_output=false — not saving. Copy the YAML above into your repo manually.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Refine with feedback (optional) — **vibe with the agent**
# MAGIC
# MAGIC Edit the `feedback` string below and re-run this cell to iterate on the generated
# MAGIC preset without re-introspecting the source. The `scope_note` is what tells the model
# MAGIC which layers to return — tweak it if you want to widen or narrow the refinement.

# COMMAND ----------

feedback = """
# Example refinements — replace with your own:
# - Add a lookup join for user_id → user_name
# - Map field `event.action` to activity_id per OCSF authentication class
"""

if feedback.strip() and not feedback.strip().startswith("#"):
    scope_note = {
        "bronze":        "Return ONLY an updated `bronze:` YAML block.",
        "bronze_silver": "Return ONLY updated `bronze:` and `silver:` YAML blocks (no gold).",
        "full":          "Return the full updated preset.yaml (`bronze:` + `silver:` + `gold:`).",
        "silver":        "Return ONLY an updated `silver:` YAML block (no bronze/gold).",
        "silver_gold":   "Return ONLY updated `silver:` and `gold:` YAML blocks (no bronze).",
        "gold":          "Return ONLY an updated `gold:` YAML block (no bronze/silver).",
    }[target_layers]
    preset_yaml = strip_fences(query_model(w, model_endpoint, [
        ChatMessage(role=ChatMessageRole.SYSTEM,    content=system_prompt),
        ChatMessage(role=ChatMessageRole.USER,      content=user_prompt),
        ChatMessage(role=ChatMessageRole.ASSISTANT, content=preset_yaml),
        ChatMessage(role=ChatMessageRole.USER,      content=f"Apply these refinements. {scope_note}\n\n{feedback}"),
    ]))
    final_yaml = assemble_final(
        preset_yaml=preset_yaml,
        existing_preset_text=existing_preset_text,
        target_layers=target_layers,
    )
    print("── REFINED PRESET ──────────────────────────────────────")
    print(final_yaml[:4000] + ("..." if len(final_yaml) > 4000 else ""))
    refined_parsed = validate_final_yaml(final_yaml, target_layers, existing_preset_text)
    if not (target_layers in _SPLICE_MODES and existing_preset_text is not None):
        file_header = build_preset_header(
            model_endpoint=model_endpoint,
            source_name=source_name,
            source_type=source_type,
            raw_sample_path=raw_sample_path,
            source_table=source_table,
            preset_parsed=refined_parsed,
            refined=True,
        )
        final_yaml = file_header + final_yaml
else:
    print("No feedback supplied — skipping refinement.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next steps
# MAGIC
# MAGIC 1. Copy the generated `preset.yaml` into `pipelines/<source>/<source_type>/preset.yaml`.
# MAGIC 2. Validate it against real sample data using
# MAGIC    [`notebooks/explorer/preset_explorer.py`](../explorer/preset_explorer.py).
# MAGIC 3. Deploy with the matching bundle under `bundles/<source>/<source_type>/`.
