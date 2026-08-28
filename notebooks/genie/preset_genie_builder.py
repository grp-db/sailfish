# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish — Preset Mapping Genie (reusable template)
# MAGIC
# MAGIC Stand up a **Genie Agent** purpose-built to help a security data engineer author the
# MAGIC **silver → gold OCSF mapping** of a Sailfish preset — the hard part of preset
# MAGIC authoring — using natural language over the *live* tables in the customer's workspace.
# MAGIC
# MAGIC This is the companion to `notebooks/agent/preset_agent.py`. The agent **writes** the
# MAGIC preset YAML; this Genie Agent **explores** the data so you (or the agent) map every field
# MAGIC correctly. It shines exactly where the notebook agent struggles — gzipped source files, or
# MAGIC a variant payload too large/nested to eyeball — because Genie queries the landed bronze
# MAGIC table directly and can enumerate the **entire** variant schema with `schema_of_variant_agg`
# MAGIC (every key, not just sampled rows), the same primitive the agent now uses under the hood.
# MAGIC
# MAGIC **What it does**
# MAGIC 1. You point it at a landed **bronze** table (with a VARIANT payload column) and the target
# MAGIC    **OCSF gold** table(s) the source should map to.
# MAGIC 2. It builds a `serialized_space` from the reusable template below — table list, curated
# MAGIC    SQL assets (exhaustive field list, per-field coverage, OCSF target columns, enum value
# MAGIC    exploration), sample questions, and mapping-focused instructions.
# MAGIC 3. It creates the Genie Agent in a workspace folder you choose and prints its URL.
# MAGIC
# MAGIC **Reusable, not per-source:** one template, driven by widgets. Point it at any
# MAGIC `<source>_<type>_bronze` + its OCSF gold tables per engagement — nothing here is hardcoded
# MAGIC to a vendor.
# MAGIC
# MAGIC **How it runs:** shells out to the `databricks` CLI, which is pre-installed on Databricks
# MAGIC Runtime clusters and authenticates automatically as the cluster identity — same pattern as
# MAGIC `vault/bundle_deploy.py`. No tokens, no data leaves the workspace.
# MAGIC
# MAGIC **Prerequisites**
# MAGIC - The bronze table already exists (land the source with Auto Loader first — for gzipped
# MAGIC   files this is the reliable path).
# MAGIC - A SQL warehouse id to attach to the Agent.
# MAGIC - A workspace folder for the Agent that **already exists** (this notebook creates it for you
# MAGIC   via `workspace mkdirs`, but the parent tree must be reachable).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widget reference
# MAGIC
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `bronze_table` | _(empty)_ | Landed bronze table `catalog.schema.table` with the VARIANT payload. Required. |
# MAGIC | `gold_tables` | _(empty)_ | Target OCSF gold table(s), comma-separated `catalog.schema.table`. Required. First one is treated as the primary in sample questions. |
# MAGIC | `variant_column` | `data` | Name of the VARIANT payload column on the bronze table. |
# MAGIC | `warehouse_id` | _(empty)_ | SQL warehouse id to attach. Required. List with `databricks warehouses list`. |
# MAGIC | `parent_path` | _(empty)_ | Workspace folder to create the Agent in (e.g. `/Workspace/Users/you@co.com/genie_spaces`). Required. |
# MAGIC | `space_title` | _(empty)_ | Agent title. Blank → derived from the bronze table name. |
# MAGIC | `profile` | _(empty)_ | CLI profile. Blank → cluster identity (the normal in-workspace case). Set only when running against a remote profile. |
# MAGIC | `schema_docs_path` | _(empty)_ | Optional. Path to a copy of the repo's `docs/schemas/` folder (the gold schema SSOT). When set, each target gold table's authoritative column definitions are injected into the Genie Agent's instructions so it maps to the exact OCSF columns. |

# COMMAND ----------

dbutils.widgets.text("bronze_table",   "", "Bronze table (catalog.schema.table)")
dbutils.widgets.text("gold_tables",    "", "OCSF gold table(s), comma-separated")
dbutils.widgets.text("variant_column", "data", "VARIANT payload column name")
dbutils.widgets.text("warehouse_id",   "", "SQL warehouse id to attach")
dbutils.widgets.text("parent_path",    "", "Workspace folder for the Agent")
dbutils.widgets.text("space_title",    "", "(Optional) Agent title — blank = derived")
dbutils.widgets.text("profile",        "", "(Optional) CLI profile — blank = cluster identity")
dbutils.widgets.text("schema_docs_path", "", "(Optional) path to docs/schemas/ — inject target gold schema into instructions")

# COMMAND ----------

import json
import subprocess
import tempfile

bronze_table   = dbutils.widgets.get("bronze_table").strip()
gold_tables    = [g.strip() for g in dbutils.widgets.get("gold_tables").split(",") if g.strip()]
variant_column = dbutils.widgets.get("variant_column").strip() or "data"
warehouse_id   = dbutils.widgets.get("warehouse_id").strip()
parent_path    = dbutils.widgets.get("parent_path").strip().rstrip("/")
space_title    = dbutils.widgets.get("space_title").strip()
profile        = dbutils.widgets.get("profile").strip()
schema_docs_path = dbutils.widgets.get("schema_docs_path").strip().rstrip("/")

assert bronze_table, "bronze_table is required"
assert gold_tables, "gold_tables is required (comma-separated OCSF gold tables)"
assert warehouse_id, "warehouse_id is required — list with `databricks warehouses list`"
assert parent_path, "parent_path is required (workspace folder for the Agent)"

if not space_title:
    # e.g. catalog.schema.okta_system_log_bronze → "OCSF Preset Mapping — okta_system_log"
    leaf = bronze_table.split(".")[-1]
    leaf = leaf[:-len("_bronze")] if leaf.endswith("_bronze") else leaf
    space_title = f"OCSF Preset Mapping — {leaf}"

gold_primary = gold_tables[0]
gold_list_str = ", ".join(gold_tables)

# CLI prefix — profile only when explicitly set (cluster identity otherwise).
CLI = ["databricks"] + (["--profile", profile] if profile else [])

print(f"bronze_table   : {bronze_table}")
print(f"gold_tables    : {gold_list_str}")
print(f"variant_column : {variant_column}")
print(f"warehouse_id   : {warehouse_id}")
print(f"parent_path    : {parent_path}")
print(f"space_title    : {space_title}")
print(f"profile        : {profile or '(cluster identity)'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The reusable template — **edit this cell to tune the Genie Agent**
# MAGIC
# MAGIC Everything mapping-specific lives in `build_serialized_space`. The three lists follow the
# MAGIC Genie `serialized_space` contract:
# MAGIC - every item in `sample_questions`, `example_question_sqls`, and `text_instructions` carries
# MAGIC   a unique 32-char hex `id` (prefix `1…`/`2…`/`3…` per list so authoring order = sort order);
# MAGIC - `question`, `sql`, and `content` are **arrays** of strings;
# MAGIC - `text_instructions` holds **exactly one** merged item;
# MAGIC - `data_sources.tables` is sorted by `identifier`.

# COMMAND ----------

def load_gold_schema_block(schema_docs_path: str, gold: list) -> str:
    """Read each target gold table's authoritative column definitions from the
    schema-doc SSOT (docs/schemas/<table>.md) and return them for injection into
    the Genie Agent's instructions."""
    import os
    import re as _re

    out = []
    for gt in gold:
        leaf = gt.split(".")[-1]
        path = os.path.join(schema_docs_path, f"{leaf}.md")
        if not os.path.exists(path):
            print(f"  ⚠ no schema doc for {gt} at {path} — skipping")
            continue
        with open(path, "r") as f:
            m = _re.search(r"```sql\n(.*?)\n```", f.read(), _re.S)
        if m:
            out.append(f"\n-- {gt}\n{m.group(1)}")
    return "\n".join(out)


def build_serialized_space(bronze: str, gold: list, var: str, gold_schema_block: str = "") -> dict:
    gold0 = gold[0]
    gold_str = ", ".join(gold)

    tables = sorted(
        [{"identifier": bronze}] + [{"identifier": g} for g in gold],
        key=lambda t: t["identifier"],
    )

    sample_questions = [
        {"id": "10000000000000000000000000000001",
         "question": ["List every field in the bronze payload and its inferred type."]},
        {"id": "10000000000000000000000000000002",
         "question": ["Which payload fields are the most and least populated?"]},
        {"id": "10000000000000000000000000000003",
         "question": [f"What columns does {gold0} expect, and which are still unmapped?"]},
        {"id": "10000000000000000000000000000004",
         "question": [f"Propose a mapping from the payload fields to {gold0}."]},
        {"id": "10000000000000000000000000000005",
         "question": ["Show the distinct values of a field so I can map it to an OCSF enum id."]},
    ]

    example_question_sqls = [
        {"id": "20000000000000000000000000000001",
         "question": ["What fields are in the bronze payload and what are their types?"],
         "sql": [
             "-- Exhaustive: merges the VARIANT schema across ALL rows, not just a sample,\n",
             "-- so rarely-populated keys still show up and can be plucked into silver.\n",
             f"SELECT schema_of_variant_agg(`{var}`) AS variant_schema\n",
             f"FROM {bronze}",
         ]},
        {"id": "20000000000000000000000000000002",
         "question": ["How often is each top-level payload field populated?"],
         "sql": [
             "SELECT key,\n",
             "       COUNT(*) AS rows_present,\n",
             f"       ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM {bronze}), 2) AS pct_of_rows\n",
             f"FROM {bronze}, LATERAL variant_explode(`{var}`)\n",
             "GROUP BY key\n",
             "ORDER BY rows_present DESC",
         ]},
        {"id": "20000000000000000000000000000003",
         "question": [f"What columns does the OCSF gold table {gold0} expect?"],
         "sql": [f"DESCRIBE TABLE {gold0}"]},
        {"id": "20000000000000000000000000000004",
         "question": ["What are the distinct values of a payload field, to map it to an OCSF enum?"],
         "sql": [
             "-- Replace $.REPLACE_WITH_FIELD with the JSON path you are mapping.\n",
             f"SELECT try_variant_get(`{var}`, '$.REPLACE_WITH_FIELD', 'STRING') AS value,\n",
             "       COUNT(*) AS n\n",
             f"FROM {bronze}\n",
             "GROUP BY 1\n",
             "ORDER BY n DESC\n",
             "LIMIT 25",
         ]},
    ]

    text_instructions = [{
        "id": "30000000000000000000000000000001",
        "content": [
            "You are a data-engineering assistant for building Sailfish OCSF presets. ",
            "Your job is to help the user enumerate every field in a bronze landing table's VARIANT ",
            "payload and map those fields to the correct columns of one or more OCSF gold tables.\n\n",

            f"Tables:\n- Bronze source: {bronze} — the raw payload lives in the VARIANT column `{var}`.\n",
            f"- OCSF gold target(s): {gold_str} — the normalized destination schema(s).\n\n",

            "Investigation flow:\n",
            f"1. To list every field in the payload, use schema_of_variant_agg(`{var}`) on {bronze}. ",
            "This is EXHAUSTIVE (merged across all rows) — prefer it over sampling, which misses rare keys.\n",
            f"2. To measure how often a top-level field is populated, LATERAL variant_explode(`{var}`) ",
            "and count rows per key.\n",
            "3. To see the OCSF target columns, DESCRIBE TABLE the gold table in question.\n",
            f"4. To decide enum mappings (activity_id, severity_id, etc.), pull the distinct values of a ",
            f"field with try_variant_get(`{var}`, '$.<path>', 'STRING') and their counts.\n\n",

            "When proposing a mapping, return a table with columns: source_variant_path, inferred_type, ",
            "populated_pct, suggested_ocsf_column, notes. Give the extraction expression as ",
            f"try_variant_get(`{var}`, '$.<path>', '<TYPE>'). Preserve the source JSON key casing in the ",
            "path (do not snake_case it) — OCSF renaming happens in the gold layer, not silver. ",
            "Flag payload fields with no OCSF home (they go to raw_data / unmapped) and OCSF columns that ",
            "have no matching source field.",
        ],
    }]

    if gold_schema_block:
        text_instructions[0]["content"].append(
            "\n\nTARGET OCSF GOLD SCHEMA (authoritative column definitions — map source "
            "fields ONLY to these columns; do not invent columns):\n" + gold_schema_block
        )

    return {
        "version": 2,
        "config": {"sample_questions": sample_questions},
        "data_sources": {"tables": tables},
        "instructions": {
            "example_question_sqls": example_question_sqls,
            "text_instructions": text_instructions,
        },
    }


gold_schema_block = load_gold_schema_block(schema_docs_path, gold_tables) if schema_docs_path else ""
if gold_schema_block:
    print(f"  injected target gold schema from docs/schemas/ ({len(gold_schema_block):,} chars)")
serialized_space = build_serialized_space(bronze_table, gold_tables, variant_column, gold_schema_block)
print(json.dumps(serialized_space, indent=2)[:3000] + "\n...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure the parent folder exists

# COMMAND ----------

mk = subprocess.run(CLI + ["workspace", "mkdirs", parent_path], capture_output=True, text=True)
if mk.returncode != 0:
    print(mk.stderr)
    raise Exception(f"workspace mkdirs failed for {parent_path}")
print(f"✅ parent folder ready: {parent_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the Genie Agent
# MAGIC
# MAGIC The create payload carries `serialized_space` as a JSON **string**. We write the whole
# MAGIC payload to a temp file and pass it with `--json @file` — no shell-quoting gymnastics.

# COMMAND ----------

create_payload = {
    "warehouse_id": warehouse_id,
    "title": space_title,
    "description": (
        f"Field enumeration and OCSF mapping assistant for {bronze_table} → {gold_list_str}. "
        "Built from the Sailfish reusable preset-mapping Genie template."
    ),
    "parent_path": parent_path,
    "serialized_space": json.dumps(serialized_space),  # must be a JSON-encoded string
}

with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
    json.dump(create_payload, fh)
    payload_path = fh.name

create = subprocess.run(
    CLI + ["genie", "create-space", "--json", f"@{payload_path}"],
    capture_output=True, text=True,
)
print(create.stdout)
if create.returncode != 0:
    print(create.stderr)
    raise Exception("genie create-space failed — check warehouse_id, parent_path, and table grants")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Result — open the Agent

# COMMAND ----------

space = json.loads(create.stdout) if create.stdout.strip() else {}
space_id = space.get("space_id") or space.get("id") or ""

try:
    workspace_url = spark.conf.get("spark.databricks.workspaceUrl", "")
except Exception:
    workspace_url = ""

if space_id and workspace_url:
    url = f"https://{workspace_url}/genie/rooms/{space_id}"
    displayHTML(
        f'<p>✅ Genie Agent created: <b>{space_title}</b></p>'
        f'<p>🔗 <a href="{url}" target="_blank">{url}</a></p>'
    )
else:
    print(f"✅ Genie Agent created: {space_title}")
    print(f"space_id: {space_id or '(parse the create output above)'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next steps
# MAGIC
# MAGIC 1. Open the Agent and ask: *"List every field in the bronze payload and its inferred type."*
# MAGIC    Confirm the exhaustive field list looks complete.
# MAGIC 2. Ask it to *propose a mapping* to your gold table, then use the distinct-values query to
# MAGIC    pin down enum ids (`activity_id`, `severity_id`, …).
# MAGIC 3. Feed the confirmed field list + mapping into `notebooks/agent/preset_agent.py` (or author
# MAGIC    the `gold:` block by hand) — the agent writes valid preset YAML; Genie is the scout.
# MAGIC 4. Validate the finished preset with `notebooks/explorer/preset_explorer.py` and
# MAGIC    `notebooks/profiler/pipeline_profiler.py`.
