# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish Agent — Helper Functions
# MAGIC
# MAGIC Loaded via `%run ./agent_helpers` from `preset_agent`. Encapsulates the reusable
# MAGIC building blocks — skill loading, input introspection, sample packing, prompt
# MAGIC construction, model calls, and final-preset assembly — so the notebook itself
# MAGIC reads as a thin orchestration layer.

# COMMAND ----------

import os
import re
from datetime import datetime, timezone

from yaml import safe_load, YAMLError
from pyspark.sql import SparkSession

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

spark = SparkSession.getActiveSession()


# =============================================================================
# Constants
# =============================================================================

# Prompt budget. Use a conservative floor that works across the common Databricks FMAPI
# endpoints (Llama 3.3 70B = 128K tokens, Claude Sonnet 4 = 200K, etc.). 400K chars ≈
# 100K tokens leaves ~28K tokens of headroom on the smallest supported endpoint.
MODEL_INPUT_CHAR_BUDGET = 400_000
RESERVED_OUTPUT_CHARS   = 32_000   # matches max_tokens=8000 (~4 chars/token)
RESERVED_OVERHEAD_CHARS = 4_000    # scaffolding around the sample block

# 'auto' mode upper bound — actual count is throttled further by the prompt budget.
_AUTO_ROW_UPPER_BOUND = 200

# Blueprint requirements enforced on every generation. The skill references teach the
# details; these are the checks most worth hammering in the prompt itself because past
# runs have shown models hallucinate them when the skill context is long.

# Apply regardless of which layers we're emitting.
OUTPUT_FORMAT_REQUIREMENTS = [
    "Use `try_variant_get` (not `variant_get`) for any VARIANT/JSON payload access so missing keys yield NULL instead of runtime errors.",
    "YAML quoting: any scalar value whose body contains `: ` (colon + space), a leading `#`, a leading `-`, or a trailing `:` MUST be wrapped in double quotes. This is the #1 cause of parse failures in `expr:`, `filter:`, `postFilter:`, and `literal:` values that embed SQL string literals. Example — wrong: `expr: CONCAT('Authentication: ', 'Login')`; right: `expr: \"CONCAT('Authentication: ', 'Login')\"`.",
    "Output ONLY the YAML document. Do not wrap it in triple backticks, do not add prose before or after.",
    "Always set `author: \"<initials>\"` literally — do not substitute a name, handle, or the word 'skill'. The user will fill it in.",
    "Silver `fields:` must NOT re-declare any of the 9 standard bronze columns: `data`, `value`, `_metadata`, `time`, `date`, `source`, `sourcetype`, `processed_time`, `dsl_id`. All bronze columns are carried forward automatically by `utils.unreferencedColumns.preserve: true` — listing them in silver creates duplicate columns.",
    "For JSON/VARIANT presets, silver `name:` must exactly match the JSON key as it appears in the payload — preserve case, do not rename or snake_case. Example: `$.QueryName` → `name: QueryName`, NOT `name: query_name`. Gold is responsible for all renaming to OCSF field paths.",
    "If the source emits a native per-event identifier (e.g. Okta `uuid`, GitHub event `id`, Zeek `uid`, a vendor event GUID), add `eventId: \"<expr>\"` to the bronze config — this makes `dsl_id` deterministic and stable across pipeline reruns. Use a `try_variant_get` expression pointing at the field. Example: `eventId: \"try_variant_get(data, '$.uuid', 'STRING')\"`. Omit `eventId` for sources with no stable per-event identifier.",
]

# Apply only when a `gold:` section is being emitted.
GOLD_REQUIREMENTS = [
    "Include `metadata:` on every gold class — it is always required (version, product.name, product.vendor_name, log_provider, log_name, log_format, logged_time, processed_time).",
    "Include the class-appropriate objects per the skill's mapping reference: `src_endpoint`/`dst_endpoint` for Network (4xxx) and IAM/Authentication (3xxx); `device` for Process / File / Script activity. Never mix endpoint and device on the same class.",
    "Set `activity_id`, `category_uid`, `class_uid`, `type_uid`, and `severity_id` to values defined by the OCSF enum for each target class — do not invent values.",
    "Preserve the source event time in the `time` field as unix milliseconds; populate `metadata.logged_time` from the bronze ingestion timestamp.",
    "Use OCSF field names exactly (snake_case, dotted paths like `src_endpoint.ip`). Do not invent fields that are not in the OCSF schema for the target class.",
    "Include `raw_data` or `unmapped` reference back to the bronze record for traceability when the skill pattern calls for it.",
]

# Back-compat alias — full list with OCSF requirements included.
UNIVERSAL_REQUIREMENTS = OUTPUT_FORMAT_REQUIREMENTS + GOLD_REQUIREMENTS


# =============================================================================
# OCSF DDL schema loading + agent constraint builder
# =============================================================================

def _split_col_defs(col_block: str) -> list:
    """Split a CREATE TABLE column block on commas at angle-bracket depth 0,
    ignoring commas and brackets inside single-quoted COMMENT strings."""
    defs, depth, current, inq = [], 0, [], False
    for ch in col_block:
        if ch == "'":
            inq = not inq
            current.append(ch)
        elif inq:
            current.append(ch)
        elif ch == '<':
            depth += 1
            current.append(ch)
        elif ch == '>':
            depth -= 1
            current.append(ch)
        elif ch == ',' and depth == 0:
            s = ''.join(current).strip()
            if s:
                defs.append(s)
            current = []
        else:
            current.append(ch)
    s = ''.join(current).strip()
    if s:
        defs.append(s)
    return defs


def _parse_col_name(col_def: str) -> str:
    """Extract the column name from 'col_name TYPE ...' — strips backticks."""
    m = re.match(r'^`?(\w+)`?', col_def.strip())
    return m.group(1) if m else None


def load_ocsf_ddl_schemas(ddl_path: str) -> dict:
    """
    Parse CREATE TABLE statements from a DDL notebook/Python file.
    Returns {table_name: [col_name, ...]} for each OCSF table found.
    """
    with open(ddl_path, "r") as f:
        text = f.read()

    schemas = {}
    for m in re.finditer(
        r'CREATE\s+OR\s+REPLACE\s+TABLE\s+`[^`]+`\s*\.\s*`[^`]+`\s*\.\s*(\w+)\s*\(',
        text, re.IGNORECASE
    ):
        table_name = m.group(1)
        start = m.end()
        depth, i = 1, start
        while i < len(text) and depth > 0:
            if text[i] == '(':
                depth += 1
            elif text[i] == ')':
                depth -= 1
            i += 1
        col_block = text[start:i - 1]
        col_names = [_parse_col_name(d) for d in _split_col_defs(col_block)]
        schemas[table_name] = [c for c in col_names if c]

    print(f"  Loaded OCSF DDL schemas: {len(schemas)} table(s)")
    return schemas


def _split_cols_quoted(col_block: str) -> list:
    """Split column defs on top-level commas, ignoring commas inside <>/()
    nesting and inside single-quoted COMMENT strings."""
    defs, cur, depth, inq = [], [], 0, False
    for ch in col_block:
        if inq:
            cur.append(ch)
            if ch == "'":
                inq = False
        elif ch == "'":
            inq = True
            cur.append(ch)
        elif ch in "<(":
            depth += 1
            cur.append(ch)
        elif ch in ">)":
            depth -= 1
            cur.append(ch)
        elif ch == "," and depth == 0:
            s = "".join(cur).strip()
            if s:
                defs.append(s)
            cur = []
        else:
            cur.append(ch)
    s = "".join(cur).strip()
    if s:
        defs.append(s)
    return defs


def load_ocsf_schemas_from_docs(schema_docs_path: str) -> dict:
    """
    Parse OCSF gold column names from the schema-doc SSOT (docs/schemas/*.md).
    Each file carries a ```sql fenced block of `name TYPE COMMENT '...'` column
    defs. Returns {table_name: [col_name, ...]} — same shape as
    load_ocsf_ddl_schemas, so it drops straight into build_ocsf_schema_constraints.
    """
    import os
    import glob

    schemas = {}
    for path in sorted(glob.glob(os.path.join(schema_docs_path, "*.md"))):
        name = os.path.splitext(os.path.basename(path))[0]
        if name.lower() == "readme":
            continue
        with open(path, "r") as f:
            text = f.read()
        m = re.search(r"```sql\n(.*?)\n```", text, re.S)
        if not m:
            continue
        cols = [_parse_col_name(d) for d in _split_cols_quoted(m.group(1))]
        schemas[name] = [c for c in cols if c]

    print(f"  Loaded OCSF schemas from docs: {len(schemas)} table(s)")
    return schemas


def build_ocsf_schema_constraints(ocsf_classes: list, ocsf_schemas: dict) -> str:
    """
    Build a schema constraints block for injection into the agent prompt.
    Lists valid top-level column names per OCSF gold table so the model cannot
    invent fields that aren't in the enforced Delta DDL.

    ocsf_classes: list of target OCSF table names (empty → include all tables)
    ocsf_schemas: dict from load_ocsf_ddl_schemas
    """
    if not ocsf_schemas:
        return ""

    targets = ocsf_classes if ocsf_classes else sorted(ocsf_schemas.keys())
    lines = [
        "## OCSF Schema Constraints\n",
        "Gold `fields:` must ONLY use column names defined below — do NOT add any field "
        "not in this list. Extra columns cause Delta write failures when the preset "
        "is deployed as an SDP pipeline.\n",
    ]
    found_any = False
    for tbl in targets:
        cols = ocsf_schemas.get(tbl)
        if cols is None:
            continue
        found_any = True
        lines.append(f"\n### {tbl}\n")
        lines.append(", ".join(cols) + "\n")

    if not found_any:
        return ""
    return "".join(lines)


# input_layer = the layer you already have; target_layers = the highest layer to build
# (inclusive). Order: raw → bronze → silver → gold. resolve_target_layers turns the
# (input, target) pair into an emit-mode that names exactly which blocks to generate.
_LAYER_RANK    = {"raw": 0, "bronze": 1, "silver": 2, "gold": 3}
_INPUT_LAYERS  = {"raw", "bronze", "silver"}
_TARGET_LAYERS = {"auto", "bronze", "silver", "gold"}

# Emit-mode name keyed by the frozenset of layers to generate.
_EMIT_MODE = {
    frozenset({"bronze"}):                   "bronze",
    frozenset({"bronze", "silver"}):         "bronze_silver",
    frozenset({"bronze", "silver", "gold"}): "full",
    frozenset({"silver"}):                   "silver",
    frozenset({"silver", "gold"}):           "silver_gold",
    frozenset({"gold"}):                     "gold",
}

# Top-level layer keys each emit-mode produces (drives splicing + validation).
_MODE_KEYS = {
    "bronze":        {"bronze"},
    "bronze_silver": {"bronze", "silver"},
    "full":          {"bronze", "silver", "gold"},
    "silver":        {"silver"},
    "silver_gold":   {"silver", "gold"},
    "gold":          {"gold"},
}

# Modes that build ON TOP of an existing preset — splice onto its earlier layers.
_SPLICE_MODES = {"silver", "silver_gold", "gold"}


def resolve_target_layers(input_layer: str, target_layers: str) -> str:
    """
    Turn (input_layer, target_layers) into an emit-mode.

    input_layer   ∈ {raw, bronze, silver}         — what you already have.
    target_layers ∈ {auto, bronze, silver, gold}  — highest layer to build (auto = gold).
    Returns one of {bronze, bronze_silver, full, silver, silver_gold, gold}.
    """
    il = (input_layer or "raw").strip().lower()
    tl = (target_layers or "auto").strip().lower()
    if il not in _INPUT_LAYERS:
        raise ValueError(f"input_layer must be one of {sorted(_INPUT_LAYERS)}, got {il!r}")
    if tl not in _TARGET_LAYERS:
        raise ValueError(f"target_layers must be one of {sorted(_TARGET_LAYERS)}, got {tl!r}")
    if tl == "auto":
        tl = "gold"  # build all the way downstream from wherever you start
    in_rank, tgt_rank = _LAYER_RANK[il], _LAYER_RANK[tl]
    if tgt_rank <= in_rank:
        raise ValueError(
            f"target_layers={tl!r} must be downstream of input_layer={il!r} "
            f"(order: raw → bronze → silver → gold) — you cannot rebuild a layer you already have."
        )
    emitted = frozenset(L for L, r in _LAYER_RANK.items()
                        if L != "raw" and in_rank < r <= tgt_rank)
    return _EMIT_MODE[emitted]


# =============================================================================
# Skill loading
# =============================================================================

def _read(p: str) -> str:
    with open(p, "r") as f:
        return f.read()


def load_skill(skill_path: str) -> str:
    """Concatenate SKILL.md + references/*.md into a single system-prompt string."""
    skill_path = skill_path.rstrip("/")
    skill_main = f"{skill_path}/SKILL.md"
    refs_dir   = f"{skill_path}/references"

    parts = [f"# FILE: SKILL.md\n\n{_read(skill_main)}"]
    for fname in sorted(os.listdir(refs_dir)):
        if fname.endswith(".md"):
            parts.append(f"# FILE: references/{fname}\n\n{_read(f'{refs_dir}/{fname}')}")
    skill_context = "\n\n---\n\n".join(parts)
    print(f"Loaded {len(parts)} skill file(s), {len(skill_context):,} chars")
    return skill_context


def load_ocsf_docs(ocsf_docs_path: str) -> str:
    """Concatenate the OCSF field/enum reference docs (docs/ocsf_ddl_fields/*.md) into a
    single string for injection alongside the skill.

    These live in the repo under `docs/` — outside the skill bundle — so `load_skill` never
    sees them, and the notebook agent otherwise can't resolve the `docs/ocsf_ddl_fields/...`
    pointers the skill references cite (authoritative enum values like `activity_id`, plus
    struct shapes for endpoint/metadata/traffic/etc.). Point this at a workspace or volume
    copy of the `docs/ocsf_ddl_fields/` folder to fold them in. The IDE coding agent reads
    them from the repo directly and needs nothing here.
    """
    ocsf_docs_path = ocsf_docs_path.rstrip("/")
    if not os.path.isdir(ocsf_docs_path):
        raise NotADirectoryError(
            f"ocsf_docs_path is not a directory: {ocsf_docs_path!r} — point it at a copy of "
            f"the docs/ocsf_ddl_fields/ folder (the folder, not a single file)."
        )
    parts = []
    for fname in sorted(os.listdir(ocsf_docs_path)):
        if fname.endswith(".md"):
            parts.append(f"# FILE: docs/ocsf_ddl_fields/{fname}\n\n{_read(f'{ocsf_docs_path}/{fname}')}")
    if not parts:
        print(f"  ⚠ ocsf_docs_path has no .md files: {ocsf_docs_path}")
        return ""
    block = "\n\n---\n\n".join(parts)
    print(f"Loaded {len(parts)} OCSF doc file(s), {len(block):,} chars")
    return block


# =============================================================================
# Input introspection
# =============================================================================

def resolve_sample_rows(sample_rows_raw: str) -> tuple:
    """
    Parse the `sample_rows` widget value → (n_sample, auto_sample).
    Accepts 'auto' (default, capped at _AUTO_ROW_UPPER_BOUND), 'all' (no cap — n_sample=None),
    or a positive integer.
    """
    raw = (sample_rows_raw or "auto").strip().lower()
    if raw == "auto":
        return _AUTO_ROW_UPPER_BOUND, True
    if raw == "all":
        return None, False
    return int(raw), False


def _variant_columns(schema_rows: list) -> list:
    """Column names whose declared type is VARIANT, read from DESCRIBE output.

    Stops at the first `# ...` metadata row (DESCRIBE TABLE EXTENDED appends
    `# Detailed Table Information`, `Catalog`, `Database`, … after the columns) so
    metadata rows are never mistaken for columns.
    """
    variant_cols = []
    for r in schema_rows:
        col = (r["col_name"] or "").strip()
        if not col or col.startswith("#"):
            break
        if (r["data_type"] or "").strip().lower() == "variant":
            variant_cols.append(col)
    return variant_cols


def derive_variant_schemas(source_table: str, variant_cols: list,
                           where_clause: str = "") -> str:
    """
    Exhaustive per-column variant schema via `schema_of_variant_agg`.

    Unlike sampling N rows, this aggregates the merged VARIANT schema across ALL rows
    (optionally filtered by `where_clause`), so rarely-populated keys are still surfaced
    to the model and can be plucked into silver. One aggregate scan per variant column;
    no row data leaves the workspace.
    """
    if not variant_cols:
        return ""
    where_sql = f"WHERE {where_clause}" if (where_clause or "").strip() else ""
    blocks = []
    for col in variant_cols:
        try:
            row = spark.sql(
                f"SELECT schema_of_variant_agg(`{col}`) AS s FROM {source_table} {where_sql}"
            ).collect()[0]
            blocks.append(f"`{col}` (merged across all rows):\n{row['s']}")
            print(f"  variant schema: derived exhaustive schema for `{col}` via schema_of_variant_agg")
        except Exception as e:  # noqa: BLE001 — surface but don't abort introspection
            print(f"  ⚠ schema_of_variant_agg failed for `{col}` ({e}); "
                  f"falling back to sampled rows for that column")
    if not blocks:
        return ""
    return (
        "\n\n── EXHAUSTIVE VARIANT SCHEMA (schema_of_variant_agg — every key, "
        "not just sampled rows) ──\n" + "\n\n".join(blocks)
    )


def introspect_table(source_table: str, n_sample, where_clause: str = "") -> dict:
    """
    DESCRIBE + JSON-encoded sample rows from a UC table.

    n_sample=None disables LIMIT. where_clause (optional SQL WHERE body — no leading
    `WHERE`) filters rows before sampling; useful to skip rows where key columns are
    NULL so the model sees meaningful data (e.g. `dns_record IS NOT NULL`).

    For any VARIANT column, the exhaustive merged schema (across ALL rows) is appended
    to `schema_text` so keys absent from the sampled rows still reach the model.
    """
    schema_rows = spark.sql(f"DESCRIBE TABLE EXTENDED {source_table}").collect()
    schema_text = "\n".join(
        f"{r['col_name']:40s} {r['data_type'] or '':30s} {r['comment'] or ''}"
        for r in schema_rows if r['col_name']
    )
    # Enumerate VARIANT internals exhaustively — DESCRIBE only shows `data VARIANT`,
    # and N sampled rows miss rare keys. Appended to schema_text so it flows into both
    # the prompt and compute_sample_budget without extra wiring.
    schema_text += derive_variant_schemas(source_table, _variant_columns(schema_rows), where_clause)
    where_sql = f"WHERE {where_clause}" if (where_clause or "").strip() else ""
    if n_sample is None:
        print(f"  ⚠ sample_rows=all → collecting every row of {source_table}. "
              f"Safe only for small tables; the prompt packer trims to the budget either way.")
        limit_clause = ""
    else:
        limit_clause = f"LIMIT {n_sample}"
    if where_sql:
        print(f"  sample_filter applied: {where_clause}")
    sample_items = [r["_row"] for r in spark.sql(
        f"SELECT to_json(struct(*)) AS _row FROM {source_table} {where_sql} {limit_clause}"
    ).collect()]
    return {
        "schema_text":        schema_text,
        "sample_items":       sample_items,
        "sample_kind":        "table_rows",
        "sample_source_desc": f"Unity Catalog table: `{source_table}`",
    }


_DEFAULT_MAX_FILE_BYTES = 64 * 1024    # 64 KB per file — enough to infer schema
_CUMULATIVE_READ_CAP    = 4_000_000    # hard ceiling across all files (~1M tokens)


def introspect_raw_files(raw_sample_path: str, n_sample,
                         max_file_bytes: int = _DEFAULT_MAX_FILE_BYTES) -> dict:
    """
    Read up to `n_sample` files from a folder (or the single file).

    - n_sample=None → read all files in the folder (no count cap).
    - max_file_bytes=0 → read each file in full AND disable the cumulative safety cap
      (full opt-out; use with care on huge folders).
    - Otherwise, each file is truncated to max_file_bytes, and reading stops once
      cumulative bytes exceed `_CUMULATIVE_READ_CAP`.
    """
    if os.path.isdir(raw_sample_path):
        files = sorted(
            os.path.join(raw_sample_path, f)
            for f in os.listdir(raw_sample_path)
            if not f.startswith(".") and os.path.isfile(os.path.join(raw_sample_path, f))
        )
        if n_sample is not None:
            files = files[:n_sample]
    else:
        files = [raw_sample_path]

    # max_file_bytes=0 means "unlimited" — also disables the cumulative safety cap.
    enforce_cumulative = max_file_bytes > 0
    sample_items = []
    cumulative   = 0
    truncated    = 0
    skipped      = 0
    for fp in files:
        if enforce_cumulative and cumulative >= _CUMULATIVE_READ_CAP:
            skipped += 1
            continue
        try:
            file_size = os.path.getsize(fp)
        except OSError:
            file_size = -1
        with open(fp, "r", errors="replace") as fh:
            body = fh.read(max_file_bytes + 1) if max_file_bytes > 0 else fh.read()
        was_truncated = max_file_bytes > 0 and (
            len(body) > max_file_bytes or file_size > max_file_bytes
        )
        if max_file_bytes > 0:
            body = body[:max_file_bytes]
        if was_truncated:
            truncated += 1
            body += f"\n... [truncated at {max_file_bytes:,} bytes; file size {file_size:,} B]"
        sample_items.append(f"# FILE: {fp}\n{body}")
        cumulative += len(body)

    if truncated or skipped:
        print(f"  raw-file truncation: {truncated} file(s) hit max_file_bytes={max_file_bytes:,}; "
              f"{skipped} file(s) skipped after cumulative cap {_CUMULATIVE_READ_CAP:,} bytes")
    if not enforce_cumulative:
        print(f"  ⚠ max_file_bytes=0 → no per-file or cumulative cap. "
              f"Read {len(sample_items)} file(s), {cumulative:,} bytes total.")

    return {
        "schema_text":        "(no UC table — raw files; model must design bronze ingestion)",
        "sample_items":       sample_items,
        "sample_kind":        "raw_files",
        "sample_source_desc": f"Raw log files from volume path: `{raw_sample_path}`",
    }


def introspect_input(source_table: str, raw_sample_path: str, n_sample,
                     max_file_bytes: int = _DEFAULT_MAX_FILE_BYTES,
                     where_clause: str = "") -> dict:
    """Dispatch to table or raw-files introspection based on which input was set."""
    assert source_table or raw_sample_path, (
        "Provide either source_table (UC table) or raw_sample_path (volume path with raw log files)"
    )
    if source_table:
        return introspect_table(source_table, n_sample, where_clause)
    if where_clause:
        print("  (sample_filter ignored — raw-files mode has no WHERE clause)")
    return introspect_raw_files(raw_sample_path, n_sample, max_file_bytes)


def print_input_summary(intro: dict, packed_count: int, total_count: int, auto_sample: bool) -> None:
    """One-shot summary of what we pulled from the source."""
    print("── INPUT SOURCE ────────────────────────────────────────")
    print(intro["sample_source_desc"])
    print("\n── SCHEMA ──────────────────────────────────────────────")
    schema_text = intro["schema_text"]
    print(schema_text[:2000] + ("..." if len(schema_text) > 2000 else ""))
    print(f"\n── Pulled {total_count} sample item(s), "
          f"{sum(len(s) for s in intro['sample_items']):,} chars total "
          f"(mode={'auto' if auto_sample else 'fixed'})")


# =============================================================================
# Existing-preset loader + gold splitter
# =============================================================================

def _is_top_level_gold(line: str) -> bool:
    """True if `line` is a top-level `gold:` mapping key (col 0, no indent)."""
    if not line.startswith("gold:"):
        return False
    # accept: "gold:", "gold: ", "gold:\n", "gold:# comment" etc.
    return len(line) == 5 or line[5] in (" ", "\t", "\n", "\r", "#")


def split_at_gold(yaml_text: str) -> tuple:
    """Return (text before top-level `gold:`, text from `gold:` onward)."""
    lines = yaml_text.splitlines(keepends=True)
    for i, line in enumerate(lines):
        if _is_top_level_gold(line):
            return "".join(lines[:i]), "".join(lines[i:])
    return yaml_text, ""


def load_existing_preset(existing_preset_path: str) -> tuple:
    """
    Return (existing_preset_text, existing_bronze_silver). Both are None if
    `existing_preset_path` is empty.
    """
    if not existing_preset_path:
        print("No existing_preset_path — model will emit a fresh preset.")
        return None, None
    with open(existing_preset_path, "r") as f:
        text = f.read()
    # safe_load purely for validation — surfaces a clear error if the file is malformed
    # before we waste a model call on garbage context.
    parsed = safe_load(text)
    if not isinstance(parsed, dict):
        raise ValueError(f"{existing_preset_path} must be a YAML mapping at top level.")
    before_gold, _ = split_at_gold(text)
    bronze_silver = before_gold if before_gold.strip() else None
    print(f"Loaded existing preset from {existing_preset_path} "
          f"(top-level keys: {list(parsed.keys())})")
    return text, bronze_silver


# =============================================================================
# Sample packing + budget
# =============================================================================

def compute_sample_budget(skill_context: str, schema_text: str,
                          existing_bronze_silver, source_docs: str = "",
                          schema_constraints: str = "") -> int:
    """Chars left for sample content after fixed parts of the prompt."""
    bs_len = len(existing_bronze_silver) if existing_bronze_silver else 0
    return max(
        0,
        MODEL_INPUT_CHAR_BUDGET
        - len(skill_context)
        - len(schema_text)
        - bs_len
        - len(source_docs)
        - len(schema_constraints)
        - RESERVED_OUTPUT_CHARS
        - RESERVED_OVERHEAD_CHARS,
    )


def pack_samples(sample_items: list, sample_kind: str, budget: int) -> dict:
    """Pack items until the remaining char budget would be exceeded."""
    packed  = []
    running = 2  # array brackets / file separators
    for s in sample_items:
        delta = len(s) + 4
        if running + delta > budget:
            break
        packed.append(s)
        running += delta
    truncated = len(packed) < len(sample_items)

    if sample_kind == "table_rows":
        block = (
            "[\n"
            + ",\n".join("  " + s for s in packed)
            + ("\n... [truncated]" if truncated else "")
            + "\n]"
        )
        fence = "json"
        label = "Sample rows (JSON)"
    else:
        block = (
            "\n\n---\n\n".join(packed)
            + ("\n\n... [truncated additional files]" if truncated else "")
        )
        fence = ""
        label = "Raw sample file contents"

    return {
        "block":        block,
        "fence":        fence,
        "label":        label,
        "packed_count": len(packed),
        "total_count":  len(sample_items),
        "truncated":    truncated,
        "budget":       budget,
    }


# =============================================================================
# Prompt summary (prompts themselves live in the notebook for easy tuning)
# =============================================================================

def print_prompt_summary(system_prompt: str, user_prompt: str) -> None:
    total = len(system_prompt) + len(user_prompt)
    print(f"system prompt: {len(system_prompt):,} chars")
    print(f"user prompt:   {len(user_prompt):,} chars")
    print(f"total:         {total:,} chars  (~{total // 4:,} tokens; "
          f"budget {MODEL_INPUT_CHAR_BUDGET:,} chars)")


# =============================================================================
# Model call + output sanitization
# =============================================================================

_FENCE_RE = re.compile(r"```(?:ya?ml)?\s*\n(.*?)```", re.DOTALL | re.IGNORECASE)


def strip_fences(s: str) -> str:
    """Extract the first fenced block if present anywhere in the response.
    Models sometimes wrap YAML with a prose preamble ('Here is your preset:')
    that a naïve startswith check would miss."""
    m = _FENCE_RE.search(s)
    if m:
        return m.group(1).strip()
    return s.strip()


def yaml_error_context(yaml_text: str, err: YAMLError) -> str:
    """Build a ' at line N, col M: <offending line>' hint from a yaml error."""
    mark = getattr(err, "problem_mark", None)
    if mark is None:
        return ""
    lines = yaml_text.splitlines()
    lineno = mark.line + 1
    snippet = lines[mark.line] if 0 <= mark.line < len(lines) else ""
    return f" at line {lineno}, col {mark.column + 1}: {snippet!r}"


def query_model(w: WorkspaceClient, endpoint: str, messages: list) -> str:
    """Call a serving endpoint, handling Claude/Llama temperature quirks."""
    kwargs = dict(name=endpoint, messages=messages, max_tokens=8000)
    # Claude extended-thinking endpoints reject non-1.0 temperature; other Claude
    # variants accept 0 for determinism; Llama/others take the usual range.
    if "claude-opus" in endpoint or "thinking" in endpoint:
        pass
    elif "claude" in endpoint:
        kwargs["temperature"] = 0.0
    else:
        kwargs["temperature"] = 0.1
    return w.serving_endpoints.query(**kwargs).choices[0].message.content.strip()


# =============================================================================
# Final assembly + validation
# =============================================================================

def build_preset_header(*, model_endpoint: str, source_name: str, source_type: str,
                        raw_sample_path: str, source_table: str,
                        preset_parsed: dict, refined: bool = False) -> str:
    """
    Build the top-of-file comment block from runtime params and the parsed preset YAML.
    Extracts developer email, table names, autoloader path, and gold filters automatically.
    """
    # --- developer email from Databricks cluster tags ---
    developer = ""
    try:
        developer = spark.conf.get("spark.databricks.clusterUsageTags.userEmail", "")
    except Exception:
        pass

    # --- extract structure from the parsed YAML ---
    autoloader_path = ""
    try:
        inputs = preset_parsed.get("autoloader", {}).get("inputs") or []
        # An inputs entry may be a plain path string or a {path, options} mapping
        # (where 'path' may itself be a list). Surface the first concrete path.
        first = inputs[0] if inputs else ""
        if isinstance(first, dict):
            first = first.get("path", "")
        if isinstance(first, list):
            first = first[0] if first else ""
        autoloader_path = first if isinstance(first, str) else ""
    except Exception:
        pass

    bronze_name = ""
    try:
        bronze_name = preset_parsed.get("bronze", {}).get("name", "")
    except Exception:
        pass

    silver_names = []
    try:
        silver_names = [
            t.get("name", "")
            for t in (preset_parsed.get("silver", {}).get("transform") or [])
        ]
    except Exception:
        pass

    gold_entries = []  # [(name, filter_str), ...]
    try:
        for g in (preset_parsed.get("gold") or []):
            gold_entries.append((g.get("name", ""), g.get("filter") or ""))
    except Exception:
        pass

    gold_names = [n for n, _ in gold_entries]

    def _title(slug: str) -> str:
        return " ".join(w.capitalize() for w in slug.replace("_", " ").split())

    # --- title line ---
    ocsf_display = ", ".join(_title(n) for n in gold_names) if gold_names else "(TBD)"
    src_display  = f"{source_name}@{source_type}"
    lines = [f"# {src_display} → OCSF ({ocsf_display})"]

    # --- covers: gold table + filter per entry ---
    if gold_entries:
        covers = [
            f"{_title(name)}: {filt}" if filt else _title(name)
            for name, filt in gold_entries
        ]
        if len(", ".join(covers)) <= 100:
            lines.append(f"# Covers: {', '.join(covers)}")
        else:
            lines.append("# Covers:")
            for c in covers:
                lines.append(f"#   {c}")

    # --- metadata ---
    if developer:
        lines.append(f"# Developer:  {developer}")
    lines.append(f"# Source:     {source_name} / {source_type}")
    raw_path = autoloader_path or raw_sample_path or source_table or "(unspecified)"
    lines.append(f"# Raw path:   {raw_path}")
    if bronze_name:
        lines.append(f"# Bronze:     {bronze_name}")
    if silver_names:
        lines.append(f"# Silver:     {', '.join(silver_names)}")
    if gold_names:
        lines.append(f"# Gold:       {', '.join(gold_names)}")
    date_str    = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    refined_tag = " (refined)" if refined else ""
    lines.append(f"# Generated:  {date_str}{refined_tag}  |  Model: {model_endpoint}")

    return "\n".join(lines) + "\n\n"


_BSG_KEY_RE = re.compile(r"^(bronze|silver|gold):\s*$")


def _split_bsg_sections(text: str) -> tuple:
    """
    Split a preset into (preamble, {key: section_text}) at top-level bronze/silver/gold
    lines. `preamble` is everything before the first of those (identity keys, autoloader,
    header comments). Each section runs from its key line to the next such key (or EOF).
    """
    lines = text.splitlines(keepends=True)
    marks = [(i, m.group(1)) for i, line in enumerate(lines)
             if (m := _BSG_KEY_RE.match(line))]
    if not marks:
        return text, {}
    preamble = "".join(lines[:marks[0][0]])
    sections = {}
    for j, (idx, key) in enumerate(marks):
        end = marks[j + 1][0] if j + 1 < len(marks) else len(lines)
        sections[key] = "".join(lines[idx:end])
    return preamble, sections


def splice_layers(base_text: str, generated_text: str, generated_keys: set) -> str:
    """
    Merge the model's freshly generated layer blocks (`generated_keys`) onto an existing
    preset, preserving the base's preamble and any layers NOT being regenerated. Text-level
    only (the generated block is not parsed here) — `validate_final_yaml` is the parse
    authority on the spliced result. Canonical output order: preamble, bronze, silver, gold.
    """
    base_pre, base_sec = _split_bsg_sections(base_text)
    gen_pre,  gen_sec  = _split_bsg_sections(generated_text)
    missing = set(generated_keys) - set(gen_sec)
    if missing:
        raise ValueError(
            f"Model output is missing expected top-level block(s) {sorted(missing)} for this "
            f"target — got {sorted(gen_sec)}. Inspect the section-6 print, or re-run section 9 "
            f"with corrective feedback."
        )
    first_gen = next((k for k in ("bronze", "silver", "gold") if k in gen_sec), None)
    parts = []
    for k in ("bronze", "silver", "gold"):
        if k in generated_keys and k in gen_sec:
            sec = gen_sec[k]
            if k == first_gen and gen_pre.strip():   # keep any leading comment (e.g. chosen classes)
                sec = gen_pre.rstrip() + "\n" + sec
            parts.append(sec.rstrip() + "\n")
        elif k in base_sec:                          # preserve a layer we are not regenerating
            parts.append(base_sec[k].rstrip() + "\n")
    out = (base_pre.rstrip() + "\n\n") if base_pre.strip() else ""
    out += "\n".join(parts)
    if not out.endswith("\n"):
        out += "\n"
    return out


def assemble_final(*, preset_yaml: str, existing_preset_text, target_layers: str) -> str:
    """
    For a splice mode (silver / silver_gold / gold) with an existing preset, merge the
    newly generated blocks onto the existing preset, preserving earlier layers. Otherwise
    return the model output as-is. The caller prepends any file header.
    """
    if target_layers in _SPLICE_MODES and existing_preset_text is not None:
        return splice_layers(existing_preset_text, preset_yaml, _MODE_KEYS[target_layers])
    return preset_yaml


def validate_final_yaml(final_yaml: str, target_layers: str,
                        existing_preset_text) -> dict:
    """Parse + check required top-level keys based on target_layers. Returns the parsed dict."""
    try:
        parsed = safe_load(final_yaml)
    except YAMLError as e:
        raise RuntimeError(
            f"Generated preset is not valid YAML — refuse to save"
            f"{yaml_error_context(final_yaml, e)}. Parser error: {e}"
        ) from e
    if not isinstance(parsed, dict):
        raise RuntimeError(
            f"Generated preset did not parse to a YAML mapping. Got: {type(parsed).__name__}"
        )
    # Standalone output expects exactly the mode's own keys; a spliced result also carries
    # the earlier layers the base contributed (everything up to the highest generated layer).
    mode_keys = _MODE_KEYS.get(target_layers)
    if not mode_keys:
        expected_keys = None
    elif target_layers in _SPLICE_MODES and existing_preset_text is not None:
        max_rank = max(_LAYER_RANK[k] for k in mode_keys)
        expected_keys = {L for L in ("bronze", "silver", "gold") if _LAYER_RANK[L] <= max_rank}
    else:
        expected_keys = set(mode_keys)
    if expected_keys and not expected_keys.issubset(parsed.keys()):
        missing = expected_keys - set(parsed.keys())
        raise RuntimeError(
            f"Generated preset is missing required top-level keys: {sorted(missing)}. "
            f"Got: {sorted(parsed.keys())}"
        )
    print(f"✓ YAML validated via SafeLoader (top-level keys: {sorted(parsed.keys())})")
    return parsed


def write_preset(output_path: str, final_yaml: str, overwrite: bool) -> None:
    """Persist to a /Workspace/ or /Volumes/ path, with overwrite protection."""
    if not (output_path.startswith("/Workspace/") or output_path.startswith("/Volumes/")):
        raise ValueError("output_path must start with /Workspace/ or /Volumes/")
    if os.path.exists(output_path) and not overwrite:
        raise FileExistsError(
            f"{output_path} already exists and overwrite=false. "
            f"Set the overwrite widget to 'true' to replace it, or pick a new output_path."
        )
    if os.path.exists(output_path) and overwrite:
        print(f"⚠ Overwriting existing file at {output_path}")
    parent = os.path.dirname(output_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(output_path, "w") as f:
        f.write(final_yaml)
    print(f"Wrote {len(final_yaml):,} chars → {output_path}")


print("✓ Sailfish agent helpers loaded")
