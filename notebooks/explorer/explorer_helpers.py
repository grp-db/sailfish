# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish Explorer — Helper Functions
# MAGIC
# MAGIC Loaded via `%run ./explorer_helpers` from `preset_explorer`.
# MAGIC Provides batch equivalents of the core Sailfish transformation functions
# MAGIC and the bronze / silver / gold execution functions used by the explorer.

# COMMAND ----------

import re

from yaml import safe_load
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    broadcast, col as spark_col, explode_outer, from_json, to_json,
    expr as spark_expr
)

spark = SparkSession.getActiveSession()


# =============================================================================
# Batch expression rewriter
# =============================================================================

def _rewrite_expr(e: str) -> str:
    """
    Rewrite expressions that use VARIANT-dependent functions so they work in
    batch/Spark-Connect mode without requiring the VARIANT type.

    - to_json(try_variant_get(col, '$.path' [, 'TYPE'])) → get_json_object(col, '$.path')
      (combined form — Okta/nested patterns wrap try_variant_get in to_json)
    - try_variant_get(col, '$.path', 'ARRAY|MAP|STRUCT<...>') →
        from_json(get_json_object(col, '$.path'), '<lower-type>')
      Preserves complex types so downstream FILTER/TRANSFORM still work.
    - try_variant_get(col, '$.path', 'PRIMITIVE') → get_json_object(col, '$.path')
      Primitive types (STRING/INT/BIGINT/DOUBLE/...) auto-cast from STRING.
    - try_variant_get(col, '$.path') → get_json_object(col, '$.path')  [2-arg form]
    - CAST(... AS VARIANT) → CAST(... AS STRING)
    - to_json(data) → data
    """
    # 1. to_json(try_variant_get(col, 'path', 'type')) → get_json_object(col, 'path')
    e = re.sub(
        r"to_json\(\s*try_variant_get\(([^,]+),\s*('[^']*'),\s*'[^']*'\)\s*\)",
        r"get_json_object(\1, \2)",
        e,
        flags=re.IGNORECASE,
    )
    # 2. to_json(try_variant_get(col, 'path')) → get_json_object(col, 'path')  [2-arg]
    e = re.sub(
        r"to_json\(\s*try_variant_get\(([^,]+),\s*('[^']*')\)\s*\)",
        r"get_json_object(\1, \2)",
        e,
        flags=re.IGNORECASE,
    )

    # 3. try_variant_get(col, 'path', 'TYPE') → type-aware rewrite [3-arg]
    #    - ARRAY/MAP/STRUCT: wrap in from_json so FILTER/TRANSFORM still work
    #    - STRING: get_json_object alone (already STRING)
    #    - Other primitives (INT/BIGINT/DOUBLE/BOOLEAN/etc): wrap in CAST so
    #      strict-type functions like timestamp_millis(INTEGRAL) accept the value
    def _rewrite_3arg(m: "re.Match") -> str:
        col, path, type_str = m.group(1), m.group(2), m.group(3)
        type_lower = type_str.lower().strip()
        if type_lower.startswith(("array<", "map<", "struct<")):
            return f"from_json(get_json_object({col}, {path}), '{type_lower}')"
        if type_lower == "string":
            return f"get_json_object({col}, {path})"
        return f"CAST(get_json_object({col}, {path}) AS {type_str})"

    e = re.sub(
        r"try_variant_get\(([^,]+),\s*('[^']*'),\s*'([^']*)'\)",
        _rewrite_3arg,
        e,
        flags=re.IGNORECASE,
    )
    # 4. try_variant_get(col, 'path') → get_json_object(col, 'path')  [2-arg]
    e = re.sub(
        r"try_variant_get\(([^,]+),\s*('[^']*')\)",
        r"get_json_object(\1, \2)",
        e,
        flags=re.IGNORECASE,
    )
    # 5. to_json(data) → data  (data is already a JSON STRING in batch mode)
    e = re.sub(r"\bto_json\(\s*data\s*\)", "data", e, flags=re.IGNORECASE)
    # 6. CAST(... AS VARIANT) → CAST(... AS STRING)
    e = e.replace("AS VARIANT", "AS STRING")
    return e


def _rewrite_array_index(e: str) -> str:
    """
    Rewrite expr[n] array indexing to get(expr, n) for NULL-safe access.
    Only rewrites when [ is immediately preceded by ) (indexing a function result).
    Uses balanced-paren scanning to find the full array expression boundary.
    """
    if not re.search(r'\)\[\d+\]', e):
        return e

    result = []
    i = 0
    while i < len(e):
        # Detect ')' followed by '[digits]'
        if e[i] == ')':
            ahead = re.match(r'\[(\d+)\]', e[i + 1:])
            if ahead:
                n = ahead.group(1)
                # Build result_str including this closing paren, then find its matching open
                result_str = ''.join(result) + ')'
                depth, k = 0, len(result_str) - 1
                while k >= 0:
                    if result_str[k] == ')':
                        depth += 1
                    elif result_str[k] == '(':
                        depth -= 1
                        if depth == 0:
                            break
                    k -= 1
                # Walk back further to include the function/column name
                p = k - 1
                while p >= 0 and (result_str[p].isalnum() or result_str[p] == '_'):
                    p -= 1
                start = p + 1
                array_expr = result_str[start:]
                result = list(result_str[:start]) + list(f"get({array_expr}, {n})")
                i += 1 + len(ahead.group(0))  # skip past '[n]'
                continue
        result.append(e[i])
        i += 1

    return ''.join(result)


def _rewrite_exprs(exprs: list) -> list:
    return [_rewrite_array_index(_rewrite_expr(e)) for e in exprs]


def _apply_gold_fields_incremental(df: DataFrame, fields: list) -> DataFrame:
    """
    Evaluate gold field expressions in dependency order so each field can
    reference any sibling regardless of YAML declaration order. This mirrors
    Databricks Runtime's lateral column alias resolution that Spark Connect
    doesn't fully honor.

    Flat fields are topologically sorted by inter-field references and applied
    via withColumn. Nested dot-path fields are accumulated and emitted as
    named_struct calls at the end (so they can reference any flat field).
    """
    flat = []     # list of (name, rewritten_expr) in YAML order
    nested = {}   # {top_key: nested_dict_for_generate_struct}

    for f in fields:
        name = f["name"]
        if "expr" in f:
            expr_str = f["expr"]
        elif "literal" in f:
            literal = f["literal"]
            expr_str = f"'{literal}'" if isinstance(literal, str) else str(literal)
        elif "from" in f:
            expr_str = f["from"]
        else:
            raise ValueError(f"Invalid field config {f}")

        expr_str = _rewrite_array_index(_rewrite_expr(expr_str))

        if "." in name:
            populate_nested(nested, name.split("."), expr_str)
        else:
            flat.append((name, expr_str))

    # Topological sort: order flat fields so each comes after its dependencies.
    # A "dependency" is any other flat field name that appears as a whole word
    # inside this field's expression. Cycles fall back to YAML order.
    #
    # IMPORTANT: if a name is ALSO a silver column (e.g. cisco_ios silver has
    # `severity` and gold also defines a `severity` field), references in other
    # gold expressions are treated as silver references — not sibling deps.
    # This matches how presets are typically authored: severity_id does
    # `CAST(severity AS INT)` intending silver's numeric severity, not the
    # gold severity string. Without this filter, topological sort would place
    # gold severity first, overwriting silver severity, and severity_id would
    # see 'Low'/'High'/etc. and fail to cast.
    silver_lower = {c.lower() for c in df.columns}
    flat_names = {n for n, _ in flat}
    deps = {}  # name -> set of sibling field names it references
    for name, expr_str in flat:
        refs = set(re.findall(r"\b[A-Za-z_][A-Za-z0-9_]*\b", expr_str))
        sibling_refs = (refs & flat_names) - {name}
        # Names that also exist as silver columns aren't sibling deps —
        # treat the reference as silver-bound. The withColumn ordering then
        # follows YAML order for these (so severity_id runs before severity
        # is overwritten with the gold mapping).
        deps[name] = {r for r in sibling_refs if r.lower() not in silver_lower}

    # Split into two groups:
    #   batch_fields: no sibling deps. All evaluated against silver in a single
    #                 selectExpr so each one independently sees silver columns.
    #                 Critical for presets where multiple gold fields reference
    #                 the same silver column whose name case-matches a gold
    #                 field (e.g. cloudflare silver `RCode` referenced by gold
    #                 `rcode`, `rcode_id`, `status`, `status_code`,
    #                 `status_detail`). withColumn would overwrite silver RCode
    #                 with the first gold field; selectExpr evaluates all
    #                 against the same input snapshot.
    #   incremental_fields: have sibling deps (e.g. cisco type_uid → activity_id).
    #                       Applied via withColumn in topological order after
    #                       the batch step so siblings are visible.
    batch_fields = [(n, e) for n, e in flat if not deps[n]]
    has_dep = {n for n, _ in flat if deps[n]}

    if batch_fields:
        # Exclude silver columns whose name case-matches a batch gold field name
        # — they'd produce ambiguous duplicate columns in the output. The silver
        # columns are still in the input df (so batch_field expressions can
        # reference them by name); they just don't propagate to the output.
        batch_lower = {n.lower() for n, _ in batch_fields}
        silver_to_keep = [c for c in df.columns if c.lower() not in batch_lower]
        batch_exprs = [f"({expr}) as `{name}`" for name, expr in batch_fields]
        df = df.selectExpr(*silver_to_keep, *batch_exprs)

    # Apply incremental fields one at a time in topological order. At this
    # point, silver case-colliders are gone and batch gold fields are present,
    # so sibling references resolve correctly.
    if has_dep:
        ordered_inc = []
        placed = {n for n, _ in batch_fields}
        remaining = [(n, e) for n, e in flat if n in has_dep]
        progress = True
        while remaining and progress:
            progress = False
            next_remaining = []
            for name, expr_str in remaining:
                if deps[name].issubset(placed):
                    ordered_inc.append((name, expr_str))
                    placed.add(name)
                    progress = True
                else:
                    next_remaining.append((name, expr_str))
            remaining = next_remaining
        # Cycle or unresolved deps — append remaining in YAML order; will
        # surface as a SQL analysis error during display() and the per-table
        # catch will isolate it.
        ordered_inc.extend(remaining)

        for name, expr_str in ordered_inc:
            df = df.withColumn(name, spark_expr(expr_str))

    # Build named_structs for nested fields at the end so they can reference
    # any flat field computed above.
    #
    # Case-collision handling: silver columns whose name (case-insensitively)
    # matches a nested gold top-level key (e.g. silver `actor` / `Policy` vs
    # gold `actor.user.name` / `policy.name` named_struct) get OMITTED from
    # the output projection. They're still available as input to the
    # named_struct expressions during evaluation (gold mappings like
    # `actor.user.uid from: actor` need to read silver's actor), but they
    # don't appear as duplicate columns afterward. Doing both in a single
    # selectExpr avoids Spark Connect's case-insensitive drop matching both
    # the silver and gold versions.
    if nested:
        nested_lower = {n.lower() for n in nested.keys()}
        kept_cols = [c for c in df.columns if c.lower() not in nested_lower]
        struct_exprs = [generate_struct(k, v) for k, v in nested.items()]
        df = df.selectExpr(*kept_cols, *struct_exprs)

    return df


# =============================================================================
# Field expression helpers (mirrors src/dsl.py)
# =============================================================================

def populate_nested(d: dict, parts: list, expr: str):
    if len(parts) == 1:
        d[parts[0]] = expr
    else:
        nested = d.get(parts[0], {})
        populate_nested(nested, parts[1:], expr)
        d[parts[0]] = nested


def generate_struct(k: str, v) -> str:
    if isinstance(v, str):
        return f"{v} as `{k}`"
    elif isinstance(v, dict):
        fields = [generate_struct(k2, v2) for k2, v2 in v.items()]
        return f"struct({', '.join(fields)}) as `{k}`"
    else:
        raise Exception(f"Wrong type for field value: {v}")


def generate_field_exprs(fields: list) -> list:
    """Convert a list of Sailfish field configs to Spark SQL selectExpr strings."""
    new_cols = []
    nested = {}
    for f in fields:
        full_name = f["name"]
        if "expr" in f:
            expr_str = f["expr"]
        elif "literal" in f:
            literal = f["literal"]
            expr_str = f"'{literal}'" if isinstance(literal, str) else str(literal)
        elif "from" in f:
            expr_str = f["from"]
        else:
            raise Exception(f"Invalid field config (must have expr, literal, or from): {f}")

        if "." in full_name:
            populate_nested(nested, full_name.split("."), expr_str)
        else:
            new_cols.append(f"{expr_str} as `{full_name}`")

    for k, v in nested.items():
        new_cols.append(generate_struct(k, v))

    return new_cols


def strip_backticks(c: str) -> str:
    if c and c[0] == "`" and c[-1] == "`":
        return c[1:-1]
    return c


# =============================================================================
# Lookup helpers (mirrors src/dsl.py)
# =============================================================================

def read_lookup(source_conf: dict) -> DataFrame:
    """Read a lookup table or file as a batch DataFrame."""
    source_type = source_conf.get("type", "table")
    path = source_conf.get("path")
    if not path:
        raise Exception("Lookup source must specify 'path'")
    if source_type == "table":
        return spark.read.table(path)
    elif source_type in ("csv", "parquet", "json", "jsonl"):
        fmt = source_conf.get("format", source_type)
        opts = source_conf.get("options", {})
        reader = spark.read.format(fmt)
        if opts:
            reader = reader.options(**opts)
        return reader.load(path)
    else:
        raise Exception(f"Unsupported lookup source type: {source_type}")


# == src/dsl.py DEDUP_WITHIN_RE and dedup_keys (keep identical)
_DEDUP_WITHIN_RE = re.compile(r"^\s*[1-9][0-9]*\s+(second|minute|hour|day|week)s?\s*$", re.IGNORECASE)


def _dedup_keys(dedup_conf) -> list:
    """The dedup key expressions of a silver `dedup:` block; raises ValueError when malformed (as the engine)."""
    if not isinstance(dedup_conf, dict):
        raise ValueError("silver dedup must be a mapping with `key` and `within`")
    key = dedup_conf.get("key")
    keys = [key] if isinstance(key, str) else key
    if not keys or not isinstance(keys, list) or not all(isinstance(k, str) and k.strip() for k in keys):
        raise ValueError("silver dedup.key must be a SQL expression or a non-empty list of them")
    within = dedup_conf.get("within")
    if not isinstance(within, str) or not _DEDUP_WITHIN_RE.match(within):
        raise ValueError(f"silver dedup.within must look like '24 hours' (got {within!r})")
    return keys


def _apply_dedup_batch(df: DataFrame, dedup_conf: dict) -> DataFrame:
    """Batch preview of silver `dedup:` (src/dsl.py apply_dedup), on the rows the transform's filter kept.
    The input is one batch, so every repeat of a key is dropped and an arbitrary copy survives; the
    pipeline only drops repeats within `dedup.within` of bronze ingest time. A NULL or empty key never
    matches. Keys see `data` as VARIANT, as in the pipeline (batch bronze keeps it as JSON text)."""
    keys = _dedup_keys(dedup_conf)
    if "processed_time" not in df.columns:
        raise ValueError("silver dedup needs a `processed_time` column on its input "
                         "(the engine adds it to every Sailfish bronze table)")
    shown = keys
    if dict(df.dtypes).get("data") == "string":
        df = df.selectExpr("*", "try_parse_json(data) AS _dedup_data")
        keys = [re.sub(r"(?<![\w.$'\"`])`?data`?(?![\w'\"`])", "_dedup_data", k) for k in keys]
    key_cols = [f"_dedup_key_{i}" for i in range(len(keys))]
    keyed = df.selectExpr("*", *[f"{k} AS {c}" for k, c in zip(keys, key_cols)])
    for k, c in zip(shown, key_cols):
        type_name = keyed.schema[c].dataType.typeName()
        if type_name in ("variant", "map"):
            raise ValueError(f"silver dedup.key {k!r} is {type_name.upper()}, which Spark can't compare; give it "
                             f"a type, e.g. try_variant_get(data, '$.id', 'STRING') or sha2(to_json(...), 256)")
    missing = " OR ".join(f"{c} IS NULL OR CAST({c} AS STRING) = ''" for c in key_cols)
    keyed = keyed.selectExpr("*", f"CASE WHEN {missing} THEN uuid() END AS _dedup_no_key")
    # Both counts in one job: rows kept = distinct keys + rows with no key.
    stats = keyed.agg(
        spark_expr("count(1)").alias("before"),
        spark_expr(f"count(DISTINCT CASE WHEN _dedup_no_key IS NULL THEN struct({', '.join(key_cols)}) END)")
        .alias("distinct"),
        spark_expr("count(_dedup_no_key)").alias("no_key"),
    ).first()
    dropped = stats["before"] - stats["distinct"] - stats["no_key"]
    print(f"  Dedup on {shown} (within {dedup_conf.get('within')} in the pipeline): "
          f"{dropped} duplicate row(s) dropped of {stats['before']}")
    drop_cols = key_cols + ["_dedup_no_key"] + (["_dedup_data"] if "_dedup_data" in keyed.columns else [])
    return keyed.dropDuplicates(key_cols + ["_dedup_no_key"]).drop(*drop_cols)


def apply_lookups(df: DataFrame, lookups: list) -> DataFrame:
    """Apply one or more lookup joins to a DataFrame."""
    for lookup_conf in lookups:
        lookup_df = read_lookup(lookup_conf["source"])

        join_conf = lookup_conf.get("join", {})
        join_type = join_conf.get("type", "left")
        join_conditions = join_conf.get("on") or join_conf.get(True) or []

        join_exprs = []
        for condition in join_conditions:
            if "=" in condition:
                parts = [p.strip() for p in condition.split("=", 1)]
                main_col = strip_backticks(parts[0].replace("main.", "").strip())
                lkp_col  = strip_backticks(parts[1].replace("lookup.", "").strip())
                join_exprs.append(
                    spark_col(f"main.{main_col}") == spark_col(f"lookup.{lkp_col}")
                )
            else:
                col_name = strip_backticks(condition.strip())
                join_exprs.append(
                    spark_col(f"main.{col_name}") == spark_col(f"lookup.{col_name}")
                )

        join_expr = join_exprs[0]
        for e in join_exprs[1:]:
            join_expr = join_expr & e

        select_cols = lookup_conf.get("select", [])
        prefix = lookup_conf.get("prefix", "")
        lookup_cols = select_cols if select_cols else lookup_df.columns

        if lookup_conf.get("broadcast", False):
            lookup_df = broadcast(lookup_df)

        joined = df.alias("main").join(lookup_df.alias("lookup"), join_expr, join_type)
        main_cols = [spark_col(f"main.{c}").alias(c) for c in df.columns]
        lkp_cols = (
            [spark_col(f"lookup.{c}").alias(f"{prefix}{c}") for c in lookup_cols]
            if prefix
            else [spark_col(f"lookup.{c}") for c in lookup_cols]
        )
        df = joined.select(*main_cols, *lkp_cols)
    return df


# =============================================================================
# Variant explode fallback (mirrors src/dsl.py)
# =============================================================================

def _explode_variant_fallback(df: DataFrame, explode_col: str) -> DataFrame:
    df = df.withColumn("_arr", from_json(to_json(spark_col(explode_col)), "array<string>"))
    df = df.withColumn("_exploded", explode_outer(spark_col("_arr")))
    df = df.withColumn("_exploded", spark_expr("parse_json(_exploded)")).drop("_arr")
    return df


# =============================================================================
# Config loader
# =============================================================================

def load_config(preset_file: str, sample_override: str = "") -> tuple:
    """
    Load a preset YAML and resolve the sample data path.

    Returns:
        (config dict, format string, resolved sample path)
    """
    if not preset_file:
        raise ValueError("Set the 'preset_file' widget to the full path of your preset.yaml")

    with open(preset_file, "r") as f:
        config = safe_load(f)

    if sample_override:
        sample_path = sample_override
    else:
        inputs = config.get("autoloader", {}).get("inputs", [])
        if not inputs:
            raise ValueError("No 'autoloader.inputs' found in preset and no sample_data_path provided")
        # An inputs entry may be a plain path string or a {path, options} mapping
        # (where 'path' may itself be a list). Take the first concrete path to sample.
        first = inputs[0]
        if isinstance(first, dict):
            first = first.get("path", "")
        if isinstance(first, list):
            first = first[0] if first else ""
        if not isinstance(first, str) or not first:
            raise ValueError(f"Could not resolve a sample path from autoloader.inputs[0]: {inputs[0]!r}")
        sample_path = first

    fmt = config.get("autoloader", {}).get("format", "text").lower()

    print(f"Preset  : {config.get('name', '(unnamed)')}")
    print(f"Format  : {fmt}")
    print(f"Sample  : {sample_path}\n")
    print(f"Silver tables : {[t['name'] for t in config.get('silver', {}).get('transform', [])]}")
    print(f"Gold tables   : {[t['name'] for t in config.get('gold', [])]}")

    return config, fmt, sample_path


# =============================================================================
# Diagnostic helpers
# =============================================================================

def _null_summary(df: DataFrame, row_count: int) -> list:
    """Return list of column names where every row is NULL (likely a broken mapping)."""
    if row_count == 0:
        return []
    null_counts = df.selectExpr(*[
        f"sum(case when `{c}` is null then 1 else 0 end)"
        for c in df.columns
    ]).collect()[0]
    return [
        c for c, nc in zip(df.columns, null_counts)
        if nc == row_count and c != "dsl_id"
    ]


# =============================================================================
# Bronze
# =============================================================================

_FMT_MAP = {
    "text": "text", "syslog": "text",
    "json": "json", "jsonl": "json",
    "csv": "csv", "parquet": "parquet",
}

def read_bronze_batch(config: dict, sample_path: str, fmt: str,
                      display_limit: int = 50, input_row_limit: int = 0) -> DataFrame:
    """
    Batch-read sample data and apply bronze preTransform, dsl_id, lookups, and postTransform.

    input_row_limit: if > 0, caps rows at the initial read so downstream transforms and
    lookups run against fewer records — useful for fast iteration on big folders. 0 = no cap.

    Returns:
        bronze DataFrame
    """
    spark_fmt = _FMT_MAP.get(fmt, fmt)
    al_conf = config.get("autoloader", {})
    bronze_conf = config.get("bronze", {})
    load_as_single_variant = bronze_conf.get("loadAsSingleVariant", False)
    body_field = bronze_conf.get("bodyField")

    # Honor per-input Auto Loader options for the sampled path (e.g. a path-specific
    # pathGlobFilter that lives under an inputs[].options block rather than the global
    # autoloader.options). Without this the batch sample reads files the deployed
    # pipeline filters out, skewing schema inference and null-column diagnostics.
    per_input_opts = {}
    for entry in (al_conf.get("inputs") or []):
        if isinstance(entry, dict):
            p = entry.get("path")
            entry_paths = [p] if isinstance(p, str) else (p or [])
            if sample_path in entry_paths and isinstance(entry.get("options"), dict):
                per_input_opts = entry["options"]
                break

    if load_as_single_variant:
        # Mirror Auto Loader's singleVariantColumn behaviour in batch mode.
        # We keep 'data' as a plain STRING (raw JSON) rather than VARIANT because
        # Spark Connect cannot serialise the VARIANT proto type and will throw
        # PySparkValueError("data type ... is not supported") on schema access.
        # All try_variant_get() calls are rewritten to get_json_object() below,
        # which works identically on STRING for display/validation purposes.
        #
        # Apply file-selection options (global first, then per-input — e.g.
        # pathGlobFilter) so the sample matches the files the deployed pipeline
        # ingests. NOTE: .text() ignores CSV parse options (sep/header), so a
        # CSV + loadAsSingleVariant preset cannot be fully parsed in batch mode
        # here — each line is read as one raw string, so positional _cN fields
        # come back NULL. The runtime cloudFiles path parses them correctly;
        # validate such presets against a live run rather than this batch sample.
        reader = spark.read.option("recursiveFileLookup", "true")
        for k, v in (al_conf.get("options") or {}).items():
            reader = reader.option(k, v)
        for k, v in per_input_opts.items():
            reader = reader.option(k, v)
        df = reader.text(sample_path)
        df = df.withColumn("data", spark_col("value"))
    else:
        # Build read options
        read_opts = {"recursiveFileLookup": "true"}
        if fmt in ("json", "jsonl"):
            read_opts["multiLine"] = str(al_conf.get("multiline", "false"))
        elif fmt == "csv":
            read_opts["header"] = "true"
            read_opts["inferSchema"] = "true"
        for k, v in (al_conf.get("options") or {}).items():
            read_opts[k] = v
        # Per-input options override the global ones for this sampled path.
        for k, v in per_input_opts.items():
            read_opts[k] = v

        schema_str = al_conf.get("schema") or (al_conf.get("cloudFiles") or {}).get("schema")
        reader = spark.read.format(spark_fmt).options(**read_opts)
        if schema_str:
            reader = reader.schema(schema_str)

        df = reader.load(sample_path)

    # bodyField: deserialize a binary/string column as JSON → data STRING (batch equiv of VARIANT).
    # Mirrors dsl.py read_bronze_stream. try_variant_get() calls are rewritten to
    # get_json_object() below, so STRING works identically for explorer display/validation.
    if body_field and body_field in df.columns:
        other_cols = [c if c == "_metadata" else f"`{c}`" for c in df.columns if c != body_field]
        df = df.selectExpr(*other_cols, f"CAST(`{body_field}` AS STRING) as data")

    # Cap rows early so preTransform / lookups run against the limited set.
    if input_row_limit and input_row_limit > 0:
        df = df.limit(input_row_limit)
        print(f"  input_row_limit : capped at {input_row_limit} rows before transforms")

    # Materialize _metadata before preTransform — mirrors dsl.py which injects it
    # into the first selectExpr pass so preTransforms can reference _metadata.file_path,
    # _metadata.file_name, etc. In batch mode it is a hidden file-source struct that
    # must be explicitly selected before any selectExpr drops it.
    if "_metadata" not in df.columns:
        df = df.select("*", spark_col("_metadata"))

    # preTransform — rewrite VARIANT-dependent expressions for batch compatibility.
    # Append "_metadata" to the first pass so it survives the user's selectExpr — mirrors
    # dsl.py read_bronze_stream behavior. Without this, the user's 4-column preTransform
    # drops _metadata.
    pre_transforms = bronze_conf.get("preTransform", [])
    if pre_transforms:
        first_pass = list(pre_transforms[0]) if isinstance(pre_transforms[0], list) else [pre_transforms[0]]
        if not any(str(e).strip().strip('"') == "_metadata" for e in first_pass):
            first_pass = first_pass + ["_metadata"]
        pre_transforms = [first_pass] + list(pre_transforms[1:])
    for pt in pre_transforms:
        if isinstance(pt, list):
            df = df.selectExpr(*_rewrite_exprs(pt))
        elif isinstance(pt, str):
            df = df.selectExpr(_rewrite_expr(pt))

    # Auto-inject standard bronze columns — mirrors dsl.py read_bronze_stream.
    auto_exprs = []
    if "date" not in df.columns:
        auto_exprs.append("CAST(time AS DATE) as date")
    if "processed_time" not in df.columns:
        auto_exprs.append("CURRENT_TIMESTAMP() as processed_time")
    if auto_exprs:
        df = df.selectExpr("*", *auto_exprs)

    # dsl_id — hex(unix_micros(event_time)) + suffix.
    # Supports optional bronze.eventId for a deterministic, rerun-stable suffix.
    # Mirrors the defensive CAST(time AS TIMESTAMP) in dsl.py so presets where
    # the preTransform leaves `time` as STRING/DOUBLE still get a valid dsl_id.
    if "dsl_id" not in df.columns:
        event_id_expr = bronze_conf.get("eventId")
        if event_id_expr:
            # Explicit NULL / empty test, as in dsl.py: xxhash64(NULL) is 42, not NULL.
            suffix = _rewrite_expr(f"CASE WHEN nullif(CAST(({event_id_expr}) AS STRING), '') IS NULL THEN lower(randstr(11)) "
                                   f"ELSE substring(cast(xxhash64({event_id_expr}) as string), -11, 11) END")
        else:
            suffix = "lower(randstr(11))"
        df = df.selectExpr(
            "*",
            f"lower(concat(hex(unix_micros(CAST(time AS TIMESTAMP))), {suffix})) as dsl_id"
        )

    # Lookups
    if bronze_conf.get("lookups"):
        df = apply_lookups(df, bronze_conf["lookups"])

    # postTransform
    if bronze_conf.get("postTransform"):
        df = df.selectExpr(*bronze_conf["postTransform"])

    # Drop
    drop_cols = [strip_backticks(c) for c in bronze_conf.get("drop", [])]
    existing_drops = [c for c in drop_cols if c in df.columns]
    if existing_drops:
        df = df.drop(*existing_drops)

    # Enforce standard bronze column order — mirrors dsl.py read_bronze_stream:
    # lineage first, then identity → routing → time → payload → provenance.
    # Extra columns (from lookups etc.) are appended after the standard set.
    payload_col = "data" if (load_as_single_variant or body_field) else "value"
    standard_cols = ["dsl_id", "source", "sourcetype", "time", "date", payload_col, "_metadata", "processed_time"]
    ordered = [c for c in standard_cols if c in df.columns]
    extra_cols = [c for c in df.columns if c not in standard_cols]
    df = df.select(*(ordered + extra_cols))

    row_count = df.count()
    print(f"  Rows    : {row_count}")
    print(f"  Columns : {len(df.columns)} → {df.columns}")
    display(df.limit(display_limit))
    return df


# =============================================================================
# Silver
# =============================================================================

def run_silver(config: dict, bronze_df: DataFrame, display_limit: int = 50,
               table_filter: list = None) -> dict:
    """
    Apply silver transforms from the preset config.

    table_filter: if non-empty, only run the listed silver tables (by name).
    Use to iterate on a single table in a preset that defines multiple.

    Returns:
        dict of {silver_table_name: DataFrame}
    """
    silver_dfs = {}
    tf = set(table_filter or [])

    for tr_conf in config.get("silver", {}).get("transform", []):
        silver_name = tr_conf["name"]
        if tf and silver_name not in tf:
            print(f"  [skipped] silver table '{silver_name}' not in table_filter")
            continue
        print(f"\n{'='*60}")
        print(f"Silver table: {silver_name}")
        print(f"{'='*60}")

        try:
            input_ref = tr_conf.get("input")
            if input_ref and "." in str(input_ref):
                print(f"  Reading from existing table: {input_ref}")
                df = spark.read.table(input_ref)
            else:
                df = bronze_df

            if tr_conf.get("quarantine"):
                # Record-contract rejects: in a pipeline these rows go to the shared quarantine table
                # (sailfish.data_ops.quarantine by default), not a silver table, so gold can't read them.
                print(f"  Quarantine (→ shared quarantine table). Filter: {tr_conf.get('filter')}")
                qdf = df.filter(tr_conf["filter"]) if "filter" in tr_conf else df.limit(0)
                q_count = qdf.count()
                print(f"  Rejected rows: {q_count}" + ("  (none: every row passed the contract)" if q_count == 0 else ""))
                if q_count:
                    display(qdf.limit(display_limit))
                continue

            if tr_conf.get("lookups"):
                df = apply_lookups(df, tr_conf["lookups"])

            if "filter" in tr_conf:
                print(f"  Filter: {tr_conf['filter']}")
                df = df.filter(tr_conf["filter"])

            if "dedup" in tr_conf:   # after the filter, as in the pipeline (src/dsl.py make_silver_table)
                dedup_key = str((tr_conf["dedup"] or {}).get("key") if isinstance(tr_conf["dedup"], dict) else "")
                if re.search(r"(?i)\bdsl_id\b", dedup_key) and not (config.get("bronze") or {}).get("eventId"):
                    print("  ⚠️  dedup.key uses dsl_id but bronze.eventId is not set: dsl_id ends in a random "
                          "suffix, so this de-dups nothing (vault/validate_preset.py rejects it)")
                df = _apply_dedup_batch(df, tr_conf["dedup"])

            temp_fields_conf = (tr_conf.get("utils") or {}).get("temporaryFields", [])
            if temp_fields_conf:
                df = df.selectExpr("*", *_rewrite_exprs(generate_field_exprs(temp_fields_conf)))

            unreferenced_conf = (tr_conf.get("utils") or {}).get("unreferencedColumns", {})
            orig_cols = []
            if unreferenced_conf.get("preserve", False):
                to_omit = [strip_backticks(c) for c in unreferenced_conf.get("omitColumns", [])]
                orig_cols = [f"`{c}`" for c in df.columns if c not in to_omit]
            if "dsl_id" not in orig_cols and "`dsl_id`" not in orig_cols:
                orig_cols.append("dsl_id")

            df = df.selectExpr(*orig_cols, *_rewrite_exprs(generate_field_exprs(tr_conf.get("fields", []))))

            if temp_fields_conf:
                df = df.drop(*[t["name"] for t in temp_fields_conf])

            if "postFilter" in tr_conf:
                df = df.filter(tr_conf["postFilter"])

            row_count = df.count()
            print(f"  Rows    : {row_count}")
            print(f"  Columns : {len(df.columns)}")
            null_fields = _null_summary(df, row_count)
            if null_fields:
                print(f"  ⚠️  All-null fields (check silver mappings): {null_fields}")
            silver_dfs[silver_name] = df
            display(df.limit(display_limit))

        except Exception as e:
            print(f"  ❌ Error processing silver table '{silver_name}': {e}")

    return silver_dfs


# =============================================================================
# OCSF DDL schema loading + validation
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

    print(f"  Loaded OCSF DDL schemas: {len(schemas)} table(s) — {sorted(schemas.keys())}")
    return schemas


_OCSF_REQUIRED_GOLD_FIELDS = {
    "time", "category_uid", "category_name", "class_uid", "class_name",
    "type_uid", "activity_id", "severity_id", "metadata",
}


def validate_ocsf_schema(gold_df, table_name: str, ocsf_schemas: dict) -> None:
    """
    Compare gold DataFrame columns against the expected DDL for `table_name`.
    Prints warnings for extra columns (not in DDL) and missing required fields.
    """
    schema = ocsf_schemas.get(table_name)
    if schema is None:
        print(f"  ⚠️  OCSF schema for '{table_name}' not found in DDL — skipping validation")
        print(f"      Known tables: {sorted(ocsf_schemas.keys())}")
        return

    actual   = set(gold_df.columns)
    allowed  = set(schema)
    extra    = actual - allowed
    missing_required = (_OCSF_REQUIRED_GOLD_FIELDS & allowed) - actual

    if not extra and not missing_required:
        print(f"  ✓ OCSF schema: all {len(actual)} column(s) match DDL")
        return

    if extra:
        print(f"  ❌ OCSF schema: {len(extra)} column(s) NOT in DDL (will fail on Delta write): {sorted(extra)}")
    if missing_required:
        print(f"  ⚠️  OCSF schema: {len(missing_required)} required field(s) missing: {sorted(missing_required)}")


# =============================================================================
# Gold
# =============================================================================

def run_gold(config: dict, silver_dfs: dict, display_limit: int = 50,
             table_filter: list = None, ocsf_schemas: dict = None):
    """
    Apply gold table mappings from the preset config and display each.

    table_filter: if non-empty, only run the listed gold tables (by name).
    ocsf_schemas: if provided (from load_ocsf_ddl_schemas), validate each gold
                  DataFrame against its DDL column list after display.
    """
    tf = set(table_filter or [])

    for tr_conf in config.get("gold", []):
        gold_name = tr_conf["name"]
        if tf and gold_name not in tf:
            print(f"  [skipped] gold table '{gold_name}' not in table_filter")
            continue
        print(f"\n{'='*60}")
        print(f"Gold table: {gold_name}")
        print(f"{'='*60}")

        try:
            input_ref = tr_conf.get("input")
            if input_ref and "." in str(input_ref):
                print(f"  Reading from existing table: {input_ref}")
                df = spark.read.table(input_ref)
            elif input_ref and input_ref in silver_dfs:
                df = silver_dfs[input_ref]
            elif input_ref:
                # Named input that matches no silver transform — surface it instead of
                # silently falling back to an arbitrary silver DataFrame.
                print(f"  ⚠️  gold '{gold_name}': input '{input_ref}' not found in silver "
                      f"transforms ({', '.join(silver_dfs.keys()) or 'none'}) — skipping")
                continue
            elif silver_dfs:
                # No input specified — default to the sole/first silver DataFrame.
                df = next(iter(silver_dfs.values()))
            else:
                print(f"  ⚠️  No silver DataFrame found for input '{input_ref}' — skipping")
                continue

            if "filter" in tr_conf:
                print(f"  Filter: {tr_conf['filter']}")
                df = df.filter(tr_conf["filter"])

            explode_col = tr_conf.get("explode")
            if explode_col:
                field = next((f for f in df.schema.fields if f.name == explode_col), None)
                is_variant = field is not None and "variant" in str(field.dataType).lower()
                if is_variant:
                    tvf = getattr(getattr(spark, "tvf", None), "variant_explode_outer", None)
                    lateral_join = getattr(df, "lateralJoin", None)
                    if tvf is not None and lateral_join is not None:
                        try:
                            exploded_tbl = tvf(spark_col(explode_col))
                            df = df.lateralJoin(exploded_tbl, how="left_outer")
                            df = df.withColumnRenamed("value", "_exploded").drop("pos", "key")
                        except Exception:
                            df = _explode_variant_fallback(df, explode_col)
                    else:
                        df = _explode_variant_fallback(df, explode_col)
                else:
                    df = df.withColumn("_exploded", explode_outer(spark_col(explode_col)))

            # Evaluate gold fields incrementally with withColumn so each field
            # can reference previously-computed siblings (e.g. type_uid using
            # activity_id when activity_id is defined later in the YAML). This
            # mirrors Databricks Runtime's lateral column alias resolution that
            # Spark Connect doesn't fully honor.
            #
            # Flat fields: applied via withColumn one at a time.
            # Nested fields (dot-paths like metadata.product.name): accumulated
            # and built into named_structs at the end.
            df = _apply_gold_fields_incremental(df, tr_conf.get("fields", []))

            # Final projection: dsl_id + gold field names in declaration order.
            final_cols = []
            if "dsl_id" in df.columns:
                final_cols.append("dsl_id")
            for f in tr_conf.get("fields", []):
                top_name = f["name"].split(".")[0]
                if top_name not in final_cols:
                    final_cols.append(top_name)
            df = df.select(*final_cols)

            if "postFilter" in tr_conf:
                df = df.filter(tr_conf["postFilter"])

            row_count = df.count()
            if row_count == 0:
                print(f"  ⚠️  0 rows — filter may be too restrictive")
            else:
                print(f"  Rows    : {row_count}")
                null_fields = _null_summary(df, row_count)
                if null_fields:
                    print(f"  ⚠️  All-null fields (check gold mappings): {null_fields}")
            print(f"  Columns : {len(df.columns)}")
            display(df.limit(display_limit))
            if ocsf_schemas:
                validate_ocsf_schema(df, gold_name, ocsf_schemas)

        except Exception as e:
            print(f"  ❌ Error processing gold table '{gold_name}': {e}")


print("✓ Sailfish explorer helpers loaded")
