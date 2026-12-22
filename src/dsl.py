"""
Sailfish - Core Logic

Built with 💜 by Databricks Forward Deployed Engineering

Copyright © Databricks, Inc.
"""

import re
from yaml import safe_load
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import broadcast, col as spark_col, explode_outer, from_json, to_json, expr
from typing import Optional, Dict, Any, List, Tuple, Union
from utils import substitute_secrets, sanitize_string_for_flow_name


def load_config_file(config_file: str):
    if not config_file:
        raise Exception("No config file name provided")
    with open(config_file, "r") as f:
        config_data = safe_load(f)
    if not config_data:
        raise Exception(f"Can't read config file {config_file}" )

    return config_data


BRONZE_FLOW_PREFIX = "bronze_"
# A pinned flow_name must look like a name the engine itself generates: "bronze_" + the
# sanitizer's output (alphanumeric runs joined by single "_", no leading/trailing "_").
_PINNED_FLOW_NAME_RE = re.compile(r"bronze_[A-Za-z0-9]+(?:_[A-Za-z0-9]+)*")   # use fullmatch

# Keys allowed in an autoloader.inputs mapping. Anything else is rejected: a typo such as
# "flowName" would otherwise be ignored silently and the input would get a new flow name,
# re-ingesting its whole source — the exact failure flow_name exists to prevent.
INPUT_ENTRY_KEYS = {"path", "options", "flow_name"}

# One expanded input: (path, per-input Auto Loader options, flow key).
BronzeInput = Tuple[str, Optional[Dict[str, Any]], str]


def bronze_flow_key(path: str, flow_name: Optional[str] = None) -> str:
    """The key a bronze input's stream state is stored under.

    SDP registers the flow as ``bronze_<key>``; SSS checkpoints to
    ``{checkpoints_location}/bronze-<key>``. By default the key is derived from the path
    (``sanitize_string_for_flow_name``). A pinned ``flow_name`` — the SDP flow name as it appears in the
    pipeline event log (``bronze_...``, optionally ``<catalog>.<schema>.``-qualified) — overrides that, so a
    pipeline keeps its existing checkpoint even if the derivation changes (e.g. the
    sanitizer window widening from 20 to 64 chars). It is not a way to change a running
    input's path — Auto Loader doesn't support a new source path under an old checkpoint.
    """
    if flow_name is None:
        return sanitize_string_for_flow_name(path)
    # UC pipelines show flow names qualified with the pipeline's default catalog/schema
    # (<catalog>.<schema>.bronze_...); the flow itself is registered with the bare name.
    bare = flow_name.rsplit(".", 1)[-1] if isinstance(flow_name, str) else flow_name
    if not isinstance(bare, str) or not _PINNED_FLOW_NAME_RE.fullmatch(bare):
        raise ValueError(
            f"autoloader.inputs flow_name {flow_name!r} for {path!r} must be the SDP flow "
            f"name from the event log — 'bronze_' followed by letters, digits and single "
            f"underscores, optionally qualified as <catalog>.<schema>.bronze_... "
            f"(e.g. 'bronze_feed1_category_x')"
        )
    return bare[len(BRONZE_FLOW_PREFIX):]


def normalize_input(entry: Union[str, Dict[str, Any]]) -> List[Tuple[str, Optional[Dict[str, Any]], Optional[str]]]:
    """Normalize an ``autoloader.inputs`` entry into a list of ``(path, options, flow_name)``.

    An entry may be:
      • a plain string path — options come solely from ``autoloader.options``;
      • a mapping ``{path: <str>, options: {...}, flow_name: <str>}`` — one path with
        per-input options and/or a pinned flow name; or
      • a mapping ``{path: [<str>, ...], options: {...}}`` — several paths that
        share one ``options`` block (avoids repeating the same options per path).

    ``options`` is optional and is passed to ``read_bronze_stream`` as ``add_opts``,
    which merges on top of ``autoloader.options`` (highest precedence), so it
    overrides or extends the global options for those paths only. One tuple is
    returned per path so each path remains its own bronze stream/flow (with its
    own checkpoint) — a list under one ``options`` block is purely YAML sugar, not
    a single merged stream.

    ``flow_name`` is optional and pins the bronze flow name (see ``bronze_flow_key``).
    It names exactly one stream, so it is only allowed when ``path`` is a single string.

    This lets a single preset route different input paths to different Auto Loader
    options — e.g. a ``pathGlobFilter`` on mixed feeds while other pure feeds
    ingest unfiltered — while still writing to one shared bronze table.
    """
    if isinstance(entry, str):
        return [(entry, None, None)]
    if isinstance(entry, dict):
        unknown = sorted(map(str, set(entry) - INPUT_ENTRY_KEYS))
        if unknown:
            raise ValueError(
                f"autoloader.inputs entry has unknown key(s) {unknown} — allowed: "
                f"{sorted(INPUT_ENTRY_KEYS)}: {entry!r}"
            )
        raw_path = entry.get("path")
        opts = entry.get("options")
        flow_name = entry.get("flow_name")
        if "flow_name" in entry and flow_name is None:
            # A blank "flow_name:" loads as None — refuse it rather than silently fall back
            # to the derived name (a new flow that re-ingests the source).
            raise ValueError(f"autoloader.inputs entry 'flow_name' is empty: {entry!r}")
        if opts is not None and not isinstance(opts, dict):
            raise ValueError(
                f"autoloader.inputs entry 'options' must be a mapping, "
                f"got {type(opts).__name__}: {entry!r}"
            )
        if isinstance(opts, dict) and "flow_name" in opts:
            # Nested one level too deep: it would be passed to Auto Loader as a reader option
            # and the input would get a derived (new) flow name.
            raise ValueError(
                f"autoloader.inputs entry has 'flow_name' under 'options' — move it up next to "
                f"'path': {entry!r}"
            )
        if isinstance(raw_path, str):
            paths = [raw_path]
        elif isinstance(raw_path, list):
            paths = raw_path
            if flow_name is not None:
                raise ValueError(
                    f"autoloader.inputs entry 'flow_name' names one stream, but 'path' is a "
                    f"list — split it into one entry per path, each with its own flow_name: {entry!r}"
                )
        else:
            paths = []
        if not paths or not all(isinstance(p, str) and p for p in paths):
            raise ValueError(
                f"autoloader.inputs entry 'path' must be a non-empty string or a "
                f"non-empty list of non-empty strings: {entry!r}"
            )
        return [(p, opts, flow_name) for p in paths]
    raise ValueError(
        f"autoloader.inputs entry must be a string or a mapping, "
        f"got {type(entry).__name__}: {entry!r}"
    )


def expand_inputs(inputs: List[Union[str, Dict[str, Any]]]) -> List[BronzeInput]:
    """Expand every ``autoloader.inputs`` entry into a flat list of ``(path, options, key)``
    — one per path — for the pipeline runners to turn into bronze streams/flows. ``key``
    is ``bronze_flow_key``: SDP names the flow ``bronze_<key>``, SSS checkpoints to
    ``bronze-<key>``.

    Beyond ``normalize_input``, this enforces cross-entry safety at runtime. Two inputs
    that are the same path, or whose keys (derived or pinned) are equal, would silently
    share a checkpoint (SSS) or register a duplicate flow name (SDP), corrupting state or
    failing the pipeline. We raise here rather than let that happen — the vault validator
    catches the same issue pre-deploy, but this protects runs that skip the validator.
    Keys are compared case-insensitively: SDP lowercases flow names, so keys that differ
    only in case are the same flow. SSS checkpoint paths are case-sensitive, but the rule
    is enforced for SSS too so presets stay portable between runners.
    """
    triples = []
    for entry in inputs:
        triples.extend(normalize_input(entry))
    seen_paths: set = set()
    keys: Dict[str, str] = {}
    out: List[BronzeInput] = []
    for path, opts, flow_name in triples:
        if path in seen_paths:
            raise ValueError(f"autoloader.inputs: duplicate path {path!r}")
        seen_paths.add(path)
        key = bronze_flow_key(path, flow_name)
        key_ci = key.lower()
        if key_ci in keys:
            raise ValueError(
                f"autoloader.inputs: {keys[key_ci]!r} and {path!r} both resolve to flow name "
                f"'{BRONZE_FLOW_PREFIX}{key}' (flow names are case-insensitive) — make their "
                f"trailing path segments distinct, or fix the pinned flow_name"
            )
        keys[key_ci] = path
        out.append((path, opts, key))
    return out



default_autoloader_options = {
    # "cloudFiles.useNotifications": "true",
    "cloudFiles.inferColumnTypes": "true",

}

def get_al_opts(fmt: str, al_conf: Optional[Dict[str, Any]] = None) -> Dict[str, str]:
    if not al_conf:
        al_conf = {}
    if fmt == "json":
        return {"cloudFiles.format": "json", "multiLine": al_conf.get("multiline", "false")}
    elif fmt == "jsonl":
        return {"cloudFiles.format": "json"}
    return {"cloudFiles.format": fmt}


def read_bronze_stream(config: Dict[str, Any], input: str, add_opts: Optional[dict] = None) -> DataFrame:
    al_conf = config['autoloader']
    al_opts = default_autoloader_options | get_al_opts(al_conf['format'].lower(), al_conf)
    bronze_conf = config.get('bronze', {})
    if bronze_conf.get('loadAsSingleVariant', False):
        al_opts["singleVariantColumn"] = "data"
    clf_opts = {}
    schema = ""
    for k, v in (al_conf.get("cloudFiles") or {}).items():
        if k == "schemaHintsFile":
            # TODO: support schemaHintsFile — read the file and pass its contents as
            # cloudFiles.schemaHints. Until then, warn instead of silently ignoring it.
            print(f"  ⚠️  cloudFiles.schemaHintsFile is not yet supported and is being ignored "
                  f"(value: {v}). Use inline cloudFiles.schemaHints for now.")
            continue
        if k == "schema":
            schema = v
        else:
            clf_opts[f"cloudFiles.{k}"] = v
    al_opts = al_opts | clf_opts | (al_conf.get("options", {})) | (add_opts or {})
    al_opts = substitute_secrets(al_opts)
    print(f"Reading from {input} with options {al_opts}")
    reader = SparkSession.getActiveSession().readStream.format("cloudFiles").options(**al_opts)
    if "schema" in al_conf:
        schema = al_conf['schema']
    if al_conf.get("schemaFile"):
        # TODO: support schemaFile — read the file and use its contents as the reader
        # schema. Until then, warn instead of silently ignoring it.
        print(f"  ⚠️  autoloader.schemaFile is not yet supported and is being ignored "
              f"(value: {al_conf['schemaFile']}). Provide an inline 'schema' for now.")
    if schema:
        reader = reader.schema(schema)
    df = reader.load(input)

    # bodyField: deserialize a binary/string column as JSON → data: VARIANT.
    # Parallel to loadAsSingleVariant but for formats (e.g. Avro) where a single
    # field contains the JSON payload rather than the whole file being the payload.
    body_field = bronze_conf.get('bodyField')
    if body_field:
        other_cols = [c if c == "_metadata" else f"`{c}`" for c in df.columns if c != body_field]
        df = df.selectExpr(*other_cols, f"parse_json(CAST(`{body_field}` AS STRING)) as data")

    pre_transforms = bronze_conf.get('preTransform', [])
    if pre_transforms:
        # Auto-inject _metadata into the first preTransform pass.
        # _metadata is a hidden Auto Loader column not included in "*" — it must be
        # explicitly selected before any selectExpr, or it's gone from the DF.
        # Guard against users who already declare it manually.
        first_pass = list(pre_transforms[0])
        if not any(e.strip().strip('"') == "_metadata" for e in first_pass):
            first_pass = first_pass + ["_metadata"]
        pre_transforms = [first_pass] + list(pre_transforms[1:])
    for pt in pre_transforms:
        df = df.selectExpr(*pt)

    # Auto-inject standard bronze columns — engine always provides these so preset
    # authors don't have to. Guards prevent duplicates if a preset declares them manually.
    is_json = bronze_conf.get('loadAsSingleVariant', False) or bool(bronze_conf.get('bodyField'))
    auto_exprs = []
    if "date" not in df.columns:
        auto_exprs.append("CAST(time AS DATE) as date")
    if "processed_time" not in df.columns:
        auto_exprs.append("CURRENT_TIMESTAMP() as processed_time")
    if auto_exprs:
        df = df.selectExpr("*", *auto_exprs)

    # dsl_id: hex(unix_micros(event_time)) + 11-char suffix.
    # Uses event time (not processing time) so the ID is lexicographically sortable by event time.
    # If bronze.eventId is set, the suffix is deterministic (xxhash64 of the source event identifier),
    # making dsl_id stable across pipeline reruns for sources that emit a native event UID.
    # Falls back to randstr(11) when eventId is absent, or NULL / empty for a row. The test is explicit:
    # xxhash64(NULL) is the seed 42, not NULL, so a coalesce on the hash would never fall back.
    if "dsl_id" not in df.columns:
        event_id_expr = bronze_conf.get("eventId")
        if event_id_expr:
            suffix = (f"CASE WHEN nullif(CAST(({event_id_expr}) AS STRING), '') IS NULL THEN lower(randstr(11)) "
                      f"ELSE substring(cast(xxhash64({event_id_expr}) as string), -11, 11) END")
        else:
            suffix = "lower(randstr(11))"
        # Defensive CAST(time AS TIMESTAMP): if a preset's preTransform leaves
        # `time` as STRING (e.g. from from_unixtime which returns STRING) or DOUBLE
        # (epoch seconds), the cast normalizes it before unix_micros. No-op when
        # `time` is already TIMESTAMP. NULL-safe: CAST(NULL AS TIMESTAMP) → NULL.
        df = df.selectExpr(
            "*",
            f"lower(concat(hex(unix_micros(CAST(time AS TIMESTAMP))), {suffix})) as dsl_id"
        )

    # Apply lookups if configured
    lookups = bronze_conf.get('lookups', [])
    if lookups:
        df = apply_lookups(df, lookups)

    # Optional: transform after lookups (i.e. build named_struct from lookup columns)
    post_transforms = bronze_conf.get('postTransform', [])
    if post_transforms:
        df = df.selectExpr(*post_transforms)

    # Optional: drop columns by name (i.e. after building a struct from lookup columns)
    drop_cols = bronze_conf.get('drop', [])
    if drop_cols:
        drop_cols = [strip_backticks(c) for c in drop_cols]
        existing = [c for c in drop_cols if c in df.columns]
        if existing:
            df = df.drop(*existing)

    # Enforce standard bronze column order: lineage first, then identity → routing → time → payload → provenance.
    # Extra columns (from lookups etc.) are appended after the standard set.
    payload_col = "data" if (is_json or "data" in df.columns) else "value"
    standard_cols = ["dsl_id", "source", "sourcetype", "time", "date", payload_col, "_metadata", "processed_time"]
    ordered = [c for c in standard_cols if c in df.columns]
    extra_cols = [c for c in df.columns if c not in standard_cols]
    df = df.select(*(ordered + extra_cols))

    return df


def populate_nested(d: Dict[str, Any], parts: List[str], expr: str):
    if len(parts) == 1:
        d[parts[0]] = expr
    else:
        nested = d.get(parts[0], {})
        populate_nested(nested, parts[1:], expr)
        d[parts[0]] = nested


def generate_struct(k: str, v: Union[Dict[str, Any], str]) -> str:
    if isinstance(v, str):
        return f"{v} as `{k}`"
    elif isinstance(v, dict):
        fields = [generate_struct(k, v) for k, v in v.items()]
        return f"struct({', '.join(fields)}) as `{k}`"
    else:
        raise Exception(f"Wrong type for {v}")


def generate_field_exprs(fields: List[Dict[str, Any]]) -> List[str]:
    new_cols = []
    nested = {}
    for f in fields:
        full_name = f['name']
        expr = ""
        if "expr" in f:
            expr = f['expr']
        elif "literal" in f:
            literal = f['literal']
            if isinstance(literal, str):
                expr = f"'{literal}'"
            else:
                expr = literal
        elif "from" in f:
            expr = f['from']
        else:
            raise Exception(f"Invalid field config {f}")

        if '.' in full_name:
            populate_nested(nested, full_name.split('.'), expr)
        else:
            new_cols.append(f"{expr} as `{full_name}`")

    for k, v in nested.items():
        new_cols.append(generate_struct(k, v))

    return new_cols


def strip_backticks(c: str) -> str:
    if c and c[0] == '`' and c[-1] == '`':
        return c[1:-1]
    return c


def read_lookup(source_conf: Dict[str, Any]) -> DataFrame:
    """
    Read a lookup table or file.
    
    Args:
        source_conf: Configuration dict with 'type', 'path', optionally 'format' and 'options'
    
    Returns:
        DataFrame: The lookup DataFrame (batch read, not streaming)
    """
    source_type = source_conf.get('type', 'table')
    path = source_conf.get('path')
    
    if not path:
        raise Exception("Lookup source must specify 'path'")
    
    spark = SparkSession.getActiveSession()
    
    if source_type == 'table':
        # Read as table (supports fully qualified names: catalog.database.table)
        return spark.read.table(path)
    elif source_type in ['csv', 'parquet', 'json', 'jsonl']:
        # Read as file
        format_type = source_conf.get('format', source_type)
        options = source_conf.get('options', {})
        
        reader = spark.read.format(format_type)
        if options:
            reader = reader.options(**options)
        
        return reader.load(path)
    else:
        raise Exception(f"Unsupported lookup source type: {source_type}")


def apply_lookups(df: DataFrame, lookups: List[Dict[str, Any]]) -> DataFrame:
    """
    Apply one or more lookup joins to a DataFrame.
    
    Args:
        df: Main DataFrame (streaming or batch)
        lookups: List of lookup configurations
    
    Returns:
        DataFrame: DataFrame with lookup columns added
    """
    result_df = df
    
    for lookup_conf in lookups:
        lookup_name = lookup_conf.get('name', 'unnamed')
        
        # Read lookup table/file (batch read)
        try:
            lookup_df = read_lookup(lookup_conf['source'])
        except Exception as e:
            raise Exception(f"Failed to read lookup '{lookup_name}': {str(e)}")
        
        # Build join condition
        join_conf = lookup_conf.get('join', {})
        if not join_conf:
            raise Exception(
                f"Lookup '{lookup_name}' must specify a 'join' section with 'on' conditions. "
                f"Available keys in lookup config: {list(lookup_conf.keys())}"
            )
        
        join_type = join_conf.get('type', 'left')
        
        # Handle YAML boolean issue: 'on' is interpreted as True in YAML
        # Try 'on' first (if quoted as "on" in YAML), then True (if unquoted)
        # Note: Users should quote 'on' as "on" in YAML to avoid this issue
        join_conditions = join_conf.get('on') or join_conf.get(True) or []
        
        # If join_conditions is a list of dicts (from YAML parsing issue), convert to simple format
        if join_conditions and isinstance(join_conditions, list) and len(join_conditions) > 0:
            if isinstance(join_conditions[0], dict):
                # Convert from [{'left': 'source', 'right': 'source'}, ...] format
                # This happens when YAML parses the list incorrectly
                # Extract the 'left' or 'right' value (they should be the same for simple format)
                join_conditions = [item.get('left') or item.get('right') for item in join_conditions if isinstance(item, dict)]
        
        if not join_conditions:
            raise Exception(
                f"Lookup '{lookup_name}' must specify join conditions in 'join.on'. "
                f"Note: In YAML, 'on:' must be quoted as '\"on\":' to avoid being interpreted as boolean True. "
                f"Found join config: {join_conf}"
            )
        
        # Parse join conditions using Spark Column API for better type safety
        join_exprs = []
        lookup_join_cols = []  # lookup-side key columns, kept when narrowing for distinct
        for condition in join_conditions:
            if '=' in condition:
                # Format: "main.column = lookup.column"
                parts = [p.strip() for p in condition.split('=', 1)]  # Split on first '=' only
                if len(parts) != 2:
                    raise Exception(f"Invalid join condition format: {condition}. Expected 'main.column = lookup.column'")
                
                main_col_expr = parts[0].replace('main.', '').strip()
                lookup_col_expr = parts[1].replace('lookup.', '').strip()
                
                # Validate columns exist
                main_col_name = strip_backticks(main_col_expr)
                lookup_col_name = strip_backticks(lookup_col_expr)
                
                if main_col_name not in result_df.columns:
                    raise Exception(f"Join condition error in lookup '{lookup_name}': column '{main_col_name}' not found in main DataFrame")
                if lookup_col_name not in lookup_df.columns:
                    raise Exception(f"Join condition error in lookup '{lookup_name}': column '{lookup_col_name}' not found in lookup DataFrame")
                
                # Build Column expression using spark_col() with explicit alias references
                join_exprs.append(spark_col(f"main.{main_col_name}") == spark_col(f"lookup.{lookup_col_name}"))
                lookup_join_cols.append(lookup_col_name)
            else:
                # Simple format: just column name (assumes same name in both tables)
                col_name = strip_backticks(condition.strip())
                
                if col_name not in result_df.columns:
                    raise Exception(
                        f"Join condition error in lookup '{lookup_name}': column '{col_name}' not found in main DataFrame. "
                        f"Available columns: {result_df.columns}"
                    )
                if col_name not in lookup_df.columns:
                    raise Exception(
                        f"Join condition error in lookup '{lookup_name}': column '{col_name}' not found in lookup DataFrame. "
                        f"Available columns: {lookup_df.columns}"
                    )
                
                # For same column name, use spark_col() with explicit aliases to avoid ambiguity
                join_exprs.append(spark_col(f"main.{col_name}") == spark_col(f"lookup.{col_name}"))
                lookup_join_cols.append(col_name)
        
        # Combine multiple conditions with AND
        if len(join_exprs) == 1:
            join_expr = join_exprs[0]
        else:
            join_expr = join_exprs[0]
            for expr in join_exprs[1:]:
                join_expr = join_expr & expr
        
        # Determine which lookup columns to include (keep original names for join, prefix after)
        select_cols = lookup_conf.get('select', [])
        prefix = lookup_conf.get('prefix', '')
        
        # Validate selected columns exist in lookup
        if select_cols:
            for col_name in select_cols:
                if col_name not in lookup_df.columns:
                    raise Exception(f"Lookup '{lookup_name}': column '{col_name}' not found in lookup DataFrame. Available columns: {lookup_df.columns}")
            lookup_cols_to_join = select_cols
        else:
            # Include all lookup columns
            lookup_cols_to_join = lookup_df.columns
        
        # Optional: collapse duplicate lookup rows before joining.
        # When the lookup table has more than one row per join key because of
        # columns you do NOT select, a join fans out each main row into multiple
        # output rows. Setting `distinct: true` narrows the lookup to just the
        # join key(s) + selected columns and de-duplicates, eliminating the
        # fan-out. Deterministic because identical rows collapse (no arbitrary pick).
        # Off by default: without the flag the join is unchanged.
        if lookup_conf.get('distinct', False):
            distinct_cols = list(dict.fromkeys(lookup_join_cols + lookup_cols_to_join))
            lookup_df = lookup_df.select(*distinct_cols).distinct()

        # Apply broadcast hint for small lookups (optional, can be configured)
        if lookup_conf.get('broadcast', False):
            lookup_df = broadcast(lookup_df)
        
        # Perform join (stream-static join for streaming DataFrames)
        # Spark automatically handles stream-static joins when joining streaming with batch DataFrame
        # Use aliases to avoid column name conflicts
        main_df_alias = result_df.alias("main")
        lookup_df_alias = lookup_df.alias("lookup")
        
        # Stream-static joins support only inner and left-outer (with the stream on the
        # left). right/full-outer fail at runtime on a streaming source, so reject them
        # here with a clear message instead of deep inside Spark. Batch/explorer runs
        # (static DataFrame) still allow all four join types.
        if join_type in ('right', 'full') and result_df.isStreaming:
            raise Exception(
                f"Lookup '{lookup_name}': join type '{join_type}' is not supported on a "
                f"streaming source — Spark stream-static joins allow only 'inner' and 'left'. "
                f"Use 'left' or 'inner' (or restructure the lookup)."
            )

        if join_type == 'left':
            joined_df = main_df_alias.join(lookup_df_alias, join_expr, 'left')
        elif join_type == 'inner':
            joined_df = main_df_alias.join(lookup_df_alias, join_expr, 'inner')
        elif join_type == 'right':
            joined_df = main_df_alias.join(lookup_df_alias, join_expr, 'right')
        elif join_type == 'full':
            joined_df = main_df_alias.join(lookup_df_alias, join_expr, 'full')
        else:
            raise Exception(f"Unsupported join type: {join_type}. Must be one of: left, inner, right, full")
        
        # After join, select main columns and lookup columns with prefix
        main_cols = [spark_col(f"main.{col}").alias(col) for col in result_df.columns]
        if prefix:
            lookup_cols = [spark_col(f"lookup.{col}").alias(f"{prefix}{col}") for col in lookup_cols_to_join]
        else:
            lookup_cols = [spark_col(f"lookup.{col}") for col in lookup_cols_to_join]
        
        result_df = joined_df.select(*main_cols, *lookup_cols)
    
    return result_df


# ── Bronze to silver de-duplication (opt-in, per silver transform) ────────────
# `dedup: {key: <expr | [exprs]>, within: "<N> <unit>"}` drops a row whose key was already seen within
# `within` of bronze ingest time (processed_time). It runs after the transform's lookups and filter, so
# its state only holds rows the transform keeps and a copy that fails the record contract can't claim a
# valid copy's key. Watermarking on processed_time, not event `time`, means an event's age never matters,
# only when bronze received it. A row ingested more than `within` behind rows already processed is
# dropped as late: make_silver_table replays the bronze snapshot in processed_time order
# (withEventTimeOrder), and `within` must exceed the longest bronze batch. A NULL or empty key never
# matches. A key is remembered for at least `within` (about 2x in practice). Adding, removing or changing
# dedup on a running silver stream changes its state: bump metadata.log_version and full refresh silver
# (docs/sailfish_features/deduplication.md, checkpoint-management.md).
DEDUP_WATERMARK_COL = "processed_time"
# == vault/validate_preset.py and notebooks/explorer/explorer_helpers.py (keep the three identical)
DEDUP_WITHIN_RE = re.compile(r"^\s*[1-9][0-9]*\s+(second|minute|hour|day|week)s?\s*$", re.IGNORECASE)


def dedup_keys(dedup_conf: Any) -> List[str]:
    """The dedup key expressions of a silver `dedup:` block; raises ValueError when malformed."""
    if not isinstance(dedup_conf, dict):
        raise ValueError("silver dedup must be a mapping with `key` and `within`")
    key = dedup_conf.get("key")
    keys = [key] if isinstance(key, str) else key
    if not keys or not isinstance(keys, list) or not all(isinstance(k, str) and k.strip() for k in keys):
        raise ValueError("silver dedup.key must be a SQL expression or a non-empty list of them")
    within = dedup_conf.get("within")
    if not isinstance(within, str) or not DEDUP_WITHIN_RE.match(within):
        raise ValueError(f"silver dedup.within must look like '24 hours' (got {within!r})")
    return keys


def apply_dedup(df: DataFrame, dedup_conf: Dict[str, Any]) -> DataFrame:
    """Drop rows whose dedup key repeats within `dedup.within` of bronze ingest time. Across micro-batches
    the first copy read wins; which copy survives within one micro-batch is unspecified."""
    keys = dedup_keys(dedup_conf)
    if DEDUP_WATERMARK_COL not in df.columns:
        raise ValueError(f"silver dedup needs a `{DEDUP_WATERMARK_COL}` column on its input "
                         f"(the engine adds it to every Sailfish bronze table)")
    # Each key expression becomes its own column (never hashed together: a hash collision would drop a
    # real event).
    key_cols = [f"_dedup_key_{i}" for i in range(len(keys))]
    df = df.selectExpr("*", *[f"{k} AS {c}" for k, c in zip(keys, key_cols)])
    for k, c in zip(keys, key_cols):
        type_name = df.schema[c].dataType.typeName()
        if type_name in ("variant", "map"):
            raise ValueError(f"silver dedup.key {k!r} is {type_name.upper()}, which Spark can't compare; give it "
                             f"a type, e.g. try_variant_get(data, '$.id', 'STRING') or sha2(to_json(...), 256)")
    # A NULL or empty key identifies nothing. Such a row gets a unique extra key, so it is never dropped
    # (dropDuplicates treats NULLs as equal and would keep one NULL-key row per window).
    missing = " OR ".join(f"{c} IS NULL OR CAST({c} AS STRING) = ''" for c in key_cols)
    df = df.selectExpr("*", f"CASE WHEN {missing} THEN uuid() END AS _dedup_no_key")
    df = df.withWatermark(DEDUP_WATERMARK_COL, dedup_conf["within"].strip()) \
           .dropDuplicatesWithinWatermark(key_cols + ["_dedup_no_key"])
    return df.drop(*key_cols, "_dedup_no_key")


# TODO: verify the transform order-of-operations here (lookups -> filter -> dedup ->
# temporaryFields -> fields) matches the intended preset semantics.
def make_silver_table(bronze_table_name: str, tr_conf: Dict[str, Any]) -> DataFrame:
    dedup = "dedup" in tr_conf   # presence, not truthiness: a malformed `dedup:` fails in dedup_keys
    reader = SparkSession.getActiveSession().readStream.option("skipChangeCommits", "true")
    if dedup:
        # A fresh silver stream (new transform, full refresh) first reads the table's existing files, by
        # default in modification order. Once bronze is clustered or optimized that isn't processed_time
        # order, and rows ingested more than `within` behind rows already read would be dropped as late.
        # withEventTimeOrder (Databricks Delta) replays that snapshot in watermark-column order.
        reader = reader.option("withEventTimeOrder", "true")
    df = reader.table(bronze_table_name)

    # Apply lookups BEFORE other transformations (so lookup columns are available for field expressions)
    lookups = tr_conf.get('lookups', [])
    if lookups:
        df = apply_lookups(df, lookups)

    if "filter" in tr_conf:
        df = df.filter(tr_conf['filter'])

    # De-duplicate after the filter: the state only holds rows this transform keeps, and a copy that fails
    # the record contract can't claim the key of a valid copy.
    if dedup:
        df = apply_dedup(df, tr_conf["dedup"])

    temporary_fields = tr_conf.get('utils', {}).get('temporaryFields', [])
    if temporary_fields:
        temp_fields = generate_field_exprs(temporary_fields)
        df = df.selectExpr("*", *temp_fields)
    
    unreferenced_cols_conf = tr_conf.get('utils', {}).get('unreferencedColumns', {})
    orig_cols = []
    if unreferenced_cols_conf.get('preserve', False):
        to_omit = unreferenced_cols_conf.get('omitColumns', [])
        if to_omit:
            to_omit = [strip_backticks(c) for c in to_omit]
            orig_cols = [f"`{c}`" for c in df.columns if c not in to_omit]
        else:
            orig_cols = df.columns
    if "dsl_id" not in orig_cols and "`dsl_id`" not in orig_cols:
        orig_cols.append("dsl_id")
    new_fields = generate_field_exprs(tr_conf.get("fields", []))
            
    ndf = df.selectExpr(*orig_cols, *new_fields)

    if temporary_fields:
        temp_fields_names = [t['name'] for t in temporary_fields]
        ndf = ndf.drop(*temp_fields_names)
    
    if "postFilter" in tr_conf:
        ndf = ndf.filter(tr_conf['postFilter'])
    return ndf


def _explode_variant_fallback(df: DataFrame, explode_col: str) -> DataFrame:
    """Fallback when variant_explode_outer/lateralJoin are not available: convert VARIANT array via to_json/from_json/explode/parse_json."""
    df = df.withColumn("_arr", from_json(to_json(spark_col(explode_col)), "array<string>"))
    df = df.withColumn("_exploded", explode_outer(spark_col("_arr")))
    df = df.withColumn("_exploded", expr("parse_json(_exploded)")).drop("_arr")
    return df


# ── Shared quarantine table (record contract rejects) ─────────────────────────
# A silver transform with `quarantine: true` doesn't create its own table: its rows (bronze rows that
# fail the preset's record contract) are appended to ONE shared Delta table for the whole lakehouse,
# the way gold flows append to the shared OCSF tables. Every preset writes the same fixed shape, so
# bronze columns are normalized here. Its location: utils.get_quarantine_table_name (quarantine_catalog /
# quarantine_database / quarantine_table). The table is created by notebooks/guardrails/quarantine_setup.py
# from QUARANTINE_COLUMNS (single source of truth for its schema). See
# docs/sailfish_features/schema-guardrails.md.

QUARANTINE_COLUMNS = [
    ("dsl_id", "STRING", "Sailfish row id from bronze"),
    ("time", "TIMESTAMP", "Event time as parsed by bronze (may be NULL or wrong for a rejected row)"),
    ("quarantined_time", "TIMESTAMP", "When the record contract rejected the row; alert window and retention key"),
    ("processed_time", "TIMESTAMP", "When bronze ingested the row"),
    ("preset", "STRING", "Preset (pipeline) whose contract rejected the row"),
    ("transform", "STRING", "Name of the quarantine transform in that preset"),
    ("input_table", "STRING", "Table the quarantine transform read (the preset's bronze table, or its fully qualified input); with dsl_id, finds the original row"),
    ("source", "STRING", "Bronze source (vendor)"),
    ("sourcetype", "STRING", "Bronze sourcetype (log type the preset expected)"),
    ("file_path", "STRING", "Source file (Auto Loader _metadata.file_path), NULL for non-file sources"),
    ("file_modification_time", "TIMESTAMP", "Source file modification time"),
    ("data", "VARIANT", "Payload of JSON-family presets (bronze data), as the reader parsed it"),
    ("value", "STRING", "Payload of text presets (bronze value)"),
    ("metadata", "VARIANT", "Full Auto Loader _metadata"),
    ("extra", "VARIANT", "Every other bronze column (e.g. _rescued_data, lookup columns), so the row stays whole"),
]
_QUARANTINE_FIXED = {"dsl_id", "time", "date", "processed_time", "source", "sourcetype", "data", "value", "_metadata"}


def is_quarantine(tr_conf: Dict[str, Any]) -> bool:
    """True for a silver transform that routes record-contract rejects to the shared quarantine table."""
    return bool(tr_conf.get("quarantine"))


def _sql_lit(s: str) -> str:
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def quarantine_projection(df: DataFrame, preset_name: str, transform_name: str, input_table: str = None) -> DataFrame:
    """Normalize bronze rows to the shared quarantine table's columns (QUARANTINE_COLUMNS, same order).
    Works on batch and streaming DataFrames."""
    types = {f.name: f.dataType for f in df.schema.fields}

    def tname(c):
        return types[c].typeName() if c in types else None

    def q(c):
        return "`" + c.replace("`", "``") + "`"

    def cast_or_null(c, sql_type):
        # try_cast: a rejected row is by definition not what the preset expected (e.g. a `time` that
        # isn't a timestamp); a failing CAST under ANSI mode would stop the whole stream.
        return f"try_cast({q(c)} AS {sql_type})" if c in types else f"CAST(NULL AS {sql_type})"

    meta_fields = set(types["_metadata"].fieldNames()) if tname("_metadata") == "struct" else set()

    if tname("data") == "variant":
        data_expr = "`data`"
    elif tname("data") in ("struct", "map", "array"):
        data_expr = "to_variant_object(`data`)"
    else:   # absent, or a scalar column named data: kept in `extra`
        data_expr = "CAST(NULL AS VARIANT)"
    keep_in_extra = [c for c in df.columns if c not in _QUARANTINE_FIXED]
    if "data" in types and data_expr == "CAST(NULL AS VARIANT)":
        keep_in_extra.append("data")
    if "_metadata" in types and not meta_fields:
        keep_in_extra.append("_metadata")
    extra_expr = ("to_variant_object(named_struct(" + ", ".join(f"{_sql_lit(c)}, {q(c)}" for c in keep_in_extra) + "))"
                  if keep_in_extra else "CAST(NULL AS VARIANT)")

    exprs = [
        f"{cast_or_null('dsl_id', 'STRING')} AS dsl_id",
        f"{cast_or_null('time', 'TIMESTAMP')} AS time",
        "current_timestamp() AS quarantined_time",
        f"{cast_or_null('processed_time', 'TIMESTAMP')} AS processed_time",
        f"{_sql_lit(preset_name)} AS preset",
        f"{_sql_lit(transform_name)} AS transform",
        (f"{_sql_lit(input_table.replace('`', ''))} AS input_table" if input_table
         else "CAST(NULL AS STRING) AS input_table"),
        f"{cast_or_null('source', 'STRING')} AS source",
        f"{cast_or_null('sourcetype', 'STRING')} AS sourcetype",
        ("regexp_replace(`_metadata`.file_path, '^dbfs:', '') AS file_path" if "file_path" in meta_fields
         else "CAST(NULL AS STRING) AS file_path"),
        ("try_cast(`_metadata`.file_modification_time AS TIMESTAMP) AS file_modification_time"
         if "file_modification_time" in meta_fields else "CAST(NULL AS TIMESTAMP) AS file_modification_time"),
        f"{data_expr} AS data",
        f"{cast_or_null('value', 'STRING')} AS value",
        ("to_variant_object(`_metadata`) AS metadata" if meta_fields else "CAST(NULL AS VARIANT) AS metadata"),
        f"{extra_expr} AS extra",
    ]
    return df.selectExpr(*exprs)


def make_quarantine_table(bronze_table_name: str, tr_conf: Dict[str, Any], preset_name: str) -> DataFrame:
    """Streaming DataFrame of bronze rows that fail the record contract (the transform's `filter`,
    `NOT coalesce(<contract>, false)`), in the shared quarantine table's shape."""
    if "filter" not in tr_conf:
        raise ValueError(f"quarantine transform '{tr_conf.get('name')}' needs a filter: NOT coalesce(<contract>, false)")
    df = SparkSession.getActiveSession().readStream.option("skipChangeCommits", "true").table(bronze_table_name)
    df = df.filter(tr_conf["filter"])
    return quarantine_projection(df, preset_name, tr_conf.get("name") or preset_name, bronze_table_name)


def make_gold_table(silver_table_name: str, tr_conf: Dict[str, Any]) -> DataFrame:
    reader = SparkSession.getActiveSession().readStream.option("skipChangeCommits", "true")
    # Optional starting position for the silver read. Only takes effect on a fresh
    # checkpoint (e.g. a new gold flow created when a pipeline is split). Set this
    # when splitting/moving a pipeline so the new gold flow begins at silver's
    # current Delta version instead of replaying the entire history — which would
    # re-emit already-processed rows as duplicates in the shared gold table.
    starting_version = tr_conf.get("startingVersion")
    starting_timestamp = tr_conf.get("startingTimestamp")
    if starting_version is not None:
        reader = reader.option("startingVersion", str(starting_version))
    elif starting_timestamp is not None:
        reader = reader.option("startingTimestamp", str(starting_timestamp))
    df = reader.table(silver_table_name)
    if "filter" in tr_conf:
        df = df.filter(tr_conf['filter'])

    # Optional: explode an array (or variant array) column so each element becomes a row.
    # Use when one silver row has an array of items (e.g. DNS queries) and you want one gold row per item.
    # Field expressions can reference the exploded element as "_exploded" (e.g. try_variant_get(_exploded, '$.hostname', 'STRING')).
    explode_col = tr_conf.get("explode")
    if explode_col:
        # explode_outer() requires ARRAY or MAP; VARIANT columns use variant_explode_outer when available, else a conversion.
        field = next((f for f in df.schema.fields if f.name == explode_col), None)
        is_variant = field is not None and "variant" in str(field.dataType).lower()
        if is_variant:
            # Prefer variant_explode_outer + lateralJoin (Spark 4 / DBR 16.1+). TVF returns pos, key, value; we expose value as _exploded.
            spark_session = SparkSession.getActiveSession()
            tvf = getattr(getattr(spark_session, "tvf", None), "variant_explode_outer", None)
            lateral_join = getattr(df, "lateralJoin", None)
            if tvf is not None and lateral_join is not None:
                try:
                    exploded_tbl = tvf(spark_col(explode_col))
                    df = df.lateralJoin(exploded_tbl, how="left_outer")
                    df = df.withColumnRenamed("value", "_exploded").drop("pos", "key")
                except Exception:
                    # Fallback if TVF/lateralJoin fails (e.g. runtime mismatch)
                    df = _explode_variant_fallback(df, explode_col)
            else:
                df = _explode_variant_fallback(df, explode_col)
        else:
            df = df.withColumn("_exploded", explode_outer(spark_col(explode_col)))

    new_fields = generate_field_exprs(tr_conf.get("fields", []))
    # Only include dsl_id if it exists in the source DataFrame (for cases where we skip bronze/silver and source table doesn't have it)
    select_exprs = []
    if "dsl_id" in df.columns:
        select_exprs.append("dsl_id")
    select_exprs.extend(new_fields)
    ndf = df.selectExpr(*select_exprs)
    if "postFilter" in tr_conf:
        ndf = ndf.filter(tr_conf['postFilter'])
    
    return ndf
