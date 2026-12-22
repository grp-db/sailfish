#!/usr/bin/env python3
"""
Validate Sailfish preset YAML files for structural correctness.

Checks:
  - Required top-level keys are present (name, autoloader, bronze, silver, gold)
  - autoloader has at least one input path; inputs are well formed (known keys only), and no two
    resolve to the same bronze flow name (derived from the path, or pinned with `flow_name`)
  - bronze.name is set and not a placeholder
  - bronze.preTransform contains a `time` column
  - silver.transform entries each have a name and at least one field (or `preserve: true`); a
    `quarantine: true` transform has neither (it writes the shared quarantine table's fixed shape)
  - record contract + quarantine: a `quarantine: true` transform's filter is exactly
    `NOT coalesce(<contract>, false)` for each sibling transform's `coalesce(<contract>, false)`, and
    no gold entry reads it
  - silver `dedup:` is {key, within}: key is a SQL expression or list of them, each referencing a column;
    within is '<N> <unit>' with N >= 1 (a note under an hour); a key using `dsl_id` needs bronze.eventId
    (else dsl_id is random); quarantine transforms take none
  - silver transform names match their bronze input (naming convention)
  - gold entries each have: name, input, fields (explicit `gold: []` = bronze/silver-only, allowed)
  - gold input names reference a defined silver table
  - a base_event (catch-all) gold entry whose input also feeds another gold entry
    has a filter/postFilter, so rows mapped to a specific class aren't written twice
  - no gold field is declared twice, and no gold field references a gold field declared
    below it (gold compiles into one selectExpr; Spark lateral column aliases)
  - every SQL expression / filter is well formed: balanced quotes, backticks and parentheses,
    CASE..END and WHEN..THEN pairs, no empty CASE branch, no trailing comma before ')'
  - No un-replaced <placeholder> values remain

Also prints, without failing, which presets have no `quarantine: true` transform: they have no
record contract, so nothing they reject is kept or alerted on (docs/sailfish_features/schema-guardrails.md).

Usage:
    # Validate a single preset:
    python3 vault/validate_preset.py pipelines/cisco/ios/preset.yaml

    # Validate all presets in the pipelines/ directory:
    python3 vault/validate_preset.py

Exit code 0 if all presets pass, 1 if any errors are found.
"""

import re
import sys
import yaml
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))   # sibling import, from any cwd / -m
from bronze_flow_names import inspect_inputs  # noqa: E402


REPO_ROOT = Path(__file__).parent.parent
PIPELINES_DIR = REPO_ROOT / "pipelines"

REQUIRED_TOP_LEVEL = ["name", "autoloader", "bronze", "silver", "gold"]

# Placeholders intentionally left in starter/template files for users to fill in.
# These are documented "CHANGE ME" values and should not trigger the placeholder check.
ALLOWED_PLACEHOLDERS = {"<catalog>", "<schema>"}


def error(path: Path, msg: str) -> str:
    return f"  ✗  {msg}"


def warn(msg: str) -> str:
    return f"  ⚠  {msg}"


# Informational messages — printed, but do not fail the preset.
NOTE_PREFIX = "  ℹ  "


def _is_quarantine(t) -> bool:
    return isinstance(t, dict) and bool(t.get("quarantine"))


def _preserves(t: dict) -> bool:
    return bool(((t.get("utils") or {}).get("unreferencedColumns") or {}).get("preserve"))


DEDUP_WITHIN_RE = re.compile(r"^\s*[1-9][0-9]*\s+(second|minute|hour|day|week)s?\s*$", re.IGNORECASE)  # == src/dsl.py
_DEDUP_UNIT_SECONDS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 604800}
# Words that can't name a column; anything else bare (not a function call, not in a literal) counts as one.
_SQL_WORDS = {"and", "or", "not", "is", "null", "true", "false", "case", "when", "then", "else", "end", "as",
              "in", "like", "rlike", "between", "distinct", "interval", "string", "int", "integer", "bigint",
              "smallint", "tinyint", "double", "float", "decimal", "boolean", "binary", "variant"}
# Bronze columns shared by many events (per file, batch, second or preset): never an event identity on their own.
_DEDUP_BOOKKEEPING = {"_metadata", "date", "time", "processed_time", "source", "sourcetype"}


def _dedup_keys(t: dict) -> list:
    d = t.get("dedup")
    key = d.get("key") if isinstance(d, dict) else None
    keys = [key] if isinstance(key, str) else key
    return [k for k in keys if isinstance(k, str)] if isinstance(keys, list) else []


def _key_names(expr: str) -> list:
    """Column-like names an SQL key expression references: string literals (Spark reads "..." as one too),
    function names and SQL words removed. `a.b` yields `a`."""
    s = re.sub(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"", " ", expr)
    names = [b or w for b, w in re.findall(r"`([^`]+)`|(?<![\w.])([A-Za-z_]\w*)\b(?!\s*\()", s)]
    return [n for n in names if n.lower() not in _SQL_WORDS]


def _dedup_errors(t: dict, bronze: dict) -> list[str]:
    """A silver `dedup:` block is {key: <expr | [exprs]>, within: '<N> <unit>'} (src/dsl.py apply_dedup)."""
    name, d = t.get("name"), t.get("dedup")
    if not isinstance(d, dict):
        return [f"  ✗  silver.transform '{name}': dedup must be a mapping with `key` and `within`"]
    errs = []
    unknown = sorted(set(d) - {"key", "within"})
    if unknown:
        errs.append(f"  ✗  silver.transform '{name}': dedup has unknown key(s) {', '.join(unknown)} "
                    f"(takes key, within)")
    key = d.get("key")
    keys = [key] if isinstance(key, str) else key
    if not keys or not isinstance(keys, list) or not all(isinstance(k, str) and k.strip() for k in keys):
        errs.append(f"  ✗  silver.transform '{name}': dedup.key must be a SQL expression or a non-empty list of them")
    within = d.get("within")
    m = DEDUP_WITHIN_RE.match(within) if isinstance(within, str) else None
    if not m:
        errs.append(f"  ✗  silver.transform '{name}': dedup.within must look like '24 hours' (got {within!r})")
    elif int(within.split()[0]) * _DEDUP_UNIT_SECONDS[m.group(1).lower()] < 3600:
        errs.append(f"{NOTE_PREFIX}silver.transform '{name}': dedup.within '{within.strip()}' is under an hour — a "
                    f"row ingested more than that behind newer bronze rows (e.g. a slow batch on another input) "
                    f"is dropped as late")
    for k in _dedup_keys(t):
        if k.strip() and not _key_names(k):
            errs.append(f"  ✗  silver.transform '{name}': dedup.key {k!r} references no column, so every row in "
                        f"the window would share one key")
    names = {n.lower() for k in _dedup_keys(t) for n in _key_names(k)}
    if names and names <= _DEDUP_BOOKKEEPING:
        errs.append(f"  ✗  silver.transform '{name}': dedup.key uses only {', '.join(sorted(names))} — the same for "
                    f"every event in a file, batch or second, so distinct events would collapse; key on the event's "
                    f"UID or payload")
    # dsl_id is only stable across redeliveries when bronze.eventId is set; otherwise its suffix is
    # random and a key using dsl_id de-dups nothing. Spark resolves names case-insensitively.
    if (any(n.lower() == "dsl_id" for k in _dedup_keys(t) for n in _key_names(k))
            and not (bronze or {}).get("eventId")):
        errs.append(f"  ✗  silver.transform '{name}': dedup.key uses dsl_id, which needs bronze.eventId — without "
                    f"it dsl_id has a random suffix and de-dups nothing; key on the source's event UID, or on the "
                    f"payload (sha2(value, 256) / sha2(to_json(data), 256))")
    return errs


def _coalesce_calls(expr) -> list:
    """Top-level `coalesce(<x>, false)` calls in a filter, as [(negated, x)], whitespace-normalized.
    Calls nested inside another call's arguments (e.g. a COALESCE inside the contract) are skipped."""
    import re
    s = re.sub(r"\s+", " ", str(expr or "")).strip()
    low, out, i = s.lower(), [], 0
    while True:
        j = low.find("coalesce(", i)
        if j < 0:
            return out
        depth, quote, k = 0, None, len(s)
        for k in range(j + len("coalesce"), len(s)):
            ch = s[k]
            if quote:
                if ch == quote:
                    quote = None
            elif ch in "'\"":
                quote = ch
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    break
        m = re.match(r"(?s)^(.*),\s*false\s*$", s[j + len("coalesce("):k], re.I)
        if m:
            out.append((bool(re.search(r"(?i)\bnot\s*$", s[:j])), m.group(1).strip()))
        i = k + 1


def sql_shape_errors(expr) -> list[str]:
    """Structural problems in one SQL expression (not a parser: catches edit slips before Spark does)."""
    lines, inq = [], False
    for line in str(expr).split("\n"):          # drop -- comments outside string literals
        buf, k = "", 0
        while k < len(line):
            if line[k] == "'":
                inq = not inq
            if not inq and line.startswith("--", k):
                break
            buf += line[k]
            k += 1
        lines.append(buf)
    if inq:
        return ["unbalanced single quote"]
    bare = re.sub(r"`[^`]*`", "``", re.sub(r"'(?:[^']|'')*'", "''", "\n".join(lines)))
    out, depth = (["unbalanced backtick"] if "`" in bare.replace("``", "") else []), 0
    for ch in bare:
        depth += (ch == "(") - (ch == ")")
        if depth < 0:
            break
    if depth:
        out.append("unbalanced parentheses")
    up = bare.upper()
    for a, b in (("CASE", "END"), ("WHEN", "THEN")):
        na, nb = len(re.findall(r"\b" + a + r"\b", up)), len(re.findall(r"\b" + b + r"\b", up))
        if na != nb:
            out.append(f"{na} {a} vs {nb} {b}")
    if re.search(r"\bTHEN\s+(WHEN|ELSE|END)\b|\bELSE\s+END\b|\bCASE\s+END\b", up):
        out.append("empty CASE branch")
    if re.search(r",\s*\)", bare):
        out.append("trailing comma before ')'")
    return out


def validate_preset(path: Path) -> list[str]:
    """Return a list of error strings for a single preset file. Empty (or NOTE_PREFIX-only) = pass."""
    errors = []

    try:
        with open(path) as f:
            preset = yaml.safe_load(f)
    except yaml.YAMLError as e:
        return [f"  ✗  YAML parse error: {e}"]

    if not isinstance(preset, dict):
        return ["  ✗  File does not parse to a YAML mapping"]

    # ── Check for un-replaced placeholders ──────────────────────────────────
    raw = path.read_text()
    import re
    # Strip comment text (full-line and inline) so instructional comments
    # (e.g. "# CHANGE ME: /Volumes/<catalog>/..." or "ALTER TABLE <catalog>.<table_name>...")
    # don't trigger false positives.
    def strip_comments(line: str) -> str:
        # Full-line comment — drop entirely
        if re.match(r"^\s*#", line):
            return ""
        # Inline comment — drop from the first whitespace-preceded '#' onwards
        return re.sub(r"\s#.*$", "", line)

    non_comment = "\n".join(strip_comments(line) for line in raw.splitlines())
    # Only match lowercase-starting tokens — SQL generics (ARRAY<VARIANT>, MAP<K,V>) are all-caps and not placeholders.
    # Subtract ALLOWED_PLACEHOLDERS — those are intentional "CHANGE ME" values expected in starters.
    placeholders = set(re.findall(r"<[a-z][a-zA-Z0-9_ /]*>", non_comment)) - ALLOWED_PLACEHOLDERS
    if placeholders:
        errors.append(f"  ✗  Un-replaced placeholders: {', '.join(sorted(placeholders))}")

    # ── Required top-level keys ──────────────────────────────────────────────
    for key in REQUIRED_TOP_LEVEL:
        if key not in preset:
            errors.append(f"  ✗  Missing required top-level key: '{key}'")

    if errors:
        # Stop early — further checks will just produce noise
        return errors

    # ── autoloader ──────────────────────────────────────────────────────────
    autoloader = preset.get("autoloader", {})
    inputs = autoloader.get("inputs", [])
    if not inputs:
        errors.append("  ✗  autoloader.inputs is empty")
    else:
        # Each entry is a string path or a {path, options, flow_name} mapping, where
        # 'path' is a string or a list of strings sharing one 'options' block, and
        # 'flow_name' pins the bronze flow name (single-path entries only). Every path
        # becomes its own bronze stream/flow; two paths whose flow names (derived or
        # pinned) are equal would share a checkpoint (SSS) or register a duplicate flow
        # (SDP) at runtime. Same logic as dsl.expand_inputs — see vault/bronze_flow_names.py.
        _, input_errors = inspect_inputs(inputs)
        errors.extend(f"  ✗  {e}" for e in input_errors)
    if "format" not in autoloader:
        errors.append("  ✗  autoloader.format is missing")

    # ── bronze ───────────────────────────────────────────────────────────────
    bronze = preset.get("bronze", {})
    if not bronze.get("name"):
        errors.append("  ✗  bronze.name is missing or empty")

    pre_transform = bronze.get("preTransform", [])
    if not pre_transform:
        errors.append("  ✗  bronze.preTransform is empty")
    else:
        # preTransform is a list of lists; flatten to check for `time`
        all_exprs = []
        for group in pre_transform:
            if isinstance(group, list):
                all_exprs.extend(str(e) for e in group if e)
        has_time = any(
            "as time" in expr.lower() or expr.strip().lower() == "time"
            for expr in all_exprs
        )
        if not has_time:
            errors.append("  ⚠  bronze.preTransform: no 'time' column found — pipeline may fail without it")

    # ── silver ───────────────────────────────────────────────────────────────
    silver = preset.get("silver", {})
    transforms = silver.get("transform", [])
    if not transforms:
        errors.append("  ✗  silver.transform is empty or missing")

    silver_table_names = set()
    for t in transforms:
        if not isinstance(t, dict):
            errors.append("  ✗  silver.transform entry is not a mapping")
            continue
        t_name = t.get("name")
        if not t_name:
            errors.append("  ✗  silver.transform entry missing 'name'")
        else:
            silver_table_names.add(t_name)
        if "dedup" in t and not _is_quarantine(t):
            errors.extend(_dedup_errors(t, bronze))
        if _is_quarantine(t):
            stray = [k for k in ("fields", "lookups", "postFilter") if t.get(k)] + \
                    (["dedup"] if "dedup" in t else []) + (["utils"] if t.get("utils") else [])
            if stray:
                errors.append(f"  ✗  silver.transform '{t_name}': a quarantine transform takes only name, filter "
                              f"(and input); remove {', '.join(stray)}. Its rows go to the shared quarantine "
                              f"table in a fixed shape")
            continue
        fields = t.get("fields", [])
        if not fields:
            if _preserves(t):
                errors.append(f"{NOTE_PREFIX}silver.transform '{t_name}': no fields — keeps the bronze columns as is "
                              f"(preserve: true)")
            else:
                errors.append(f"  ✗  silver.transform '{t_name}': no fields and no utils.unreferencedColumns.preserve: "
                              f"true — the table would hold only dsl_id")

    # ── record contract + quarantine ─────────────────────────────────────────
    # The quarantine must reject exactly what the silver contracts accept: a hand-copied contract that
    # drifts drops rows from both tables (or sends them to both), with no error anywhere.
    own_contracts = {}   # silver transform -> its own contract (first non-negated coalesce(<x>, false))
    for t in transforms:
        if isinstance(t, dict) and not _is_quarantine(t):
            positive = [x for negated, x in _coalesce_calls(t.get("filter")) if not negated]
            if positive:
                own_contracts[t.get("name")] = positive[0]
    quarantine_names = set()
    for t in transforms:
        if not _is_quarantine(t):
            if isinstance(t, dict) and str(t.get("name") or "").endswith("_quarantine"):
                errors.append(f"  ✗  silver.transform '{t.get('name')}': named like a quarantine but missing "
                              f"`quarantine: true`, so it would be an ordinary silver table")
            continue
        q_name = t.get("name")
        quarantine_names.add(q_name)
        calls = _coalesce_calls(t.get("filter"))
        if not calls or not all(negated for negated, _ in calls):
            errors.append(f"  ✗  silver.transform '{q_name}': filter must be NOT coalesce(<contract>, false), "
                          f"one per contract joined with AND")
        elif {x for _, x in calls} != set(own_contracts.values()):
            errors.append(f"  ✗  silver.transform '{q_name}': its NOT coalesce(...) contracts must match the "
                          f"coalesce(<contract>, false) filters of the other silver transforms exactly "
                          f"(defined: {', '.join(sorted(own_contracts)) or 'none'})")

    # ── gold ─────────────────────────────────────────────────────────────────
    # An explicit `gold: []` opts out of gold (bronze/silver-only presets, e.g. transport
    # envelopes like CloudWatch Logs whose OCSF class depends on the payload). Warn, don't fail.
    # A missing gold key is still caught by the required top-level key check above.
    gold = preset.get("gold") or []
    if preset["gold"] == []:
        errors.append(f"{NOTE_PREFIX}gold: [] — bronze/silver-only preset, no OCSF tables will be written")
    elif not gold:
        errors.append("  ✗  gold is empty or missing")

    for g in gold:
        if not isinstance(g, dict):
            errors.append("  ✗  gold entry is not a mapping")
            continue
        g_name = g.get("name")
        if not g_name:
            errors.append("  ✗  gold entry missing 'name'")
        if not g.get("fields"):
            errors.append(f"  ✗  gold '{g_name}': no fields defined")
        input_table = g.get("input")
        if not input_table:
            errors.append(f"  ✗  gold '{g_name}': missing 'input'")
        elif "." in str(input_table):
            # Fully-qualified table (catalog.db.table) — the engine reads it directly
            # (make_gold_table/create_gold_table), so it need not match a silver transform.
            pass
        elif input_table in quarantine_names:
            errors.append(f"  ✗  gold '{g_name}': input '{input_table}' is a quarantine transform; its rows go "
                          f"to the shared quarantine table and never reach gold")
        elif silver_table_names and input_table not in silver_table_names:
            errors.append(
                f"  ✗  gold '{g_name}': input '{input_table}' not found in silver transforms "
                f"(defined: {', '.join(sorted(silver_table_names))})"
            )

    # duplicate flow names cause runtime failures in SDP/SSS
    seen_flow_names: set = set()
    for g in gold:
        if not isinstance(g, dict):
            continue
        flow_name = g.get("flow_name") or g.get("name")
        if flow_name in seen_flow_names:
            errors.append(
                f"  ✗  duplicate gold flow name '{flow_name}' — add a unique 'flow_name' field to disambiguate"
            )
        seen_flow_names.add(flow_name)

    # base_event (class_uid 0) is the catch-all. When its input also feeds another gold
    # entry, base_event must filter out the rows mapped there; otherwise each of those
    # rows is written twice (once to the specific class, once to base_event).
    gold_by_input: dict = {}
    for g in gold:
        if isinstance(g, dict) and g.get("input"):
            gold_by_input.setdefault(str(g["input"]), []).append(g)
    for g in gold:
        if not isinstance(g, dict) or g.get("name") != "base_event" or not g.get("input"):
            continue
        others = [o for o in gold_by_input[str(g["input"])] if o is not g]
        if others and not (g.get("filter") or g.get("postFilter")):
            shared = ", ".join(sorted({str(o.get("flow_name") or o.get("name")) for o in others}))
            errors.append(
                f"  ✗  gold 'base_event': input '{g['input']}' also feeds {shared}, but base_event has "
                f"no 'filter' or 'postFilter' — every row mapped there would also be written to "
                f"base_event; add a filter that excludes those rows"
            )

    # Every SQL expression and filter must be well formed (Spark only reports these at pipeline start)
    exprs = [(f"bronze.preTransform[{i}]", e) for i, grp in enumerate(pre_transform or [])
             for e in (grp if isinstance(grp, list) else []) if e]
    for t in transforms:
        if isinstance(t, dict):
            exprs += [(f"silver '{t.get('name')}' filter", t["filter"])] if t.get("filter") else []
            exprs += [(f"silver '{t.get('name')}' dedup.key", k) for k in _dedup_keys(t)]
            exprs += [(f"silver '{t.get('name')}' field '{x.get('name')}'", x["expr"])
                      for x in t.get("fields") or [] if isinstance(x, dict) and x.get("expr") is not None]
    for g in gold:
        if isinstance(g, dict):
            label = g.get("flow_name") or g.get("name")
            exprs += [(f"gold '{label}' {k}", g[k]) for k in ("filter", "postFilter") if g.get(k)]
            exprs += [(f"gold '{label}' field '{x.get('name')}'", x["expr"])
                      for x in g.get("fields") or [] if isinstance(x, dict) and x.get("expr") is not None]
    for where, e in exprs:
        for p in sql_shape_errors(e):
            errors.append(f"  ✗  {where}: {p}")

    # Gold fields compile into one selectExpr (src/dsl.py make_gold_table): a repeated output name
    # breaks the write (or silently overwrites a struct leaf), and a field may only use another gold
    # field — a Spark lateral column alias, e.g. type_uid using activity_id — defined ABOVE it. A name
    # that is also a bronze/silver column resolves to that column instead, so it is not a lateral alias.
    src_cols = {"time", "date", "source", "sourcetype", "dsl_id", "data", "value", "_metadata", "processed_time"}
    for group in pre_transform or []:
        for e in (group if isinstance(group, list) else []):
            m = re.search(r"\bas\s+`?(\w+)`?\s*$", str(e), re.I)
            src_cols.add(m.group(1) if m else str(e).strip())
    for t in transforms:
        if isinstance(t, dict):
            src_cols |= {str(x.get("name")) for x in t.get("fields") or [] if isinstance(x, dict)}
    for g in gold:
        if not isinstance(g, dict):
            continue
        label = g.get("flow_name") or g.get("name")
        top = [x for x in g.get("fields") or [] if isinstance(x, dict) and x.get("name")]
        names = [str(x["name"]) for x in top]
        for n in sorted({n for n in names if names.count(n) > 1}):
            errors.append(f"  ✗  gold '{label}': field '{n}' is declared {names.count(n)} times")
        flat = [x for x in top if "." not in str(x["name"])]
        for i, x in enumerate(flat):
            code = re.sub(r"'(?:[^']|'')*'", "''", str(x.get("expr") or ""))
            later = next((str(y["name"]) for y in flat[i + 1:] if str(y["name"]) not in src_cols
                          and re.search(r"(?<![\w.$`])" + re.escape(str(y["name"])) + r"(?!\w)", code)), None)
            if later:
                errors.append(f"  ✗  gold '{label}': '{x['name']}' uses '{later}', which is defined below it — "
                              f"a gold field can only reference fields declared above it")

    return errors


def has_quarantine(path: Path) -> bool:
    """True when the preset has a silver `quarantine: true` transform (unparseable YAML counts as True:
    validate_preset already reports it)."""
    try:
        doc = yaml.safe_load(path.read_text()) or {}
    except Exception:
        return True
    silver = doc.get("silver") if isinstance(doc, dict) else None
    transforms = (silver or {}).get("transform") if isinstance(silver, dict) else None
    return any(_is_quarantine(t) for t in (transforms or []))


def main(paths: list[Path]) -> int:
    total = 0
    failed = 0
    no_contract = []

    for path in paths:
        total += 1
        # Display a repo-relative path when possible. Resolve both sides first so a
        # relative argument (e.g. "pipelines/starters/x.yaml", as the usage docstring
        # shows) works, and fall back to the given path if it's outside the repo.
        try:
            rel = path.resolve().relative_to(REPO_ROOT.resolve())
        except ValueError:
            rel = path
        errors = validate_preset(path)
        if not has_quarantine(path):
            no_contract.append(rel)
        if any(not e.startswith(NOTE_PREFIX) for e in errors):
            failed += 1
            print(f"\n❌  {rel}")
            for e in errors:
                print(e)
        else:
            print(f"✓   {rel}")
            for e in errors:
                print(e)

    print(f"\n{'─' * 50}")
    if no_contract:
        print(f"Note: {len(no_contract)} of {total} preset(s) have no record contract + quarantine "
              f"(a silver `quarantine: true` transform). Rows they reject aren't kept or alerted on; "
              f"add one for feeds you don't control (docs/sailfish_features/schema-guardrails.md):")
        for rel in no_contract:
            print(f"  - {rel}")
    print(f"Checked {total} preset(s) — {total - failed} passed, {failed} failed.")
    return 1 if failed else 0


if __name__ == "__main__":
    if len(sys.argv) > 1:
        # Explicit file(s) passed on the command line
        paths = [Path(p) for p in sys.argv[1:]]
        missing = [p for p in paths if not p.exists()]
        if missing:
            for p in missing:
                print(f"File not found: {p}", file=sys.stderr)
            sys.exit(1)
    else:
        # Default: find all preset YAML files under pipelines/, skip templates.
        # Covers both examples (preset.yaml) and starters (*@*.yaml).
        paths = sorted(
            p for p in PIPELINES_DIR.rglob("*.yaml")
            if "templates" not in p.parts
            and (p.name == "preset.yaml" or p.parent.name == "starters")
        )
        if not paths:
            print("No preset.yaml files found under pipelines/")
            sys.exit(0)

    sys.exit(main(paths))
