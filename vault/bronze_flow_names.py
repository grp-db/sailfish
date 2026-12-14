#!/usr/bin/env python3
"""
Show, pin, and verify the bronze flow names an SDP preset will deploy.

Every autoloader input becomes one bronze stream, which SDP registers as the flow
``bronze_<key>``. The flow's checkpoint is keyed on that name, so a new name means an empty
checkpoint and a full re-ingest of the input's source — duplicates in bronze, silver and gold.

<key> is derived from the input path unless the input pins it with ``flow_name``:

    autoloader:
      inputs:
        - path: s3://bucket/feed1/category=X/
          flow_name: bronze_feed1_category_x     # from the event log (catalog.schema. prefix optional)

Why pinning exists: on 2026-07-16 (aa89185) the derivation changed from the last 20 to the
last 64 sanitized characters of the path. A pipeline deployed before that runs under the
20-char ("legacy") names; redeploying it with the current engine renames every input whose
sanitized path is longer than 20 chars and re-ingests it. Pin those inputs to their legacy
names IN THE SAME DEPLOY as the engine update. Only do this for pipelines that have NOT yet
run the new engine — a pipeline that already re-ingested is on the new names, and pinning it
back would resume the stale legacy checkpoints and duplicate again.

SDP only. SSS also keys its silver and gold checkpoint folders with the same sanitizer, so a
legacy SSS pipeline would still replay silver/gold with every bronze input pinned — this tool
does not cover that.

Usage:
    # Report each input: deployed flow name, legacy name, and whether it changed
    python3 vault/bronze_flow_names.py pipelines/customers/acme/preset.yaml

    # Verify against the flows the live pipeline actually has (always do this before deploy).
    # FILE holds the event-log query output (any format; bronze_* names are extracted),
    # or '-' for stdin. Exit 1 if the deploy would create a flow the pipeline doesn't have.
    python3 vault/bronze_flow_names.py PRESET --live live_flows.txt [--allow-new]

    # Print the autoloader.inputs block with legacy names pinned (YAML on stdout, report on
    # stderr). With --live, pins only inputs whose legacy name is live and current name isn't.
    python3 vault/bronze_flow_names.py PRESET --live live_flows.txt --pin-legacy > pins.yaml

Flow names are compared case-insensitively: SDP lowercases flow names (the event log only ever
shows lowercase, e.g. a path segment feed-AbCdEf123 runs as ..._feed_abcdef123), so a derived
mixed-case name and its lowercase event-log spelling are the same flow and the same checkpoint.
Generated pins use the lowercase (event-log) spelling.

Get the live names (SQL editor or Statement Execution API) — the query is in
docs/sailfish_features/checkpoint-management.md, "Pinning Bronze Flow Names", step 1. Use
the names from the LATEST update that ran bronze, not all history: the log keeps every flow
that ever ran, so a pipeline that already re-ingested lists its old names too.

Exit code: 0 OK; 1 preset errors, no inputs, or (--live) a flow would be new / a pin is unsafe.

The rules here MUST stay identical to src/dsl.py (bronze_flow_key, normalize_input,
expand_inputs) and src/utils.py (sanitize_string_for_flow_name). They are duplicated because
vault scripts run without pyspark, and src/utils.py imports pyspark at load.
"""

import argparse
import re
import sys
from pathlib import Path

import yaml

PREFIX = "bronze_"
CURRENT_WINDOW = 64
LEGACY_WINDOW = 20      # before aa89185 (2026-07-16)
INPUT_ENTRY_KEYS = {"path", "options", "flow_name"}
PINNED_RE = re.compile(r"bronze_[A-Za-z0-9]+(?:_[A-Za-z0-9]+)*")   # use fullmatch
# A bronze_* token that is the LAST segment of a (possibly qualified) name — not a catalog or
# schema that happens to start with bronze_ (those are followed by a ".").
LIVE_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9_])bronze_[A-Za-z0-9_]*[A-Za-z0-9](?![A-Za-z0-9_.])")


class _NoAliasDumper(yaml.SafeDumper):
    """Write shared options blocks out in full — no &id001 anchors in a pasteable snippet."""
    def ignore_aliases(self, data):
        return True


def sanitize(s: str, window: int = CURRENT_WINDOW) -> str:
    """Mirror of src/utils.py sanitize_string_for_flow_name, with a selectable window."""
    return re.sub(r"[^a-zA-Z0-9]+", "_", s)[-window:].strip("_")


def inspect_inputs(inputs) -> tuple[list[dict], list[str]]:
    """Expand autoloader.inputs like dsl.expand_inputs, collecting errors instead of raising.

    Returns (rows, errors). One row per path:
      path, options, pinned (bare flow_name or None), flow (deployed SDP flow name),
      current (derived name today), legacy (derived name before 2026-07-16), entry (index).
    """
    rows, errors = [], []
    if not isinstance(inputs, list):
        return rows, [f"autoloader.inputs must be a list, got {type(inputs).__name__}"]
    for i, entry in enumerate(inputs):
        if isinstance(entry, str):
            paths, opts, pinned = [entry], None, None
        elif isinstance(entry, dict):
            unknown = sorted(map(str, set(entry) - INPUT_ENTRY_KEYS))
            if unknown:
                errors.append(
                    f"autoloader.inputs[{i}] has unknown key(s) {unknown} — allowed: "
                    f"{sorted(INPUT_ENTRY_KEYS)} (a misspelled flow_name would be ignored "
                    f"and re-ingest the input)"
                )
            p, opts, pinned = entry.get("path"), entry.get("options"), entry.get("flow_name")
            if "flow_name" in entry and pinned is None:
                # Blank "flow_name:" loads as None; falling back to the derived name re-ingests.
                errors.append(f"autoloader.inputs[{i}] 'flow_name' is empty: {entry!r}")
            if opts is not None and not isinstance(opts, dict):
                errors.append(f"autoloader.inputs[{i}] 'options' must be a mapping: {entry!r}")
            if isinstance(opts, dict) and "flow_name" in opts:
                errors.append(
                    f"autoloader.inputs[{i}] has 'flow_name' under 'options' — move it up next "
                    f"to 'path' (under options it is not a pin)"
                )
            if isinstance(p, str) and p:
                paths = [p]
            elif isinstance(p, list) and p and all(isinstance(x, str) and x for x in p):
                paths = p
                if pinned is not None:
                    errors.append(
                        f"autoloader.inputs[{i}] 'flow_name' names one stream but 'path' is a "
                        f"list — split it into one entry per path, each with its own flow_name"
                    )
                    pinned = None
            else:
                errors.append(
                    f"autoloader.inputs[{i}] 'path' must be a non-empty string or list of "
                    f"strings: {entry!r}"
                )
                continue
            if pinned is not None:
                # Accept the event log's qualified form; SDP registers the bare name.
                bare = pinned.rsplit(".", 1)[-1] if isinstance(pinned, str) else None
                if not (bare and PINNED_RE.fullmatch(bare)):
                    errors.append(
                        f"autoloader.inputs[{i}] flow_name {pinned!r} must be the SDP flow name "
                        f"from the event log: 'bronze_' + letters, digits, single underscores, "
                        f"optionally qualified as <catalog>.<schema>.bronze_..."
                    )
                    bare = None
                pinned = bare
        else:
            errors.append(
                f"autoloader.inputs[{i}] must be a string or mapping, got {type(entry).__name__}"
            )
            continue
        for path in paths:
            current = PREFIX + sanitize(path)
            rows.append({
                "entry": i, "path": path, "options": opts, "pinned": pinned,
                "flow": pinned or current, "current": current,
                "legacy": PREFIX + sanitize(path, LEGACY_WINDOW),
            })

    seen_paths, reported, flows = set(), set(), {}
    for r in rows:
        if r["path"] in seen_paths:
            if r["path"] not in reported:
                errors.append(f"autoloader.inputs: duplicate path '{r['path']}'")
                reported.add(r["path"])
            continue
        seen_paths.add(r["path"])
        if r["flow"].lower() in flows:  # SDP flow names are case-insensitive
            errors.append(
                f"autoloader.inputs: '{flows[r['flow'].lower()]}' and '{r['path']}' both resolve to flow "
                f"name '{r['flow']}' (flow names are case-insensitive) — make their trailing path "
                f"segments distinct, or fix the pinned flow_name"
            )
        flows.setdefault(r["flow"].lower(), r["path"])
    return rows, errors


def read_live(arg: str) -> set[str]:
    """Bronze flow names from event-log output, lowercased (SDP flow names are case-insensitive)."""
    text = sys.stdin.read() if arg == "-" else Path(arg).read_text()
    return {n.lower() for n in LIVE_TOKEN_RE.findall(text)}


def same_flow(a, b) -> bool:
    """True if two flow names are the same SDP flow (case-insensitive)."""
    return a is not None and b is not None and a.lower() == b.lower()


def needs_pin(r: dict, live) -> bool:
    """Pin to the legacy name? Without live names: whenever it differs from the current name.
    With live names: only if the pipeline really runs the legacy name and not the current one
    (so new inputs, and pipelines already on current names, are left alone)."""
    if r["pinned"] or same_flow(r["legacy"], r["current"]):
        return False
    return live is None or (r["legacy"].lower() in live and r["current"].lower() not in live)


def pinned_inputs(inputs, rows, live=None) -> list:
    """autoloader.inputs with flow_name pinned to the legacy name where needs_pin()."""
    by_entry: dict[int, list[dict]] = {}
    for r in rows:
        by_entry.setdefault(r["entry"], []).append(r)
    out = []
    for i, entry in enumerate(inputs):
        entry_rows = by_entry.get(i, [])
        if not any(needs_pin(r, live) for r in entry_rows):
            out.append(entry)
            continue
        # One entry per path so each can carry its own flow_name.
        for r in entry_rows:
            new = {"path": r["path"]}
            if r["options"]:
                new["options"] = r["options"]
            if r["pinned"]:
                new["flow_name"] = r["pinned"]
            elif needs_pin(r, live):
                new["flow_name"] = r["legacy"].lower()   # the event-log spelling
            out.append(new if len(new) > 1 else r["path"])
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("preset", type=Path)
    ap.add_argument("--live", metavar="FILE", help="live flow names (event-log output), '-' = stdin")
    ap.add_argument("--allow-new", action="store_true",
                    help="with --live: allow flows the pipeline doesn't have yet (genuinely new inputs)")
    ap.add_argument("--pin-legacy", action="store_true",
                    help="print autoloader.inputs (YAML, stdout) with legacy names pinned; report goes to stderr")
    args = ap.parse_args()
    if args.allow_new and not args.live:
        ap.error("--allow-new only applies with --live")
    # With --pin-legacy, stdout carries only the YAML block so it can be redirected to a file.
    out = sys.stderr if args.pin_legacy else sys.stdout

    def say(msg=""):
        print(msg, file=out)

    try:
        preset = yaml.safe_load(args.preset.read_text()) or {}
        live = read_live(args.live) if args.live else None
    except (OSError, yaml.YAMLError) as e:
        say(f"  ✗  {e}")
        return 1
    inputs = (preset.get("autoloader") or {}).get("inputs") or []
    rows, errors = inspect_inputs(inputs)
    if not inputs:
        errors.append("autoloader.inputs is missing or empty")
    for e in errors:
        say(f"  ✗  {e}")
    if errors:
        return 1

    say(f"{args.preset}  —  {len(rows)} bronze input(s)\n")
    changed = 0
    for r in rows:
        if r["pinned"]:
            status = "pinned"
            if not (same_flow(r["pinned"], r["legacy"]) or same_flow(r["pinned"], r["current"])):
                status += (" — matches neither the legacy nor the current name of this path; "
                           "fine if copied from the event log, but a pinned path must never be "
                           "edited (the old checkpoint does not carry over to a new path)")
        elif same_flow(r["legacy"], r["current"]):
            status = "same under legacy and current naming"
        else:
            status = f"CHANGED — legacy name was {r['legacy']}"
            changed += 1
        say(f"  {r['flow']}\n      path:   {r['path']}\n      status: {status}")
    if changed:
        say(f"\n  {changed} unpinned input(s) were named differently before 2026-07-16. If this "
            f"pipeline still runs the legacy names, pin them (--pin-legacy) or they re-ingest.")

    rc = 0
    if args.pin_legacy:
        block = pinned_inputs(inputs, rows, live)
        _, block_errors = inspect_inputs(block)
        if block_errors:
            # e.g. two paths that shared a 20-char suffix — they could not both have run on
            # legacy names, so this pipeline isn't on legacy naming for those inputs.
            for e in block_errors:
                say(f"  ✗  generated block is invalid: {e}")
            return 1
        print(yaml.dump({"inputs": block}, Dumper=_NoAliasDumper,
                        sort_keys=False, default_flow_style=False, width=1000), end="")
        say("\n  (autoloader.inputs block written to stdout)")

    if live is not None:
        if not live:
            say(f"\n  ✗  no bronze_* flow names found in {args.live}")
            return 1
        say(f"\n── vs live pipeline ({len(live)} bronze flow(s)) ──")
        # With --pin-legacy, check the names the generated block would deploy.
        check = inspect_inputs(pinned_inputs(inputs, rows, live))[0] if args.pin_legacy else rows
        deployed = {r["flow"].lower() for r in check}
        allowed_new = 0
        for r in check:
            if r["flow"].lower() in live:
                if (r["pinned"] and not same_flow(r["current"], r["flow"])
                        and r["current"].lower() in live):
                    say(f"  ✗  {r['flow']}  pinned, but the current name {r['current']} is live too "
                        f"— this input already re-ingested under the new name; the pinned "
                        f"checkpoint is stale. Drop the pin.")
                    rc = 1
                else:
                    say(f"  ✓  {r['flow']}")
                continue
            hint = ""
            if not r["pinned"] and r["legacy"].lower() in live:
                hint = f" — live has the legacy name; pin flow_name: {r['legacy'].lower()}"
            elif r["pinned"] and r["current"].lower() in live:
                hint = f" — live has the derived name {r['current'].lower()}; drop or fix the pin"
            elif r["pinned"]:
                hint = " — pinned name not in the live pipeline (typo?)"
            if args.allow_new and not hint:
                say(f"  +  {r['flow']}  NEW (allowed) — ingests {r['path']} from scratch")
                allowed_new += 1
            else:
                say(f"  ✗  {r['flow']}  NEW — would re-ingest {r['path']} from scratch{hint}")
                rc = 1
        for name in sorted(live - deployed):
            say(f"  ⚠  {name}  live but not in this preset — its input is gone or renamed "
                f"(checkpoint orphaned; fine only if the input was removed on purpose)")
        if rc:
            say("\n  ✗  deploying this preset would create new bronze flows or resume stale ones")
        elif allowed_new:
            say(f"\n  ⚠  {allowed_new} NEW flow(s) will ingest from scratch (allowed with --allow-new); "
                f"every other bronze flow resumes an existing checkpoint")
        else:
            say("\n  ✓  every bronze flow resumes an existing checkpoint")
    return rc


if __name__ == "__main__":
    sys.exit(main())
