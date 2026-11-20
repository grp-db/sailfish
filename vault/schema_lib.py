#!/usr/bin/env python3
"""
Sailfish OCSF gold schema — markdown as single source of truth.

`docs/schemas/<table>.md` holds each gold table's column definitions (a fenced
```sql block of `name TYPE COMMENT '...'` lines). Those blocks are authoritative:
`notebooks/ddl/create_ocsf_tables.py` has its per-table column bodies *spliced in*
from them — the notebook keeps its own headers, `USING delta`, and per-table
`TBLPROPERTIES` (Delta infra) untouched.

Commands (run from repo root):
  python3 vault/schema_lib.py docs      # (re)write docs/schemas/ from the DDL   [bootstrap]
  python3 vault/schema_lib.py sync       # splice column bodies from docs/schemas/ into the DDL
  python3 vault/schema_lib.py check      # verify DDL column bodies == docs/schemas/  (CI-friendly)
  python3 vault/schema_lib.py proof      # round-trip: docs<-DDL then DDL<-docs, diff must be empty

The agent and Genie load the structured schema via `load_schema()`.
"""
from __future__ import annotations
import re
import sys
import difflib
import pathlib

REPO = pathlib.Path(__file__).resolve().parents[1]
DDL = REPO / "notebooks" / "ddl" / "create_ocsf_tables.py"
OUT = REPO / "docs" / "schemas"

CATEGORY_ORDER = [
    "System Activity", "Findings", "Identity & Access Management",
    "Network Activity", "Discovery", "Application Activity", "Uncategorized",
]

_TABLE_RE = re.compile(
    r"CREATE OR REPLACE TABLE `\{catalog_name\}`\.`\{gold_database\}`\.(\w+)\s*\("
)


def _catalog_gold(text: str) -> tuple[str, str]:
    c = re.search(r"catalog_name\s*=\s*['\"]([^'\"]+)['\"]", text)
    g = re.search(r"gold_database\s*=\s*['\"]([^'\"]+)['\"]", text)
    return (c.group(1) if c else "sailfish", g.group(1) if g else "ocsf")


def _headers_above(lines: list[str], create_line_idx: int) -> list[str]:
    out, i = [], create_line_idx - 1
    while i >= 0:
        ln = lines[i].rstrip()
        if ln.startswith("# COMMAND") or ln.startswith("# MAGIC") or not ln.startswith("#"):
            break
        out.append(ln.lstrip("#").strip())
        i -= 1
    return list(reversed(out))


def split_columns(body: str) -> list[str]:
    cols, cur, depth, inq = [], [], 0, False
    for c in body:
        if inq:
            cur.append(c)
            if c == "'":
                inq = False
        elif c == "'":
            inq = True; cur.append(c)
        elif c in "<(":
            depth += 1; cur.append(c)
        elif c in ">)":
            depth -= 1; cur.append(c)
        elif c == "," and depth == 0:
            cols.append("".join(cur)); cur = []
        else:
            cur.append(c)
    if "".join(cur).strip():
        cols.append("".join(cur))
    return [c.strip() for c in cols if c.strip()]


def parse_ddl(text: str | None = None) -> list[dict]:
    if text is None:
        text = DDL.read_text()
    catalog, gold = _catalog_gold(text)
    lines = text.splitlines()
    tables = []
    for m in _TABLE_RE.finditer(text):
        table = m.group(1)
        open_p = text.index("(", m.start())
        using = text.index("USING delta", open_p)
        close = text.rindex(")", open_p, using)
        region = text[open_p + 1: close]
        body = region.strip("\n")

        hdr = _headers_above(lines, text[: m.start()].count("\n"))
        title, uid, cat, ref, desc = table, "", "", "", []
        for h in hdr:
            hm = re.match(r"(.+?)\s*\(Class UID:\s*(\d+),\s*Category:\s*(.+?)\)", h)
            if hm:
                title, uid, cat = hm.group(1).strip(), hm.group(2), hm.group(3).strip()
            elif h.lower().startswith("reference:"):
                ref = h.split(":", 1)[1].strip()
            else:
                desc.append(h)
        tables.append(dict(table=table, title=title, class_uid=uid, category=cat,
                           ref=ref, desc=desc, body=body, region=region,
                           open=open_p, close=close, catalog=catalog, gold=gold,
                           ncols=len(split_columns(body))))
    return tables


# ---------- markdown <-> body ----------

def render_md(t: dict) -> str:
    o = [f"# {t['title']}", ""]
    o.append(f"- **Gold table:** `{t['catalog']}.{t['gold']}.{t['table']}`")
    if t["class_uid"]:
        o.append(f"- **OCSF class:** {t['title']} · class_uid `{t['class_uid']}`")
    if t["category"]:
        o.append(f"- **Category:** {t['category']}")
    if t["ref"]:
        o.append(f"- **OCSF reference:** [{t['ref']}]({t['ref']})")
    o.append("")
    if t["desc"]:
        o.append("> " + "\n>\n> ".join(t["desc"]))
        o.append("")
    o.append(f"## Schema ({t['ncols']} columns)")
    o.append("")
    o.append("> **Source of truth.** These column definitions drive the gold table: "
             "`notebooks/ddl/create_ocsf_tables.py` has this block spliced in by "
             "`vault/schema_lib.py sync`. Edit columns here, then run sync.")
    o.append("")
    o.append("```sql")
    o.append(t["body"])
    o.append("```")
    o.append("")
    return "\n".join(o)


def read_body_from_md(path: pathlib.Path) -> str:
    text = path.read_text()
    m = re.search(r"```sql\n(.*?)\n```", text, re.S)
    if not m:
        raise ValueError(f"no ```sql schema block found in {path}")
    return m.group(1).strip("\n")


def render_index(tables: list[dict]) -> str:
    by_cat: dict[str, list[dict]] = {}
    for t in tables:
        by_cat.setdefault(t["category"] or "Uncategorized", []).append(t)
    o = ["# OCSF Gold Table Schemas", ""]
    o.append(f"Single source of truth for all **{len(tables)}** OCSF 1.7.0 gold table schemas. "
             "The [OCSF DDL](../../notebooks/ddl/create_ocsf_tables.py) is kept in sync from these "
             "files via `vault/schema_lib.py`.")
    o.append("")
    order = [c for c in CATEGORY_ORDER if c in by_cat] + \
            [c for c in sorted(by_cat) if c not in CATEGORY_ORDER]
    for cat in order:
        o.append(f"## {cat}")
        o.append("")
        o.append("| Table | Class UID | Columns |")
        o.append("|-------|-----------|---------|")
        for t in sorted(by_cat[cat], key=lambda x: x["table"]):
            o.append(f"| [{t['title']}]({t['table']}.md) | `{t['class_uid']}` | {t['ncols']} |")
        o.append("")
    return "\n".join(o)


# ---------- public API for agent / genie ----------

def load_schema() -> dict[str, dict]:
    """Return {table: {title, class_uid, category, ref, columns:[(name,type,comment)]}}
    parsed from docs/schemas/ (the source of truth)."""
    schema = {}
    for md in sorted(OUT.glob("*.md")):
        if md.name == "README.md":
            continue
        body = read_body_from_md(md)
        cols = []
        for c in split_columns(body):
            mm = re.match(r"([A-Za-z_][A-Za-z0-9_]*)\s+(.*)", c, re.S)
            name, rest = mm.group(1), mm.group(2).strip()
            i = rest.find(" COMMENT '")
            typ = " ".join((rest[:i] if i >= 0 else rest).split())
            com = rest[i + len(" COMMENT '"):].rstrip("'").strip() if i >= 0 else ""
            cols.append((name, typ, com))
        schema[md.stem] = dict(columns=cols)
    return schema


# ---------- commands ----------

def cmd_docs():
    tables = parse_ddl()
    OUT.mkdir(parents=True, exist_ok=True)
    for t in tables:
        (OUT / f"{t['table']}.md").write_text(render_md(t))
    (OUT / "README.md").write_text(render_index(tables))
    print(f"wrote {len(tables)} schema docs + index → {OUT.relative_to(REPO)}/")


def _regen_ddl_text() -> str:
    """Splice each table's column body from docs/schemas/ into the DDL text."""
    text = DDL.read_text()
    tables = parse_ddl(text)
    # apply from last to first so offsets stay valid
    for t in sorted(tables, key=lambda x: x["open"], reverse=True):
        md = OUT / f"{t['table']}.md"
        body = read_body_from_md(md)
        text = text[: t["open"] + 1] + "\n" + body + text[t["close"]:]
    return text


def cmd_sync():
    new = _regen_ddl_text()
    DDL.write_text(new)
    print(f"synced column bodies from {OUT.relative_to(REPO)}/ into {DDL.relative_to(REPO)}")


def _comment_class_uid(body: str) -> str | None:
    """Class UID stated in the class_uid column COMMENT (e.g. '...identifier: 1002 for Kernel...')."""
    col = next((c for c in split_columns(body) if c.startswith("class_uid ")), None)
    m = re.search(r"COMMENT '[^']*?:\s*(\d+)\b", col or "")
    return m.group(1) if m else None


def cmd_check() -> int:
    tables = parse_ddl()
    ddl_bodies = {t["table"]: t["body"] for t in tables}
    docs = {p.stem for p in OUT.glob("*.md") if p.name != "README.md"}
    problems = []
    # 1) every DDL table has a schema doc and every schema doc has a DDL table
    problems += [f"{tbl}: no docs/schemas/{tbl}.md" for tbl in sorted(set(ddl_bodies) - docs)]
    problems += [f"{tbl}: docs/schemas/{tbl}.md has no CREATE TABLE in the DDL" for tbl in sorted(docs - set(ddl_bodies))]
    # 2) column bodies match the schema docs (the source of truth)
    drift = [tbl for tbl in ddl_bodies if tbl in docs and read_body_from_md(OUT / f"{tbl}.md") != ddl_bodies[tbl]]
    if drift:
        problems.append(f"column bodies differ between DDL and docs/schemas: {', '.join(drift)}")
    # 3) the DDL header '(Class UID: N, ...)' agrees with the class_uid column comment;
    #    render_md/render_index publish the header value, so a stale header ships the wrong UID
    for t in tables:
        uid = _comment_class_uid(t["body"])
        if t["class_uid"] and uid is not None and uid != t["class_uid"]:
            problems.append(f"{t['table']}: header Class UID {t['class_uid']} != class_uid comment {uid}")
    if problems:
        print(f"DRIFT: {len(problems)} problem(s):")
        for msg in problems:
            print(f"  - {msg}")
        return 1
    print(f"OK: all {len(ddl_bodies)} table column bodies match docs/schemas/; class_uid headers agree")
    return 0


def cmd_proof() -> int:
    original = DDL.read_text()
    tables = parse_ddl(original)
    # 1) docs <- DDL (temp, in memory via render + parse)
    OUT.mkdir(parents=True, exist_ok=True)
    for t in tables:
        (OUT / f"{t['table']}.md").write_text(render_md(t))
    (OUT / "README.md").write_text(render_index(tables))
    # 2) DDL <- docs
    regen = _regen_ddl_text()
    # 3) diff
    if regen == original:
        print(f"PROOF PASSED ✅  round-trip through docs/schemas/ reproduces "
              f"create_ocsf_tables.py byte-for-byte ({len(tables)} tables).")
        return 0
    diff = list(difflib.unified_diff(
        original.splitlines(), regen.splitlines(),
        "create_ocsf_tables.py (original)", "regenerated-from-docs", lineterm=""))
    print(f"PROOF FAILED ❌  {sum(1 for d in diff if d and d[0] in '+-' and d[:2] not in ('+++','---'))} differing lines:")
    print("\n".join(diff[:120]))
    return 1


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "proof"
    sys.exit({"docs": cmd_docs, "sync": cmd_sync, "check": cmd_check, "proof": cmd_proof}[cmd]() or 0)
