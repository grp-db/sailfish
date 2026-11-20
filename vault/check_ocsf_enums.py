#!/usr/bin/env python3
"""
Check every OCSF class identity and enum value in the repo against OCSF 1.7.0.

Authority: docs/ocsf_ddl_fields/ocsf-1.7.0-enums.json, generated from the official OCSF v1.7.0
schema files by vault/build_ocsf_enums.py. Surfaces checked:

  1. docs/ocsf_ddl_fields/ocsf-ids.md       every enum table, class table and category table
  2. docs/schemas/*.md (the DDL source)      header class/category, enum COMMENTs, activity examples
  3. notebooks/ddl/comment_ocsf_tables.py    column comments as applied per table, table descriptions
  4. ocsf/**/*.yaml templates                class identity, type_uid/type_name, id<->name pairs, hints
  5. pipelines/**/*.yaml presets             same as templates, plus OCSF-valid ids for every enum
  6. .agents/skills/sailfish/**/*.md         catalog rows, per-table enum rows, enum tables, by-class lists
  7. notebooks/sql_queries, sql_dashboards   enum predicates (id must exist; inline label must match)
  8. presets build                           src/dsl.py generate_field_exprs on every silver/gold entry

Rules:
  - an id must exist in the class's OCSF enum (top-level, struct sub-field, or inside named_struct)
  - a name paired with an id (CASE branches, ELSE branches, literals, a constant id with a name CASE)
    must be the exact OCSF caption, case included; only 99 (Other) may carry the source-specific
    value, and never another id's caption (OCSF)
  - a source value that is itself an OCSF caption ('PATCH', 'CAPTCHA', 'RemoteInteractive') must map
    to that caption's id; an id that falls back to 0 (Unknown) must not pair with a source-value name
  - no unreachable CASE branches: a value already matched by an earlier LIKE 'prefix%' or = 'value'
  - type_name is the type_uid caption: derived from activity_name / activity_id (never a copy of the
    activity CASE), 'Class: Other' for 99, and the exact caption when activity_id is a literal
  - "(e.g., ...)" examples, template hints and code examples must use OCSF captions; by-class
    activity lists must be complete
  - a name copied from another field must share its enum; an id must not be copied from a name string
  - no YAML '#' text inside SQL block scalars (Spark SQL has no '#' comments)
  - SQL: no range predicates on enums that contain 99, failure is status_id = 2 (not != 1),
    string comparisons must match the caption's case, and enum legends must match OCSF
  - class identity and type_uid = class_uid * 100 + activity_id everywhere

Usage:
    python3 vault/check_ocsf_enums.py          # exit 1 on any ERROR
"""
from __future__ import annotations
import ast
import json
import pathlib
import re
import sys

REPO = pathlib.Path(__file__).resolve().parents[1]
TRUTH = json.loads((REPO / "docs/ocsf_ddl_fields/ocsf-1.7.0-enums.json").read_text())["tables"]
sys.path.insert(0, str(REPO / "vault"))
import schema_lib  # noqa: E402
import yaml  # noqa: E402

problems: list[tuple[str, str, int, str]] = []


def rel(f) -> str:
    return str(pathlib.Path(f).resolve().relative_to(REPO))


def err(f, ln, msg):
    problems.append(("ERROR", rel(f), ln, msg))


def warn(f, ln, msg):
    problems.append(("WARN", rel(f), ln, msg))


def norm(s) -> str:
    return re.sub(r"[^a-z0-9]", "", re.sub(r"\([^)]*\)", "", str(s or "").lower()))


def enum(tbl: str, attr: str) -> dict[int, str]:
    return {int(k): v for k, v in TRUTH[tbl]["enums"].get(attr, {}).get("values", {}).items()}


def senum(tbl: str, path: str) -> dict[int, str]:
    """Enum of a struct/array sub-field (e.g. connection_info.direction_id), from the OCSF object."""
    return {int(k): v for k, v in TRUTH[tbl].get("struct_enums", {}).get(path, {}).get("values", {}).items()}


def any_senum(path_suffix: str) -> dict[int, str] | None:
    """The enum for a struct path suffix if every table that has it agrees (else None = ambiguous)."""
    found = {json.dumps(v["values"], sort_keys=True) for t in TRUTH.values() for p, v in t.get("struct_enums", {}).items()
             if p == path_suffix or p.endswith("." + path_suffix)}
    return {int(k): v for k, v in json.loads(found.pop()).items()} if len(found) == 1 else None


NAME_OF = {"activity": "activity_id", "activity_name": "activity_id", "action": "action_id", "disposition": "disposition_id",
           "status": "status_id", "severity": "severity_id", "rcode": "rcode_id", "auth_protocol": "auth_protocol_id",
           "logon_type": "logon_type_id", "type": "type_id", "injection_type": "injection_type_id", "direction": "direction_id",
           "risk_level": "risk_level_id", "confidence": "confidence_id", "impact": "impact_id", "priority": "priority_id",
           "verdict": "verdict_id", "auth_type": "auth_type_id"}


def check_examples(f, ln, tbl, col, text, where, tr=None):
    """'(e.g., A, B)' examples for a name column must be OCSF captions of its *_id enum."""
    tr = tr if tr is not None else enum(tbl, NAME_OF.get(col, ""))
    m = re.search(r"\(e\.g\.,\s*([^)]*)\)", text)
    if not tr or not m:
        return
    caps = {norm(v): v for v in tr.values()}
    for x in (y.strip() for y in m.group(1).split(",")):
        if x and norm(x) not in caps:
            err(f, ln, f"{where}: example {x!r} is not an OCSF {col} caption for {tbl} ({', '.join(sorted(set(tr.values())))})")
        elif x and not exact(x, caps[norm(x)]):
            err(f, ln, f"{where}: example {x!r}: write the exact OCSF caption {caps[norm(x)]!r}")


SHARED = ("action_id", "disposition_id", "severity_id")   # identical in every class
ANY_EVENT = "network_activity"                             # a class with the event-style shared enums
PAIR_RE = re.compile(r"(?<![\w.])(\d+)\s*=\s*([A-Za-z][A-Za-z0-9 /&'_.-]*?)(?=\s*(?:,|;|\)|\(|$|\||—|\.\s| \d+=|'))")


def exact(v, cap) -> bool:
    """v is the caption as written: exact, or exact plus a trailing '(annotation)' when the caption has none."""
    v = v.strip().rstrip(".")
    return v == cap or ("(" not in cap and re.sub(r"\s*\([^)]*\)$", "", v) == cap)


def check_pairs(f, ln, tbl, attr, text, where, tr=None):
    tr = tr if tr is not None else (enum(tbl, attr) or senum(tbl, attr))
    if not tr:
        return
    for m in PAIR_RE.finditer(text):
        k, v = int(m.group(1)), m.group(2).strip()
        rest = text[m.end():].lstrip()   # PAIR_RE stops at '(' — a caption may end in '(IPv4)'
        if k in tr and "(" in tr[k] and rest.startswith(tr[k][tr[k].index("("):]):
            v = f"{v} {tr[k][tr[k].index('('):]}"
        if k not in tr:
            err(f, ln, f"{where}: {attr} {k}={v!r} is not an OCSF 1.7.0 value for {tbl}")
        elif k != 99 and norm(v) != norm(tr[k]):
            err(f, ln, f"{where}: {attr} {k}={v!r} should be {tr[k]!r} ({tbl})")
        elif k != 99 and not exact(v, tr[k]):
            err(f, ln, f"{where}: {attr} {k}={v!r}: write the exact OCSF caption {tr[k]!r} ({tbl})")


TABLES = {t["table"]: t for t in schema_lib.parse_ddl()}
missing = sorted(set(TABLES) ^ set(TRUTH))
if missing:
    err(REPO / "docs/ocsf_ddl_fields/ocsf-1.7.0-enums.json", 0, f"table set differs from the DDL: {missing} (rebuild with vault/build_ocsf_enums.py)")


def md_rows(lines, i):
    rows = {}
    for j in range(i + 1, min(i + 80, len(lines))):
        if lines[j].startswith("#"):
            break
        m = re.match(r"\|\s*(\d+)\s*\|\s*([^|]+?)\s*\|", lines[j])
        if m:
            rows[int(m.group(1))] = (j + 1, m.group(2))
    return rows


def compare_table(f, i, rows, tr, label, complete=True):
    for k, (n, v) in rows.items():
        if k not in tr or norm(v) != norm(tr[k]):
            err(f, n, f"{label}: {k}={v!r}; OCSF 1.7.0: {tr.get(k, '(not defined)')!r}")
        elif k != 99 and not exact(v, tr[k]):
            err(f, n, f"{label}: {k}={v!r}: write the exact OCSF caption {tr[k]!r}")
    if complete:
        for k in sorted(set(tr) - set(rows)):
            err(f, i + 1, f"{label}: missing {k}={tr[k]}")


# ── 1. ocsf-ids.md ─────────────────────────────────────────────────────────────────────────────
IDS = REPO / "docs/ocsf_ddl_fields/ocsf-ids.md"
ids = IDS.read_text().splitlines()
by_uid = {str(v["class_uid"]): k for k, v in TRUTH.items()}
SECTION_TABLE = {"rcode_id": "dns_activity", "auth_protocol_id": "authentication", "logon_type_id": "authentication",
                 "auth_type_id": "ssh_activity", "direction_id": "email_activity", "confidence_id": "detection_finding",
                 "impact_id": "detection_finding", "risk_level_id": "detection_finding", "priority_id": "incident_finding",
                 "verdict_id": "incident_finding", "type_id": "datastore_activity", "injection_type_id": "process_activity"}
for i, ln in enumerate(ids):
    m = re.match(r"#### (.+?) \(class_uid (\d+)\)", ln)
    if m:
        tbl = by_uid.get(m.group(2))
        if not tbl:
            err(IDS, i + 1, f"unknown class_uid {m.group(2)}")
            continue
        if norm(m.group(1)) != norm(TRUTH[tbl]["class_name"]):
            err(IDS, i + 1, f"class name {m.group(1)!r} should be {TRUTH[tbl]['class_name']!r}")
        compare_table(IDS, i, md_rows(ids, i), enum(tbl, "activity_id"), f"{tbl} activity_id")
    m = re.match(r"### (\w+_id)\b", ln)
    if m and (m.group(1) in SHARED or m.group(1) in SECTION_TABLE):
        attr = m.group(1)
        compare_table(IDS, i, md_rows(ids, i), enum(SECTION_TABLE.get(attr, ANY_EVENT), attr), attr)
    if ln.startswith("### status_id"):
        blocks, cur = {}, None
        for j in range(i + 1, min(i + 60, len(ids))):
            if ids[j].startswith("### ") or ids[j].startswith("## "):
                break
            if ids[j].startswith("Event classes"):
                cur = ANY_EVENT
            elif ids[j].startswith("Detection Finding"):
                cur = "detection_finding"
            elif ids[j].startswith("Incident Finding"):
                cur = "incident_finding"
            mm = re.match(r"\|\s*(\d+)\s*\|\s*([^|]+?)\s*\|", ids[j])
            if mm and cur:
                blocks.setdefault(cur, {})[int(mm.group(1))] = (j + 1, mm.group(2))
        for tbl, rows in blocks.items():
            compare_table(IDS, i, rows, enum(tbl, "status_id"), f"status_id ({tbl})")
    m = re.match(r"\|\s*(\d+)\s*\|\s*([^|]+?)\s*\|\s*(\w[\w ]*?)\s*\|\s*$", ln)  # class_uid table rows
    if m and m.group(1) in by_uid and i > 0:
        tbl = by_uid[m.group(1)]
        if norm(m.group(2)) != norm(TRUTH[tbl]["class_name"]):
            err(IDS, i + 1, f"class_uid {m.group(1)} named {m.group(2)!r}; OCSF {TRUTH[tbl]['class_name']!r}")

for f in sorted((REPO / "docs/ocsf_ddl_fields").glob("*.md")):
    if f.name == "ocsf-ids.md":
        continue
    lines = f.read_text().splitlines()
    for i, l in enumerate(lines, 1):
        for attr in re.findall(r"`([\w.]*\w+_id)`", l):
            seg = l.split(attr, 1)[1]
            if not re.search(r"\d+\s*=\s*[A-Za-z]", seg):
                continue
            te = any_senum(attr) if "." in attr or attr not in ("type_id",) else None
            if te is None and attr in ("direction_id", "type_id"):
                continue  # ambiguous without the struct name
            te = te or any_senum(attr)
            if te:
                check_pairs(f, i, "?", attr, seg, f"struct doc", tr=te)
        mh = re.match(r"#+\s+`?((?:\w+\.)*\w+_id)`?\b", l)       # enum tables: "### type_id values"
        if mh:
            attr = mh.group(1)
            te = any_senum("user." + attr) if f.name == "ocsf-iam-common-structs.md" and attr == "type_id" else any_senum(attr)
            if te:
                compare_table(f, i - 1, md_rows(lines, i - 1), te, f"{attr} table", complete=False)

# ── 2. schema docs (DDL source of truth) ─────────────────────────────────────────────────────────
for tbl, t in TABLES.items():
    if tbl not in TRUTH:
        continue
    md = REPO / "docs/schemas" / f"{tbl}.md"
    tr = TRUTH[tbl]
    if str(tr["class_uid"]) != t["class_uid"]:
        err(md, 1, f"DDL header Class UID {t['class_uid']} should be {tr['class_uid']}")
    if norm(t["title"]) != norm(tr["class_name"]):
        err(md, 1, f"DDL header title {t['title']!r} should be {tr['class_name']!r}")
    if norm(t["category"]) != norm(tr["category_name"]):
        err(md, 1, f"DDL header category {t['category']!r} should be {tr['category_name']!r}")
    for n, line in enumerate(md.read_text().splitlines(), 1):
        m = re.match(r"\s*(\w+)\s+\w+.*?COMMENT '(.*)',?\s*$", line)
        if not m:
            continue
        col, com = m.group(1), m.group(2)
        if col in tr["enums"]:
            check_pairs(md, n, tbl, col, com, f"{col} comment")
        mu = re.search(r":\s*(\d+)\b", com)
        if col in ("class_uid", "category_uid") and mu and mu.group(1) != str(tr[col]):
            err(md, n, f"{col} comment says {mu.group(1)}, should be {tr[col]}")
        if col in NAME_OF and NAME_OF[col] in tr["enums"]:
            check_examples(md, n, tbl, col, com, f"{col} comment")
        if col in ("class_name", "type_name") and "File Activity" in com and tr["class_name"] != "File Activity":
            err(md, n, f"{col} comment names 'File Activity'; OCSF class is {tr['class_name']!r}")

# ── 3. comment notebook ──────────────────────────────────────────────────────────────────────────
CN = REPO / "notebooks/ddl/comment_ocsf_tables.py"
cn_tree = ast.parse(CN.read_text())


def assigned(name):
    for node in cn_tree.body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == name:
            return node.value


def kv(d):
    return {ast.literal_eval(k): (ast.literal_eval(v), k.lineno) for k, v in zip(d.keys, d.values)}


common = kv(assigned("_COMMON_COMMENTS"))
finding_status = kv(assigned("_FINDING_STATUS"))
overrides = {ast.literal_eval(k): (finding_status if isinstance(v, ast.Name) else kv(v))
             for k, v in zip(assigned("_TABLE_OVERRIDES").keys, assigned("_TABLE_OVERRIDES").values)}
for tbl in TRUTH:
    for col, (text, ln) in {**common, **overrides.get(tbl, {})}.items():
        generic_activity = col == "activity_id" and "activity_id" not in overrides.get(tbl, {})
        if col in TRUTH[tbl]["enums"] and not generic_activity:
            check_pairs(CN, ln, tbl, col, text, f"comment applied to {tbl}.{col}")
        generic_name = col in ("activity", "activity_name") and col not in overrides.get(tbl, {})
        if col in NAME_OF and NAME_OF[col] in TRUTH[tbl]["enums"] and not generic_name:
            check_examples(CN, ln, tbl, col, text, f"comment applied to {tbl}.{col}")
tc = assigned("_TABLE_COMMENTS")
for k, v in zip(tc.keys, tc.values):
    tbl, text = ast.literal_eval(k), ast.literal_eval(v)
    m = re.search(r"\(class (\d+)\)", text)
    if tbl in TRUTH and m and m.group(1) != str(TRUTH[tbl]["class_uid"]):
        err(CN, k.lineno, f"{tbl} description says class {m.group(1)}, should be {TRUTH[tbl]['class_uid']}")

# ── 4/5. templates and presets ─────────────────────────────────────────────────────────────────────
PAIRS = [("activity_id", "activity_name"), ("disposition_id", "disposition"), ("action_id", "action"),
         ("status_id", "status"), ("severity_id", "severity"), ("auth_protocol_id", "auth_protocol"),
         ("logon_type_id", "logon_type"), ("rcode_id", "rcode"), ("direction_id", "direction"),
         ("confidence_id", "confidence"), ("impact_id", "impact"), ("risk_level_id", "risk_level"),
         ("priority_id", "priority"), ("verdict_id", "verdict"), ("auth_type_id", "auth_type"), ("type_id", "type")]
WHEN = re.compile(r"WHEN\s+(.+?)\s+THEN\s+('(?:[^']|'')*'|-?\d+)", re.I | re.S)
INT_LIT = re.compile(r"\s*(?:CAST\()?\s*'?(-?\d+)'?\s*(?:AS\s+(?:INT|BIGINT)\s*\))?\s*", re.I)


def value_of(field):
    for k in ("expr", "literal", "from"):
        if field.get(k) is not None:
            return k, str(field[k])
    return None, ""


def case_map(s):
    s2 = " ".join(s.split())
    out = {}
    simple = re.match(r"^(?:CAST\()?\s*CASE\s+(?!WHEN)(.+?)\s+WHEN", s2, re.I)
    subj = simple.group(1).strip() if simple else None
    for c, v in WHEN.findall(s2):
        key = " ".join((f"{subj} = {c.strip()}" if subj else c.strip()).split())
        out[key] = v[1:-1] if v.startswith("'") else int(v)
    for k, m in enumerate(re.finditer(r"ELSE\s+('(?:[^']|'')*'|-?\d+)", s2, re.I)):   # nested CASEs: ELSE, ELSE#1, ...
        out["ELSE" if k == 0 else f"ELSE#{k}"] = m.group(1)[1:-1] if m.group(1).startswith("'") else int(m.group(1))
    return out, subj


OR_RE, AND_RE = re.compile(r"\s+OR\s+", re.I), re.compile(r"\s+AND\s+", re.I)


def split_top(s, sep):
    """Split s on regex sep at parenthesis depth 0, outside quoted strings."""
    parts, depth, inq, last, i = [], 0, False, 0, 0
    while i < len(s):
        ch = s[i]
        if ch == "'":
            inq = not inq
        elif not inq and ch in "()":
            depth += 1 if ch == "(" else -1
        elif not inq and depth == 0:
            m = sep.match(s, i)
            if m and m.end() > i:
                parts.append(s[last:i])
                last = i = m.end()
                continue
        i += 1
    return [p.strip() for p in parts + [s[last:]]]


def strip_parens(p):
    while p.startswith("(") and p.endswith(")"):
        depth = 0
        for k, ch in enumerate(p):
            depth += (ch == "(") - (ch == ")")
            if depth == 0 and k < len(p) - 1:
                return p
        p = p[1:-1].strip()
    return p


def case_branches(v):
    """(subject, [(condition, then)]) for an expression that is a single, non-nested CASE; else (None, None)."""
    s = " ".join((v or "").split())
    m = re.match(r"^(?:CAST\(\s*)?CASE\s+(.*?)\s+END\b", s, re.I)
    if not m or len(re.findall(r"\bCASE\b", s, re.I)) != 1:
        return None, None
    body, subj = m.group(1), None
    if not re.match(r"WHEN\b", body, re.I):
        subj, _, rest = re.split(r"(\s+WHEN\s+)", body, maxsplit=1, flags=re.I) if re.search(r"\s+WHEN\s+", body, re.I) else (body, "", "")
        body = "WHEN " + rest
    body = split_top(body, re.compile(r"\s+ELSE\s+", re.I))[0]
    out = []
    for part in split_top(" " + body, re.compile(r"\s*\bWHEN\s+", re.I))[1:]:
        cond, _, then = (x.strip() for x in re.split(r"(\s+THEN\s+)", part, maxsplit=1, flags=re.I)) if re.search(r"\s+THEN\s+", part, re.I) else (part, "", "")
        out.append((cond, then))
    return (subj.strip() if subj else None), out


def compared_values(cond):
    """[(expr, value)] for every `expr = 'v'` / `expr IN ('a', 'b')` conjunct in a WHEN condition."""
    out = []
    for p in split_top(cond, OR_RE):
        for c in (strip_parens(x) for x in split_top(strip_parens(p), AND_RE)):
            me = re.fullmatch(r"(.+?)\s*(?<![!<>])=\s*'((?:[^']|'')*)'", c)
            mi = re.fullmatch(r"(.+?)\s+IN\s*\((.*)\)", c, re.I)
            if me:
                out.append((me.group(1).strip(), me.group(2)))
            elif mi and not re.search(r"\bNOT\s*$", mi.group(1), re.I):
                out += [(mi.group(1).strip(), x) for x in re.findall(r"'((?:[^']|'')*)'", mi.group(2))]
    return out


def last_else(v):
    m = list(re.finditer(r"\bELSE\s+(.+?)\s+END\b", " ".join((v or "").split()), re.I))
    return m[-1].group(1).strip() if m else None


def is_source_value(x):
    """True when an ELSE / expression yields a source value rather than a quoted caption or NULL."""
    return bool(x) and not x.startswith("'") and not re.fullmatch(r"(CAST\(\s*)?NULL(\s+AS\s+\w+\s*\))?", x, re.I)


def entry_spans(f):
    """[(table, start_line, end_line)] for gold entries, in file order."""
    lines = f.read_text().splitlines()
    starts = [(i, m.group(1)) for i, l in enumerate(lines) if (m := re.match(r"^  - name:\s*(\w+)\s*$", l))]
    return lines, [(name, s, (starts[k + 1][0] if k + 1 < len(starts) else len(lines))) for k, (s, name) in enumerate(starts)]


def check_entry(f, tbl, g, lines, span):
    tr = TRUTH[tbl]
    fields = {x.get("name"): x for x in (g.get("fields") or []) if isinstance(x, dict)}

    def line_of(name):
        for i in range(span[0], span[1]):
            if re.match(r"\s*- name:\s*" + re.escape(name) + r"\s*$", lines[i]):
                return i + 1
        return span[0] + 1

    for col in ("class_uid", "category_uid"):
        _, v = value_of(fields.get(col, {}))
        m = INT_LIT.fullmatch(v or "")
        if col in fields and m and int(m.group(1)) != tr[col]:
            err(f, line_of(col), f"{tbl}: {col} {m.group(1)} should be {tr[col]}")
    for col in ("class_name", "category_name"):
        k, v = value_of(fields.get(col, {}))
        if k == "literal" and v and norm(v) != norm(tr[col]):
            err(f, line_of(col), f"{tbl}: {col} {v!r} should be {tr[col]!r}")
    _, act = value_of(fields.get("activity_id", {}))
    act_lit = INT_LIT.fullmatch(act or "")
    _, tu = value_of(fields.get("type_uid", {}))
    if tu:
        lit = INT_LIT.fullmatch(tu)
        form = re.search(r"(\d+|class_uid)\s*\*\s*100\s*\+\s*activity_id", tu)
        if form and form.group(1) != "class_uid" and int(form.group(1)) != tr["class_uid"]:
            err(f, line_of("type_uid"), f"{tbl}: type_uid uses {form.group(1)} * 100; should be {tr['class_uid']} * 100")
        if lit and not (act_lit and int(lit.group(1)) == tr["class_uid"] * 100 + int(act_lit.group(1))):
            err(f, line_of("type_uid"), f"{tbl}: type_uid literal {lit.group(1)} doesn't equal class_uid * 100 + activity_id; "
                                        f"derive it: CAST({tr['class_uid']} * 100 + activity_id AS BIGINT)")
    k, v = value_of(fields.get("type_name", {}))
    m = re.search(r"CONCAT\(\s*'([^']*?):\s*'", v or "", re.I)
    if m and norm(m.group(1)) != norm(tr["class_name"]):
        err(f, line_of("type_name"), f"{tbl}: type_name prefix {m.group(1)!r} should be {tr['class_name']!r}")
    for fname, fld in fields.items():   # a YAML '#' inside a | block is literal SQL text (Spark SQL has no '#' comments)
        _, v = value_of(fld)
        code = re.sub(r"'(?:[^']|'')*'", "''", v or "")
        if "expr" in fld and "#" in code:
            err(f, line_of(fname), f"{tbl}: {fname}: '#' text inside the SQL expression (a YAML comment leaked into a block scalar; use -- or move it)")
        subj, br = case_branches(v) if fname.endswith("_id") else (None, None)
        prefixes, seen = [], {}           # unreachable branches: an earlier pure LIKE 'p%' / = 'v' already matches
        for cond, then in (br or []) if not subj else []:
            for x, val in compared_values(cond):
                hit = next((t for px, pre, t in prefixes if px == x and val.startswith(pre)), None)
                hit = seen.get((x, val), hit)
                if hit is not None and hit != then:
                    err(f, line_of(fname), f"{tbl}: {fname}: WHEN {x} ... {val!r} THEN {then} is unreachable; "
                                           f"an earlier branch already matches {val!r} (THEN {hit}); move it first")
            ors = [strip_parens(p) for p in split_top(cond, OR_RE)]
            if all(len(split_top(p, AND_RE)) == 1 for p in ors):
                for p in ors:
                    ml = re.fullmatch(r"(.+?)\s+LIKE\s+'([^%_']+)%'", p, re.I)
                    if ml and not re.search(r"\bNOT\s*$", ml.group(1), re.I):
                        prefixes.append((ml.group(1).strip(), ml.group(2), then))
                for x, val in compared_values(cond):
                    seen.setdefault((x, val), then)
    kt, vt = value_of(fields.get("type_name", {}))     # type_name is the type_uid caption ('<Class>: Other' for 99)
    ka, va = value_of(fields.get("activity_name", {}))
    ae = enum(tbl, "activity_id")
    if act_lit and kt == "literal" and int(act_lit.group(1)) in ae and vt != f"{tr['class_name']}: {ae[int(act_lit.group(1))]}":
        err(f, line_of("type_name"), f"{tbl}: type_name {vt!r} should be {tr['class_name'] + ': ' + ae[int(act_lit.group(1))]!r} (activity_id {act_lit.group(1)})")
    elif not act_lit and act and vt and not re.search(r"\bactivity_(name|id)\b", vt):
        err(f, line_of("type_name"), f"{tbl}: type_name repeats the activity logic instead of deriving it; it drifts from activity_id. "
                                     f"Use CONCAT('{tr['class_name']}: ', CASE WHEN activity_id = 99 THEN 'Other' ELSE activity_name END)")
    elif vt and "activity_name" in vt and not re.search(r"activity_id\s*(=\s*99|IN\s*\()", vt):
        a_ids, _ = case_map(act or "")
        a_names, a_subj = case_map(va if ka == "expr" else "")
        keyed_a = (a_subj and re.fullmatch(r"(\w+\.)?activity_id", a_subj)) or any(re.match(r"^activity_id\s*=\s*\d+$", c) for c in a_names)
        non_other = [a_names[c] for c, i in a_ids.items() if i == 99 and c in a_names and not keyed_a and a_names[c] != "Other"]
        if ka == "from" or (ka == "expr" and not re.fullmatch(r"\s*'[^']*'\s*", va) and
                            (is_source_value(last_else(va) or "") or not re.search(r"\bCASE\b", va, re.I))) or non_other:
            err(f, line_of("type_name"), f"{tbl}: type_name is built from activity_name, which can carry a non-caption value for 99"
                                         f"{' (' + repr(non_other[0]) + ')' if non_other else ''}; type_name must be the type_uid caption: "
                                         f"CONCAT('{tr['class_name']}: ', CASE WHEN activity_id = 99 THEN 'Other' ELSE activity_name END)")
    for idc, namec in PAIRS:              # a name copied from another field must use the same enum
        k, v = value_of(fields.get(namec, {}))
        if k == "from" and v in NAME_OF and NAME_OF[v] != idc and NAME_OF[v] in tr["enums"] and idc in tr["enums"]:
            a, b = enum(tbl, idc), enum(tbl, NAME_OF[v])
            diff = [i for i in set(a) & set(b) if norm(a[i]) != norm(b[i])]
            if diff:
                err(f, line_of(namec), f"{tbl}: {namec} is copied from {v}, but their enums differ (e.g. {diff[0]}: {a[diff[0]]!r} vs {b[diff[0]]!r})")
        k, v = value_of(fields.get(idc, {}))
        if k == "from" and v == namec:
            err(f, line_of(idc), f"{tbl}: {idc} is copied from {namec} (the name string), not an OCSF id")
        if k == "from" and idc in tr["enums"] and v and v not in fields and not re.fullmatch(r"\w+_id", v):
            warn(f, line_of(idc), f"{tbl}: {idc} is copied from source column {v!r}; values are not constrained to the OCSF enum")
    pairs = list(PAIRS) + [(p, p[:-3]) for p in tr.get("struct_enums", {}) if p in fields]
    for fname, fld in fields.items():   # enum ids set inside named_struct(...) of struct/array fields
        _, v = value_of(fld)
        for key, num in re.findall(r"'(\w+_id)'\s*,\s*(?:CAST\(\s*)?(-?\d+)", v or ""):
            te = senum(tbl, f"{fname}.{key}")
            if te and int(num) not in te:
                err(f, line_of(fname), f"{tbl}: {fname}.{key} {num} is not an OCSF 1.7.0 value")
            elif te:
                mm = re.search(r"'" + re.escape(key[:-3]) + r"'\s*,\s*'([^']*)'", v)
                if mm and int(num) != 99 and mm.group(1) != te[int(num)]:
                    err(f, line_of(fname), f"{tbl}: {fname}.{key} {num} paired with {mm.group(1)!r}; OCSF {num}={te[int(num)]!r}")
    for idc, namec in pairs:
        if idc not in fields or not (idc in tr["enums"] or idc in tr.get("struct_enums", {})):
            continue
        te = enum(tbl, idc) or senum(tbl, idc)
        _, vi = value_of(fields[idc])
        kn, vn = value_of(fields.get(namec, {}))
        ids_cm, _ = case_map(vi)
        names_cm, nsubj = case_map(vn)
        lit = INT_LIT.fullmatch(vi or "")
        for x in ([int(lit.group(1))] if lit else []) + [x for x in ids_cm.values() if isinstance(x, int)]:
            if x not in te:
                err(f, line_of(idc), f"{tbl}: {idc} {x} is not an OCSF 1.7.0 value ({', '.join(f'{a}={b}' for a, b in te.items())})")

        def pair(i, nm, how):
            if i not in te or not isinstance(nm, str):
                return
            if i != 99 and norm(nm) != norm(te[i]):
                err(f, line_of(namec), f"{tbl}: {idc} {i} paired with {namec} {nm!r} ({how}); OCSF {i}={te[i]!r}")
            elif i != 99 and nm != te[i]:   # SQL comparisons are case-sensitive: emit the exact caption
                err(f, line_of(namec), f"{tbl}: {idc} {i} paired with {namec} {nm!r} ({how}); use the exact OCSF caption {te[i]!r}")
            elif i == 99:                    # 99 may carry a source value, but not another id's caption
                other = [k for k, x in te.items() if k != 99 and norm(x) == norm(nm)]
                if other:
                    err(f, line_of(namec), f"{tbl}: {idc} 99 (Other) paired with {namec} {nm!r} ({how}), which is the OCSF caption of {other[0]}")

        if lit and kn == "literal":
            pair(int(lit.group(1)), vn, "literal")
        elif lit and not names_cm and kn == "expr" and re.fullmatch(r"\s*'[^']*'\s*", vn):
            pair(int(lit.group(1)), vn.strip()[1:-1], "literal")
        elif lit and names_cm:              # a constant id with a name CASE: every branch must be that caption
            for c, nm in names_cm.items():
                pair(int(lit.group(1)), nm, f"{idc} is always {lit.group(1)}; branch {c[:40]}")
        keyed = (nsubj and re.fullmatch(r"(\w+\.)?" + idc, nsubj)) or any(re.match(r"^" + idc + r"\s*=\s*\d+$", c) for c in names_cm)
        named_ids = {int(m.group(1)) for c in names_cm if (m := re.search(r"=\s*(\d+)$", c))} if keyed else set()
        if last_else(vi) in ("0", "CAST(0 AS INT)") and kn == "expr" and is_source_value(last_else(vn) or "") and 0 not in named_ids:
            err(f, line_of(idc), f"{tbl}: {idc} falls back to 0 (Unknown) while {namec} falls back to a source value "
                                 f"({last_else(vn)[:40]}); use 99 (Other) for source-specific names, 0 only when nothing is known")
        _subj, br = case_branches(vi)        # a vendor value that is an OCSF caption must map to that caption's id
        caps = {norm(x): k for k, x in te.items()}
        for cond, then in br or []:
            if not re.fullmatch(r"-?\d+", then):
                continue
            vals = [x for x in re.findall(r"'((?:[^']|'')*)'", cond)] if _subj else [x for _, x in compared_values(cond)]
            for x in vals:
                k = caps.get(norm(x))
                if k is not None and norm(x) and k != int(then):
                    err(f, line_of(idc), f"{tbl}: {idc} maps source value {x!r} to {then}, but {x!r} is OCSF {k}={te[k]!r}")
        if keyed:
            named_ids = set()
            for c, nm in names_cm.items():
                mm = re.search(r"=\s*(\d+)$", c)
                if mm:
                    named_ids.add(int(mm.group(1)))
                    pair(int(mm.group(1)), nm, f"CASE on {idc}")
            fallback = ids_cm.get("ELSE") if isinstance(ids_cm.get("ELSE"), int) else None
            if fallback is not None and fallback not in named_ids and isinstance(names_cm.get("ELSE"), str):
                pair(fallback, names_cm["ELSE"], "ELSE branches")
        else:
            for c, i in ids_cm.items():
                if isinstance(i, int) and c in names_cm:
                    pair(i, names_cm[c], f"WHEN {c[:50]}")


def scan_yaml(f):
    try:
        d = yaml.safe_load(f.read_text()) or {}
    except Exception as e:  # noqa: BLE001
        err(f, 0, f"YAML parse error: {e}")
        return
    lines, spans = entry_spans(f)
    seen: dict[str, int] = {}
    for g in d.get("gold") or []:
        if not isinstance(g, dict) or g.get("name") not in TRUTH:
            continue
        nth = seen.get(g["name"], 0)
        seen[g["name"]] = nth + 1
        cand = [(s, e) for name, s, e in spans if name == g["name"]]
        span = cand[nth] if nth < len(cand) else (0, len(lines))
        check_entry(f, g["name"], g, lines, span)


for f in sorted((REPO / "ocsf").rglob("*.yaml")):
    if "extensions" in f.parts:
        continue
    scan_yaml(f)
    lines = f.read_text().splitlines()
    for i, l in enumerate(lines):  # hint comments: "- name: x_id" / "expr: # 1=..., 2=..."
        m = re.match(r"\s*- name:\s*([\w.]+_id)\s*$", l)
        if m and f.stem in TRUTH and (m.group(1) in TRUTH[f.stem]["enums"] or m.group(1) in TRUTH[f.stem].get("struct_enums", {})) \
                and i + 1 < len(lines) and "#" in lines[i + 1]:
            check_pairs(f, i + 2, f.stem, m.group(1), lines[i + 1].split("#", 1)[1], "template hint")
    if f.stem in TRUTH:
        tr = TRUTH[f.stem]
        for i, l in enumerate(lines):
            m = re.match(r"\s*- name:\s*([\w.]+)\s*$", l)
            if not m or i + 1 >= len(lines) or "#" not in lines[i + 1]:
                continue
            col, hint = m.group(1), lines[i + 1].split("#", 1)[1]
            if col in NAME_OF and NAME_OF[col] in tr["enums"]:
                caps = {norm(v) for v in enum(f.stem, NAME_OF[col]).values()}
                for nm in re.findall(r"'([^']+)'", hint):
                    if norm(nm) not in caps:
                        err(f, i + 2, f"template hint for {col}: {nm!r} is not an OCSF {f.stem} {col} caption")
            if col == "type_uid":
                for num, nm in re.findall(r"(\d{3,})=([A-Za-z][\w ]*)", hint):
                    cu, act = divmod(int(num), 100)
                    ae = enum(f.stem, "activity_id")
                    if cu != tr["class_uid"] or act not in ae or norm(ae[act]) != norm(nm):
                        err(f, i + 2, f"template hint type_uid {num}={nm!r}; OCSF {tr['class_uid'] * 100 + act}={ae.get(act, '(no such activity)')!r}")
            if col == "type_name":
                for nm in re.findall(r"'[^':]+:\s*([^']+)'", hint):
                    for part in nm.split("/"):
                        if part.strip() not in ("...", "") and norm(part) not in {norm(v) for v in enum(f.stem, "activity_id").values()}:
                            err(f, i + 2, f"template hint type_name activity {part.strip()!r} is not an OCSF {f.stem} activity")
for f in sorted((REPO / "pipelines").rglob("*.yaml")):
    if "templates" not in f.parts:
        scan_yaml(f)

# ── 6. skill references ───────────────────────────────────────────────────────────────────────────
CLASS_UNIQUE_TOP = {}   # top-level *_id enums that are the same in every class that has them (e.g. logon_type_id)
for t in TRUTH.values():
    for a, v in list(t["enums"].items()):
        CLASS_UNIQUE_TOP.setdefault(a, set()).add(json.dumps(v["values"], sort_keys=True))
CLASS_UNIQUE_TOP = {a: {int(k): x for k, x in json.loads(next(iter(v))).items()} for a, v in CLASS_UNIQUE_TOP.items() if len(v) == 1}
for f in sorted((REPO / ".agents/skills/sailfish").rglob("*.md")):
    lines = f.read_text().splitlines()
    cur = None
    for i, l in enumerate(lines, 1):
        m = re.match(r"\|\s*`(\w+)`\s*\|\s*(\d+)\s*\|\s*(\d+)\s*\|\s*([^|]+?)\s*\|", l)
        if m and m.group(1) in TRUTH:
            tr = TRUTH[m.group(1)]
            if (int(m.group(2)), int(m.group(3))) != (tr["class_uid"], tr["category_uid"]) or norm(m.group(4)) != norm(tr["category_name"]):
                err(f, i, f"catalog row {m.group(1)}: {m.group(2)}/{m.group(3)}/{m.group(4)!r}; OCSF {tr['class_uid']}/{tr['category_uid']}/{tr['category_name']!r}")
        mh = re.match(r"#+\s+(\w+)\s+\(class_uid:?\s*(\d+)\)", l)
        if mh and mh.group(1) in TRUTH:
            cur = mh.group(1)
            if int(mh.group(2)) != TRUTH[cur]["class_uid"]:
                err(f, i, f"heading {cur} class_uid {mh.group(2)}; OCSF {TRUTH[cur]['class_uid']}")
        elif re.match(r"#{1,3} ", l):
            cur = None
        mr = re.match(r"\|\s*`([\w.]+_id)`\s*\|\s*\w+\s*\|(.*)\|", l)
        if mr and re.search(r"\d+=\w", mr.group(2)):
            attr = mr.group(1)
            if "." in attr:
                te = senum(cur, attr) if cur else None
                te = te or any_senum(attr)
                if te:
                    check_pairs(f, i, cur or "?", attr, mr.group(2), "field row", tr=te)
            elif attr in SHARED:
                check_pairs(f, i, ANY_EVENT, attr, mr.group(2), "field row")
            elif cur and attr in TRUTH[cur]["enums"]:
                check_pairs(f, i, cur, attr, mr.group(2), "field row")
        mn = re.match(r"\|\s*`([\w.]+)`\s*\|\s*STRING\s*\|(.*)\|", l)   # name-column rows: `X` values are captions
        if mn and mn.group(1).split(".")[-1] in NAME_OF and not (mn.group(1).split(".")[-1] in ("activity", "activity_name") and not cur):
            leaf = mn.group(1).split(".")[-1]
            idp = mn.group(1)[: -len(leaf)] + NAME_OF[leaf]
            te = (enum(cur, idp) or senum(cur, idp)) if cur else None
            te = te or (any_senum(idp) if "." in idp else None) or (enum(ANY_EVENT, idp) if idp in SHARED else None) \
                or (CLASS_UNIQUE_TOP.get(idp) if not cur else None)
            for x in re.findall(r"`([^`]+)`", mn.group(2)):
                x = x.strip("'\"")
                if te and "_id" not in x and x not in te.values():
                    near = [c for c in te.values() if norm(c) == norm(x)]
                    err(f, i, f"field row {mn.group(1)}: {x!r} is not an OCSF caption of {idp}"
                              + (f"; write {near[0]!r}" if near else f" ({', '.join(te.values())})"))
        mb = re.match(r"\*\*([a-z_ /]+?)\*\*:\s*$", l)
        if mb and i < len(lines):
            for tbl in (x.strip() for x in mb.group(1).split("/")):
                if tbl in TRUTH:
                    check_pairs(f, i + 1, tbl, "activity_id", lines[i], "activity_id by class")
                    listed = {int(a) for a, _ in PAIR_RE.findall(lines[i])}
                    for k in sorted(set(enum(tbl, "activity_id")) - listed - {0}):
                        err(f, i + 1, f"activity_id by class: {tbl} is missing {k}={enum(tbl, 'activity_id')[k]}")
        for path, rest in re.findall(r"`((?:\w+\.)+\w+_id)`([^`|]*)", l):   # inline: `x.y_id` (INT, 20=HASSH)
            te = any_senum(path)
            if te and re.search(r"\d+\s*=\s*[A-Za-z]", rest):
                check_pairs(f, i, "?", path, rest, "inline struct enum", tr=te)
    for i, l in enumerate(lines):
        mh = re.match(r"#+\s+.*?\b((?:\w+\.)*\w+_id)\b", l)
        if not mh or not re.match(r"#+\s+(?:[\w.]+ / )?`?" + re.escape(mh.group(1)), l):
            continue                       # only headings that start with the attribute (or "name / attr")
        attr, mt = mh.group(1), re.search(r"\((\w+) table\)", l)
        te = (enum(mt.group(1), attr) or senum(mt.group(1), attr)) if mt and mt.group(1) in TRUTH else None
        te = te or (enum(ANY_EVENT, attr) if attr in SHARED or attr == "status_id" else None) \
            or (CLASS_UNIQUE_TOP.get(attr) if attr != "activity_id" else None) or any_senum(attr) \
            or (any_senum("user." + attr) if f.name == "ocsf-iam-common-structs.md" else None)
        rows = md_rows(lines, i)
        if te and rows:
            compare_table(f, i, rows, te, f"{attr} table", complete=False)

CLASS_UNIQUE = CLASS_UNIQUE_TOP
UID_TO_TBL = {v["class_uid"]: k for k, v in TRUTH.items()}
NAME_TO_TBL = {norm(v["class_name"]): k for k, v in TRUTH.items()}
for f in sorted(list((REPO / ".agents/skills/sailfish").rglob("*.md")) + list((REPO / "docs").rglob("*.md"))):
    text = f.read_text()
    for blk in re.finditer(r"```[a-z]*\n(.*?)```", text, re.S):
        code, base = blk.group(1), text[:blk.start()].count("\n") + 2
        m = re.search(r"CAST\(\s*(\d{4})\s*\*\s*100\s*\+\s*activity_id", code) or re.search(r"class_uid\s*\n?\s*expr:\s*CAST\((\d+) AS INT\)", code)
        mt = re.search(r"'([A-Z][\w ]+?):\s*'", code)
        tbl = UID_TO_TBL.get(int(m.group(1))) if m else (NAME_TO_TBL.get(norm(mt.group(1))) if mt else None)
        decl = {}   # a gold field can only reference fields declared above it (one selectExpr, lateral aliases)
        for dm in re.finditer(r"^\s*- name:\s*(activity_id|activity_name|type_uid|type_name)\b[^\n]*\n([^\n]*)", code, re.M):
            decl.setdefault(dm.group(1), (code[:dm.start()].count("\n"), dm.group(2)))
        for user, dep in (("type_uid", "activity_id"), ("type_name", "activity_name"), ("type_name", "activity_id")):
            if user in decl and dep in decl and decl[user][0] < decl[dep][0] and re.search(r"\b" + dep + r"\b", decl[user][1]):
                err(f, base + decl[user][0], f"code example: {user} uses {dep}, which is declared below it; a gold field can only "
                                             f"reference fields declared above it")
        for fm in re.finditer(r"- name:\s*(\w+)_id\s*\n\s*from:\s*(\w+)\s*$", code, re.M):
            if fm.group(2) == fm.group(1):
                err(f, base + code[:fm.start()].count("\n"), f"code example: {fm.group(1)}_id is copied from {fm.group(2)} (the name string), not an OCSF id")
        for hm in re.finditer(r"- name:\s*((?:\w+\.)*\w+_id)\s*\n\s*(?:expr|literal|from):[^\n#]*#([^\n]*)", code):
            attr, hint = hm.group(1), hm.group(2)
            te = (enum(tbl, attr) if tbl and attr in TRUTH[tbl]["enums"] else None) or \
                 (CLASS_UNIQUE.get(attr) if attr != "activity_id" else None) or (any_senum(attr) if "." in attr else None)
            if te:
                check_pairs(f, base + code[:hm.start()].count("\n") + 1, tbl or "?", attr, hint, "code example hint", tr=te)
        for cm in re.finditer(r"CASE\s+(?:\w+\.)?(\w+_id)\s+((?:WHEN\s+\d+\s+THEN\s+'[^']*'\s*)+)", code):
            attr, body = cm.group(1), cm.group(2)
            te = enum(tbl, attr) if tbl and attr in TRUTH[tbl]["enums"] else CLASS_UNIQUE.get(attr) or any_senum(attr)
            for num, nm in re.findall(r"WHEN\s+(\d+)\s+THEN\s+'([^']*)'", body):
                if te and (int(num) not in te or (int(num) != 99 and norm(nm) != norm(te[int(num)]))):
                    err(f, base + code[:cm.start()].count("\n"), f"code example: {attr} {num}={nm!r}; OCSF {te.get(int(num), '(not defined)')!r}")
        for wm in re.finditer(r"WHEN\s+(?:\w+\.)?(\w+_id)\s*=\s*(\d+)\s+THEN\s+'([^']*)'", code):
            attr, num, nm = wm.group(1), int(wm.group(2)), wm.group(3)
            te = enum(tbl, attr) if tbl and attr in TRUTH[tbl]["enums"] else (CLASS_UNIQUE.get(attr) if attr != "activity_id" else None)
            if te and (num not in te or (num != 99 and norm(nm) != norm(te[num]))):
                err(f, base + code[:wm.start()].count("\n"), f"code example ({tbl or 'shared'}): {attr} {num}={nm!r}; OCSF {te.get(num, '(not defined)')!r}")

# ── 7. SQL queries and dashboards ──────────────────────────────────────────────────────────────────
TBL_RE = "|".join(sorted(TRUTH, key=len, reverse=True))


def sql_chunks():
    for p in sorted((REPO / "notebooks/sql_queries").glob("*.sql")):
        txt, pos = p.read_text(), 0
        for c in txt.split("-- COMMAND ----------"):
            yield p, txt[:pos].count("\n") + 1, c
            pos += len(c) + len("-- COMMAND ----------")
    for p in sorted((REPO / "notebooks/sql_dashboards").glob("*.json")):
        for ds in json.loads(p.read_text()).get("datasets", []):
            yield p, 0, "".join(ds.get("queryLines") or [])


for p, base, c in sql_chunks():
    for m in re.finditer(r"([\w.]*\w+_id)\s*(=|IN)\s*\(?([\d,\s]+)\)?[^\n]*", c):
        col = m.group(1).split(".", 1)[1] if re.match(r"^[a-z]\.", m.group(1)) else m.group(1)  # drop a table alias
        froms = re.findall(r"\b(?:FROM|JOIN)\s+(?:[`\w.]*\.)?(" + TBL_RE + r")\b", c[:m.start()]) or \
            re.findall(r"\b(?:FROM|JOIN)\s+(?:[`\w.]*\.)?(" + TBL_RE + r")\b", c)
        if not froms or not (col in TRUTH[froms[-1]]["enums"] or col in TRUTH[froms[-1]].get("struct_enums", {})):
            continue
        tbl, te = froms[-1], (enum(froms[-1], col) or senum(froms[-1], col))
        ln = base + c[:m.start()].count("\n")
        nums = [int(x) for x in re.findall(r"\d+", m.group(3))]
        for x in nums:
            if x not in te:
                err(p, ln, f"{tbl}: {col} {x} is not an OCSF 1.7.0 value")
        cm = re.search(r"--\s*(.*)$", m.group(0))
        if cm and all(x in te for x in nums):
            labels = [x.strip() for x in re.split(r"\s+or\s+|,", re.split(r"[—(]", cm.group(1))[0]) if x.strip()]
            if len(labels) == len(nums):
                for x, label in zip(nums, labels):
                    if norm(te[x]) not in norm(label):
                        err(p, ln, f"{tbl}: {col} {x} commented {label!r}; OCSF {x}={te[x]!r}")
    for m in re.finditer(r"\b(?:\w+\.)?(\w+_id)\s*(>=|<=|>|<)\s*(\d+)", c):
        froms = re.findall(r"\b(?:FROM|JOIN)\s+(?:[`\w.]*\.)?(" + TBL_RE + r")\b", c)
        tbl = froms[-1] if froms else None
        if tbl and m.group(1) in TRUTH[tbl]["enums"] and 99 in enum(tbl, m.group(1)):
            err(p, base + c[:m.start()].count("\n"), f"{tbl}: range predicate '{m.group(0)}' also matches 99 (Other); list the ids instead")
    for m in re.finditer(r"\b(?:\w+\.)?(status_id)\s*(?:!=|<>)\s*1\b", c):
        err(p, base + c[:m.start()].count("\n"), f"'{m.group(0)}' counts Unknown (0) and Other (99) as failures; OCSF failure is status_id = 2")
    for m in re.finditer(r"\b(?:\w+\.)?(status|disposition|action|severity|activity_name|risk_level|confidence|impact)\s*=\s*'([^']+)'", c):
        froms = re.findall(r"\b(?:FROM|JOIN)\s+(?:[`\w.]*\.)?(" + TBL_RE + r")\b", c)
        tbl = froms[-1] if froms else None
        if tbl and NAME_OF.get(m.group(1)) in TRUTH[tbl]["enums"]:
            caps = enum(tbl, NAME_OF[m.group(1)]).values()
            if m.group(2) not in caps and norm(m.group(2)) in {norm(x) for x in caps}:
                err(p, base + c[:m.start()].count("\n"), f"{tbl}: '{m.group(0)}' is case-sensitive; the OCSF caption is {[x for x in caps if norm(x) == norm(m.group(2))][0]!r}")
    # CASE WHEN activity_id = N THEN ... AS <alias>: the alias must not name a different activity
    for m in re.finditer(r"WHEN\s+activity_id\s*=\s*(\d+)\s+THEN.{0,80}?\s+as\s+`?(\w+)`?", c, re.I):
        froms = re.findall(r"\b(?:FROM|JOIN)\s+(?:[`\w.]*\.)?(" + TBL_RE + r")\b", c)
        if not froms:
            continue
        te = enum(froms[-1], "activity_id")
        n, alias = int(m.group(1)), m.group(2).lower()
        named = [v for k, v in te.items() if k not in (0, 99) and norm(v) and re.search(r"(^|_)" + re.escape(v.lower().replace(" ", "_")) + r"($|_|s_|s$)", alias)]
        if n in te and named and all(norm(v) != norm(te[n]) for v in named):
            err(p, base + c[:m.start()].count("\n"), f"{froms[-1]}: alias {alias!r} counts activity_id {n} ({te[n]!r}), but names {named[0]!r}")
    for i, l in enumerate(c.splitlines()):
        if "MAGIC" not in l:
            continue
        for col in re.findall(r"`(\w+_id)`", l):
            seg = l.split(col, 1)[1]
            mt = re.match(r"`?\s*(?:—|-)+\s*(\w+):", seg) or re.match(r"`?\s+for\s+(\w+):", seg)
            if mt and mt.group(1) in TRUTH:
                check_pairs(p, base + i, mt.group(1), col, seg, "legend")
            elif col in SHARED:
                check_pairs(p, base + i, ANY_EVENT, col, seg, "legend")
            elif col in CLASS_UNIQUE:   # e.g. logon_type_id: one enum wherever it appears
                check_pairs(p, base + i, "any class", col, seg, "legend", tr=CLASS_UNIQUE[col])

# ── 8. preset build (engine field generation; no Spark session needed) ─────────────────────────────
try:
    sys.path.insert(0, str(REPO / "src"))
    import dsl  # noqa: E402
    for f in sorted((REPO / "pipelines").rglob("*.yaml")):
        if "templates" in f.parts:
            continue
        d = yaml.safe_load(f.read_text()) or {}
        for layer, entries in (("gold", d.get("gold") or []), ("silver", (d.get("silver") or {}).get("transform") or [])):
            for g in entries:
                try:
                    dsl.generate_field_exprs(g.get("fields") or [])
                except Exception as e:  # noqa: BLE001
                    err(f, 0, f"{layer} '{g.get('name')}': field generation fails: {e}")
except ImportError as e:
    warn(REPO / "src/dsl.py", 0, f"preset build check skipped (pyspark not importable): {e}")

# ── report ─────────────────────────────────────────────────────────────────────────────────────────
problems.sort()
for sev, f, ln, msg in problems:
    print(f"{sev:5s} {f}:{ln}: {msg}")
n_err = sum(1 for p in problems if p[0] == "ERROR")
print(f"\n{n_err} error(s), {len(problems) - n_err} warning(s) — {len(TRUTH)} tables checked against OCSF 1.7.0")
sys.exit(1 if n_err else 0)
