#!/usr/bin/env python3
"""
Build docs/ocsf_ddl_fields/ocsf-1.7.0-enums.json from the official OCSF v1.7.0 schema files.

For each of the gold tables in notebooks/ddl/create_ocsf_tables.py this records the OCSF class
identity (class_uid, class_name, category_uid, category_name) and every enum the table's DDL
exposes (activity_id, status_id, action_id, disposition_id, severity_id and the class-specific
*_id columns), resolved the way OCSF resolves them: the class (and its parents) first, then the
profiles the repo applies to every table (security_control, host, cloud), then the dictionary.

vault/check_ocsf_enums.py validates the repo against this file. Rebuild it only when moving to a
new OCSF version (change OCSF_VERSION), then run the checker and fix what it reports.

Usage (needs network access to raw.githubusercontent.com):
    python3 vault/build_ocsf_enums.py
"""
from __future__ import annotations
import json
import re
import sys
import tempfile
import pathlib
import urllib.request

OCSF_VERSION = "1.7.0"
BASE = f"https://raw.githubusercontent.com/ocsf/ocsf-schema/v{OCSF_VERSION}"
REPO = pathlib.Path(__file__).resolve().parents[1]
OUT = REPO / "docs" / "ocsf_ddl_fields" / f"ocsf-{OCSF_VERSION}-enums.json"
sys.path.insert(0, str(REPO / "vault"))
import schema_lib  # noqa: E402

# repo table -> OCSF schema file (events/<category>/<class>.json)
CLASS_FILES = {
    "file_activity": "system/file_activity", "kernel_extension_activity": "system/kernel_extension_activity",
    "process_activity": "system/process_activity", "scheduled_job_activity": "system/scheduled_job_activity",
    "script_activity": "system/script_activity",
    "vulnerability_finding": "findings/vulnerability_finding", "data_security_finding": "findings/data_security_finding",
    "detection_finding": "findings/detection_finding", "incident_finding": "findings/incident_finding",
    "account_change": "iam/account_change", "authentication": "iam/authentication",
    "authorize_session": "iam/authorize_session", "entity_management": "iam/entity_management",
    "user_access": "iam/user_access", "group_management": "iam/group_management",
    "network_activity": "network/network_activity", "http_activity": "network/http_activity",
    "dns_activity": "network/dns_activity", "dhcp_activity": "network/dhcp_activity",
    "ssh_activity": "network/ssh_activity", "ftp_activity": "network/ftp_activity",
    "email_activity": "network/email_activity",
    "api_activity": "application/api_activity", "datastore_activity": "application/datastore_activity",
    "file_hosting_activity": "application/file_hosting",
    "base_event": "base_event",
}
PARENT_FILES = ["events/system/system", "events/findings/finding", "events/iam/iam", "events/network/network",
                "events/application/application"]
OTHER_FILES = ["dictionary", "categories", "profiles/security_control", "profiles/host", "profiles/cloud"]
ENUM_ATTRS = ["activity_id", "action_id", "disposition_id", "status_id", "severity_id", "auth_protocol_id",
              "auth_type_id", "logon_type_id", "rcode_id", "direction_id", "confidence_id", "impact_id",
              "risk_level_id", "priority_id", "verdict_id", "type_id", "injection_type_id"]


def fetch(rel: str, into: pathlib.Path, optional: bool = False) -> dict:
    dest = into / (rel.replace("/", "_") + ".json")
    try:
        with urllib.request.urlopen(f"{BASE}/{rel}.json", timeout=30) as r:
            dest.write_bytes(r.read())
    except Exception:  # noqa: BLE001
        if optional:
            return {}
        raise
    return json.loads(dest.read_text())


def ddl_paths(type_str: str, prefix: str = "") -> list[str]:
    """Dot paths inside a DDL type (STRUCT fields; ARRAY elements are transparent)."""
    t = type_str.strip()
    m = re.match(r"^ARRAY\s*<(.*)>$", t, re.I | re.S)
    if m:
        return ddl_paths(m.group(1), prefix)
    m = re.match(r"^STRUCT\s*<(.*)>$", t, re.I | re.S)
    if not m:
        return []
    out, depth, cur = [], 0, ""
    for ch in m.group(1) + ",":
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1
        if ch == "," and depth == 0:
            name, _, sub = cur.strip().partition(":")
            path = f"{prefix}{name.strip()}"
            out.append(path)
            out += ddl_paths(sub, path + ".")
            cur = ""
        else:
            cur += ch
    return out


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        tmpd = pathlib.Path(tmp)
        files = {rel: fetch(rel, tmpd) for rel in OTHER_FILES}
        events = {}
        for rel in [f"events/{p}" for p in CLASS_FILES.values()] + PARENT_FILES:
            d = fetch(rel, tmpd)
            if d["name"] not in events or "uid" in d:
                events[d["name"]] = d
    dictionary = files["dictionary"]["attributes"]
    categories = files["categories"]["attributes"]
    profiles = {p: files[f"profiles/{p}"].get("attributes") or {} for p in ("security_control", "host", "cloud")}

    def chain(name):
        out = []
        while name in events and name not in [c["name"] for c in out]:
            out.append(events[name])
            name = events[name].get("extends")
        return out

    def resolve(cls, attr):
        for c in chain(cls):
            a = (c.get("attributes") or {}).get(attr)
            if isinstance(a, dict) and a.get("enum"):
                return a["enum"], f"class:{c['name']}"
        for pname, attrs in profiles.items():
            a = attrs.get(attr)
            if isinstance(a, dict) and a.get("enum"):
                return a["enum"], f"profile:{pname}"
        a = dictionary.get(attr)
        if isinstance(a, dict) and a.get("enum"):
            return a["enum"], "dictionary"
        return None, None

    objects: dict[str, dict] = {}

    def obj(name):
        if name not in objects:
            with tempfile.TemporaryDirectory() as t2:
                objects[name] = fetch(f"objects/{name}", pathlib.Path(t2), optional=True)
        return objects[name]

    def obj_chain(name):
        out, seen = [], set()
        while name and name not in seen and obj(name):
            seen.add(name)
            out.append(obj(name))
            name = obj(name).get("extends")
        return out

    def attr_type(attr, owner_attrs):
        a = owner_attrs.get(attr) if isinstance(owner_attrs.get(attr), dict) else {}
        return a.get("object_type") or a.get("type") or (dictionary.get(attr) or {}).get("type")

    def path_enum(cls, path):
        segs = path.split(".")
        owner = {}
        for c in chain(cls):
            owner = {**(c.get("attributes") or {}), **owner}
        for p in profiles.values():
            owner = {**p, **owner}
        for seg in segs[:-1]:
            t = attr_type(seg, owner)
            if not t or t.endswith("_t") or t in ("string", "integer", "long", "boolean", "json", "float"):
                return None, None
            merged = {}
            for o in reversed(obj_chain(t)):  # parent first; a child refines fields, keeps a parent's enum
                for k, v in (o.get("attributes") or {}).items():
                    merged[k] = {**merged.get(k, {}), **v} if isinstance(v, dict) else v
            if not merged:
                return None, None
            owner = merged
            src = f"object:{t}"
        leaf = segs[-1]
        a = owner.get(leaf)
        if isinstance(a, dict) and a.get("enum"):
            return a["enum"], src
        a = dictionary.get(leaf)
        if isinstance(a, dict) and a.get("enum"):
            return a["enum"], "dictionary"
        return None, None

    truth = {}
    for t in schema_lib.parse_ddl():
        tbl = t["table"]
        cls = CLASS_FILES[tbl].split("/")[-1]
        c = events[cls]
        cat = next((x.get("category") for x in chain(cls) if x.get("category")), None)
        cat_uid, cat_name = (categories[cat]["uid"], categories[cat]["caption"]) if cat in categories else (0, "Uncategorized")
        cols = {re.match(r"(\w+)", x).group(1) for x in schema_lib.split_columns(t["body"])}
        enums = {}
        for attr in ENUM_ATTRS:
            if attr not in cols:
                continue
            e, src = resolve(cls, attr)
            if e:
                vals = {int(i): v.get("caption") for i, v in e.items()}
                vals.setdefault(0, "Unknown")
                vals.setdefault(99, "Other")
                enums[attr] = {"source": src, "values": {str(k): vals[k] for k in sorted(vals)}}
        paths = {}
        for col in schema_lib.split_columns(t["body"]):
            mcol = re.match(r"(\w+)\s+(.*?)(?:\s+COMMENT\s+'.*)?$", col, re.S)
            for pth in ddl_paths(mcol.group(2), mcol.group(1) + "."):
                if not pth.split(".")[-1].endswith("_id"):
                    continue
                e, src = path_enum(cls, pth)
                if e:
                    vals = {int(i): v.get("caption") for i, v in e.items()}
                    vals.setdefault(0, "Unknown")
                    vals.setdefault(99, "Other")
                    paths[pth] = {"source": src, "values": {str(k): vals[k] for k in sorted(vals)}}
        truth[tbl] = {"ocsf_class": cls, "class_uid": 0 if cls == "base_event" else cat_uid * 1000 + c["uid"],
                      "class_name": c.get("caption"), "category_uid": cat_uid, "category_name": cat_name,
                      "enums": enums, "struct_enums": paths}
    OUT.write_text(json.dumps({"ocsf_version": OCSF_VERSION, "source": BASE, "tables": truth}, indent=1, sort_keys=True) + "\n")
    print(f"wrote {OUT.relative_to(REPO)} ({len(truth)} tables, OCSF {OCSF_VERSION})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
