#!/usr/bin/env python3
"""
Reverse-direction DDL validator: checks that every field mapped in a preset's
gold tables actually exists as a column or nested struct path in the OCSF DDL.

The existing check_template_fields.py checks DDL → template (every DDL column
has a template entry). This script checks the opposite: preset → DDL (every
field the preset writes exists in the target table).

Usage:
    python3 vault/check_preset_fields.py pipelines/starters/gcp@data_access.yaml
    python3 vault/check_preset_fields.py          # checks every preset (starters + examples)
"""

import re
import sys
import yaml
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

BASE_DIR = Path(__file__).parent.parent
DDL_FILE = BASE_DIR / 'notebooks' / 'ddl' / 'create_ocsf_tables.py'

# Fields that are framework-generated and not in the per-table DDL
ALWAYS_VALID = {'dsl_id', 'flow_name'}


# ---------------------------------------------------------------------------
# DDL parsing
# ---------------------------------------------------------------------------

def _strip_comment(s: str) -> str:
    idx = s.upper().find(' COMMENT ')
    return s[:idx].strip() if idx >= 0 else s


def _split_top_level(text: str) -> List[str]:
    """Split text by commas that are not inside angle brackets or single-quoted COMMENT strings."""
    depth, current, items, inq = 0, '', [], False
    for ch in text:
        if ch == "'":
            inq = not inq
            current += ch
        elif inq:
            current += ch
        elif ch == '<':
            depth += 1
            current += ch
        elif ch == '>':
            depth -= 1
            current += ch
        elif ch == ',' and depth == 0:
            items.append(current)
            current = ''
        else:
            current += ch
    if current.strip():
        items.append(current)
    return items


def _struct_inner(type_str: str) -> Optional[str]:
    """Return the content inside STRUCT<...>, or None if not a STRUCT."""
    s = type_str.strip()
    if not re.match(r'^STRUCT\s*<', s, re.IGNORECASE):
        return None
    depth = 0
    for i, ch in enumerate(s):
        if ch == '<':
            depth += 1
        elif ch == '>':
            depth -= 1
            if depth == 0:
                start = s.index('<') + 1
                return s[start:i]
    return None


def _parse_fields(text: str, prefix: str = '', top_level: bool = True) -> Set[str]:
    """
    Recursively extract all valid dot-path field names from a column list.
    Top-level items use 'name TYPE' syntax; nested STRUCT items use 'name: TYPE'.
    """
    fields: Set[str] = set()
    for item in _split_top_level(text):
        item = item.strip()
        if not item:
            continue
        if top_level:
            item = _strip_comment(item)

        # field_name TYPE  or  field_name: TYPE
        m = re.match(r'^([a-zA-Z_][a-zA-Z0-9_]*)\s*:?\s*(\S.*)$', item, re.DOTALL)
        if not m:
            continue

        name, type_str = m.group(1), m.group(2).strip()
        path = f'{prefix}.{name}' if prefix else name
        fields.add(path)

        inner = _struct_inner(type_str)
        if inner:
            fields.update(_parse_fields(inner, path, top_level=False))

    return fields


def get_ddl_fields(table_name: str) -> Optional[Set[str]]:
    """Return all valid dot-path field names for an OCSF table from the DDL."""
    content = DDL_FILE.read_text()
    for pattern in (
        rf'\.`?{re.escape(table_name)}`?\s*\((.*?)\)\s*USING',
        rf'`{re.escape(table_name)}`\s*\((.*?)\)\s*USING',
    ):
        m = re.search(pattern, content, re.DOTALL)
        if m:
            return _parse_fields(m.group(1), top_level=True)
    return None


# ---------------------------------------------------------------------------
# Preset parsing
# ---------------------------------------------------------------------------

def get_preset_gold_tables(preset_path: Path) -> List[Tuple[str, str, List[str]]]:
    """
    Return [(display_key, ocsf_class_name, [field_dot_paths])] for every gold
    table entry in the preset. display_key uses flow_name when present so that
    two network_activity entries are distinguishable.
    """
    data = yaml.safe_load(preset_path.read_text())
    gold = data.get('gold', [])
    if not isinstance(gold, list):
        return []

    results = []
    for entry in gold:
        ocsf_class = entry.get('name', '')
        if not ocsf_class:
            continue
        display = entry.get('flow_name') or ocsf_class
        fields = [
            f['name']
            for f in entry.get('fields', [])
            if isinstance(f, dict) and f.get('name')
        ]
        results.append((display, ocsf_class, fields))
    return results


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def check_preset(preset_path: Path) -> Dict[str, List[str]]:
    """
    Returns {display_key: [invalid_field_paths]} for every gold table in the
    preset that maps a field not found in its DDL.
    """
    issues: Dict[str, List[str]] = {}
    seen_classes: Dict[str, Optional[Set[str]]] = {}

    for display, ocsf_class, preset_fields in get_preset_gold_tables(preset_path):
        if ocsf_class not in seen_classes:
            seen_classes[ocsf_class] = get_ddl_fields(ocsf_class)

        ddl_fields = seen_classes[ocsf_class]
        if ddl_fields is None:
            print(f'  ⚠️  No DDL found for OCSF class: {ocsf_class}')
            continue

        bad = []
        for fpath in preset_fields:
            base = fpath.split('.')[0]
            if base in ALWAYS_VALID:
                continue
            # Full dot-path must be in DDL (or for top-level fields, base alone)
            if fpath not in ddl_fields and ('.' in fpath or base not in ddl_fields):
                bad.append(fpath)

        if bad:
            issues[display] = bad

    return issues


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> int:
    if len(sys.argv) > 1:
        preset_files = [Path(a) if Path(a).is_absolute() else BASE_DIR / a for a in sys.argv[1:]]
    else:
        # Every preset: starters (*@*.yaml) and examples/customers (preset.yaml); templates excluded.
        preset_files = sorted(
            p for p in (BASE_DIR / 'pipelines').rglob('*.yaml')
            if 'templates' not in p.parts and (p.name == 'preset.yaml' or p.parent.name == 'starters')
        )

    total_bad = 0
    presets_with_issues = 0

    for preset_path in preset_files:
        if not preset_path.exists():
            print(f'❌ Not found: {preset_path}')
            presets_with_issues += 1
            total_bad += 1
            continue

        print(f"\n{'='*60}")
        print(f'Preset: {preset_path.name}')
        print(f"{'='*60}")

        issues = check_preset(preset_path)

        if not issues:
            print('✅ All gold fields exist in DDL')
        else:
            presets_with_issues += 1
            for display_key, bad_fields in sorted(issues.items()):
                print(f'\n  ❌ {display_key}:')
                for f in sorted(bad_fields):
                    print(f'    - {f}')
                total_bad += len(bad_fields)

    print(f"\n{'='*60}")
    print('SUMMARY')
    print(f"{'='*60}")
    print(f'Presets checked:      {len(preset_files)}')
    print(f'Presets with issues:  {presets_with_issues}')
    print(f'Total invalid fields: {total_bad}')

    return 1 if total_bad > 0 else 0


if __name__ == '__main__':
    sys.exit(main())
