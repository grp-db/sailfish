# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Sailfish — Quarantine views (schema guardrails alert)
# MAGIC
# MAGIC Every preset with a **record contract** routes the bronze rows that fail it to a `<name>_quarantine`
# MAGIC table (see `docs/sailfish_features/schema-guardrails.md`). This notebook finds those tables and
# MAGIC (re)creates the views the guardrails SQL alert reads:
# MAGIC
# MAGIC | View | What it shows |
# MAGIC |---|---|
# MAGIC | `guardrails_quarantine_recent` | every quarantined row of the last `lookback_hours`, across all quarantine tables, with its source file, content kind and a payload sample |
# MAGIC | `guardrails_alert_quarantine` | **one row**: `findings` (quarantined rows; the alert fires when `> 0`) and `detail` (one line per table / feed / content kind, largest first) |
# MAGIC | `guardrails_contract_coverage` | every `*_silver` table, and whether a matching `*_quarantine` table exists next to it |
# MAGIC
# MAGIC It reads only `system.information_schema` and creates views: **no data is scanned here and nothing
# MAGIC runs per table**. The alert's query reads the quarantine tables when it evaluates, and they are
# MAGIC normally empty. Rerun it (the bundle's job does, hourly) to pick up new quarantine tables.
# MAGIC
# MAGIC Deploy with `bundles/guardrails/`. Guide: `docs/sailfish_features/schema-guardrails.md#alerting-on-quarantine`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widget reference
# MAGIC
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `catalogs` | _(empty)_ | Comma-separated catalogs to scan. Blank = every catalog the run identity can see. |
# MAGIC | `ops_schema` | `sailfish.ops` | `catalog.schema` for the views (created if missing). |
# MAGIC | `quarantine_table_regex` | `_quarantine$` | Name pattern that marks a quarantine table. |
# MAGIC | `silver_table_regex` | `_silver$` | Name pattern that marks a silver table (coverage view only). |
# MAGIC | `exclude_table_regex` | _(empty)_ | Skip matching `catalog.schema.table` names (e.g. sandboxes). |
# MAGIC | `lookback_hours` | `24` | Window the views look back over. The alert stays triggered while any quarantined row is this recent. |
# MAGIC | `min_tables` | `1` | Fail when fewer quarantine tables are found. `information_schema` lists only what the run identity can access, so a missing grant or a misspelled catalog would otherwise watch nothing while reporting no findings. `0` allows none. |

# COMMAND ----------

import re

dbutils.widgets.text("catalogs", "", "Catalogs (blank = all visible)")
dbutils.widgets.text("ops_schema", "sailfish.ops", "Ops schema (catalog.schema)")
dbutils.widgets.text("quarantine_table_regex", r"_quarantine$", "Quarantine table regex")
dbutils.widgets.text("silver_table_regex", r"_silver$", "Silver table regex")
dbutils.widgets.text("exclude_table_regex", "", "Exclude table regex")
dbutils.widgets.text("lookback_hours", "24", "Lookback (hours)")
dbutils.widgets.text("min_tables", "1", "Min quarantine tables")

CATALOGS = [c.strip().lower() for c in dbutils.widgets.get("catalogs").split(",") if c.strip()]
OPS = dbutils.widgets.get("ops_schema").strip() or "sailfish.ops"
QUARANTINE_RE = re.compile(dbutils.widgets.get("quarantine_table_regex").strip() or r"_quarantine$", re.I)
SILVER_RE = re.compile(dbutils.widgets.get("silver_table_regex").strip() or r"_silver$", re.I)
_excl = dbutils.widgets.get("exclude_table_regex").strip()
EXCLUDE_RE = re.compile(_excl, re.I) if _excl else None
LOOKBACK_HOURS = int(dbutils.widgets.get("lookback_hours").strip() or 24)
MIN_TABLES = int(dbutils.widgets.get("min_tables").strip() or 1)

if OPS.count(".") != 1:
    raise ValueError(f"ops_schema must be catalog.schema, got {OPS!r}")
OPS_CATALOG, OPS_SCHEMA = OPS.split(".")
if LOOKBACK_HOURS < 1:
    raise ValueError("lookback_hours must be >= 1")


def sql_str(s: str) -> str:
    """Escape for a single-quoted SQL string literal."""
    return s.replace("\\", "\\\\").replace("'", "\\'")


def q(name: str) -> str:
    """Backtick-quote one identifier part."""
    return "`" + name.replace("`", "``") + "`"


def fqn(cat: str, sch: str, tbl: str) -> str:
    return f"{q(cat)}.{q(sch)}.{q(tbl)}"


OPS_FQN = f"{q(OPS_CATALOG)}.{q(OPS_SCHEMA)}"
print(f"Ops schema: {OPS}   catalogs: {', '.join(CATALOGS) or '(all visible)'}   lookback: {LOOKBACK_HOURS} h")

# COMMAND ----------

# ── 1. Discover quarantine and silver tables ─────────────────────────────────
# Same signature the Sailfish engine writes on every bronze-derived silver table: dsl_id, time,
# sourcetype, processed_time. A quarantine table is such a table whose name matches the regex.

REQUIRED = {"dsl_id", "time", "sourcetype", "processed_time"}
_cat_filter = ""
if CATALOGS:
    _cat_filter = "AND c.table_catalog IN (" + ", ".join(f"'{sql_str(c)}'" for c in CATALOGS) + ")"

rows = spark.sql(f"""
  SELECT c.table_catalog, c.table_schema, c.table_name, collect_set(lower(c.column_name)) AS cols
  FROM system.information_schema.columns c
  JOIN system.information_schema.tables t
    ON  t.table_catalog = c.table_catalog AND t.table_schema = c.table_schema AND t.table_name = c.table_name
  WHERE c.table_schema <> 'information_schema'
    AND t.table_type IN ('MANAGED', 'EXTERNAL', 'STREAMING_TABLE')
    AND NOT (c.table_catalog = '{sql_str(OPS_CATALOG.lower())}' AND c.table_schema = '{sql_str(OPS_SCHEMA.lower())}')
    {_cat_filter}
  GROUP BY ALL
""").collect()

quarantine, silver = [], []
for r in rows:
    cols = set(r["cols"])
    name = f"{r['table_catalog']}.{r['table_schema']}.{r['table_name']}"
    if not REQUIRED <= cols or (EXCLUDE_RE and EXCLUDE_RE.search(name)):
        continue
    t = dict(cat=r["table_catalog"], sch=r["table_schema"], tbl=r["table_name"], name=name, cols=cols)
    if QUARANTINE_RE.search(r["table_name"]):
        quarantine.append(t)
    elif SILVER_RE.search(r["table_name"]):
        silver.append(t)

quarantine.sort(key=lambda t: t["name"])
silver.sort(key=lambda t: t["name"])
print(f"{len(quarantine)} quarantine table(s), {len(silver)} silver table(s)")
for t in quarantine:
    print(f"  quarantine: {t['name']}")

found_cats = {t["cat"].lower() for t in quarantine + silver}
for c in sorted(set(CATALOGS) - found_cats):
    print(f"⚠️  no Sailfish silver/quarantine tables found in catalog {c}: check the name and the run "
          f"identity's USE CATALOG / USE SCHEMA / SELECT grants")
if len(quarantine) < MIN_TABLES:
    raise RuntimeError(
        f"found {len(quarantine)} quarantine table(s), fewer than min_tables={MIN_TABLES}. Check the run "
        f"identity's grants (system.information_schema lists only tables it can access) and the catalogs "
        f"setting ({', '.join(CATALOGS) or 'all visible'}). If no preset has a record contract yet, set "
        f"min_tables=0.")

# COMMAND ----------

# ── 2. Per-table projection to one common shape ──────────────────────────────
# Content kind: what the rejected payload looks like, so the alert says "JSON arrived in a CSV feed"
# rather than just "rows failed". Same classification as the experimental drift monitor.

KIND_VARIANT = r"""CASE
  WHEN data IS NULL THEN 'null'
  WHEN __c0 IS NOT NULL THEN CASE
    WHEN __c0 RLIKE '^[\\[{]' THEN 'json_in_csv'
    WHEN __c0 RLIKE '^<' THEN 'markup_in_csv'
    ELSE 'csv_positional' END
  ELSE CASE substr(to_json(data), 1, 1)
    WHEN '{' THEN 'variant_object'
    WHEN '[' THEN 'variant_array'
    ELSE 'variant_scalar' END END"""
KIND_TEXT = r"""CASE
  WHEN value IS NULL THEN 'null'
  WHEN ltrim(value) RLIKE '^[\\[{]' THEN 'text_json'
  WHEN value RLIKE '(^|\\s)(CEF|LEEF):[0-9]' THEN 'text_cef_leef'
  WHEN ltrim(value) RLIKE '^<[0-9]{1,3}>' THEN 'text_syslog'
  WHEN ltrim(value) RLIKE '^<' THEN 'text_markup'
  ELSE 'text' END"""

WINDOW = f"processed_time >= current_timestamp() - INTERVAL {LOOKBACK_HOURS} HOURS"
EMPTY = ("SELECT CAST(NULL AS STRING) AS table_name, CAST(NULL AS STRING) AS source, "
         "CAST(NULL AS STRING) AS sourcetype, CAST(NULL AS TIMESTAMP) AS processed_time, "
         "CAST(NULL AS STRING) AS file_path, CAST(NULL AS STRING) AS content_kind, "
         "CAST(NULL AS STRING) AS sample WHERE FALSE")


def projection(t) -> str:
    cols = t["cols"]
    source = "CAST(source AS STRING)" if "source" in cols else "CAST(NULL AS STRING)"
    file_path = ("regexp_replace(_metadata.file_path, '^dbfs:', '')" if "_metadata" in cols
                 else "CAST(NULL AS STRING)")
    if "data" in cols:
        inner = f"SELECT *, ltrim(try_variant_get(data, '$._c0', 'STRING')) AS __c0 FROM {fqn(t['cat'], t['sch'], t['tbl'])} WHERE {WINDOW}"
        kind, sample = KIND_VARIANT, "substr(to_json(data), 1, 200)"
    elif "value" in cols:
        inner = f"SELECT * FROM {fqn(t['cat'], t['sch'], t['tbl'])} WHERE {WINDOW}"
        kind, sample = KIND_TEXT, "substr(value, 1, 200)"
    else:
        inner = f"SELECT * FROM {fqn(t['cat'], t['sch'], t['tbl'])} WHERE {WINDOW}"
        kind, sample = "'unknown'", "CAST(NULL AS STRING)"
    return (f"SELECT '{sql_str(t['name'])}' AS table_name, {source} AS source, "
            f"CAST(sourcetype AS STRING) AS sourcetype, processed_time, {file_path} AS file_path, "
            f"{kind} AS content_kind, {sample} AS sample FROM ({inner})")


recent_sql = "\nUNION ALL\n".join(projection(t) for t in quarantine) or EMPTY

# COMMAND ----------

# ── 3. Create the views ──────────────────────────────────────────────────────

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {OPS_FQN}")

spark.sql(f"""
CREATE OR REPLACE VIEW {OPS_FQN}.guardrails_quarantine_recent
COMMENT 'Sailfish guardrails: rows that failed a preset record contract in the last {LOOKBACK_HOURS} h, across every *_quarantine table. Rebuilt by notebooks/guardrails/quarantine_views.py.'
AS {recent_sql}
""")

# One row. `findings` = quarantined rows in the window; `detail` = one line per table / feed / content
# kind (largest first, at most 20, plus a count of the rest). Shown in the alert email.
spark.sql(f"""
CREATE OR REPLACE VIEW {OPS_FQN}.guardrails_alert_quarantine
COMMENT 'Sailfish guardrails alert: one row, findings > 0 when any row failed a record contract in the last {LOOKBACK_HOURS} h.'
AS
WITH groups AS (
  SELECT table_name, source, sourcetype, content_kind,
         count(*) AS row_count, min(processed_time) AS first_seen, max(processed_time) AS last_seen,
         max(file_path) AS sample_file
  FROM {OPS_FQN}.guardrails_quarantine_recent
  GROUP BY ALL
), lines AS (
  SELECT row_count,
         format_string('%s [%s/%s]: %d rows, content %s, %s to %s, e.g. %s',
                       table_name, coalesce(source, '?'), coalesce(sourcetype, '?'), row_count,
                       coalesce(content_kind, '?'),
                       date_format(first_seen, 'yyyy-MM-dd HH:mm'), date_format(last_seen, 'yyyy-MM-dd HH:mm'),
                       coalesce(sample_file, '(no file)')) AS line
  FROM groups
)
SELECT
  coalesce(sum(row_count), 0) AS findings,
  CASE WHEN count(*) = 0 THEN 'No rows failed a record contract in the last {LOOKBACK_HOURS} h ({len(quarantine)} quarantine tables watched).'
       ELSE concat(
         concat_ws('\\n', transform(slice(sort_array(collect_list(struct(-row_count AS k, line AS line))), 1, 20), x -> x.line)),
         CASE WHEN count(*) > 20 THEN concat('\\n… and ', count(*) - 20, ' more') ELSE '' END,
         '\\nTriage: SELECT * FROM {sql_str(OPS)}.guardrails_quarantine_recent')
  END AS detail
FROM lines
""")


# Coverage: a silver table <prefix>_silver "has a contract" when <prefix>_quarantine sits in the same
# schema. Presets name their transforms freely, so this is a hint, not proof: check the preset itself.
def prefix(tbl: str, rx) -> str:
    return rx.sub("", tbl)


q_index = {(t["cat"], t["sch"], prefix(t["tbl"], QUARANTINE_RE)) for t in quarantine}
cov_rows = [(t["name"], (t["cat"], t["sch"], prefix(t["tbl"], SILVER_RE)) in q_index) for t in silver]
cov_values = ", ".join(f"('{sql_str(n)}', {str(h).lower()})" for n, h in cov_rows)
cov_sql = (f"SELECT * FROM VALUES {cov_values} AS t(silver_table, has_quarantine)" if cov_rows
           else "SELECT CAST(NULL AS STRING) AS silver_table, CAST(NULL AS BOOLEAN) AS has_quarantine WHERE FALSE")
spark.sql(f"""
CREATE OR REPLACE VIEW {OPS_FQN}.guardrails_contract_coverage
COMMENT 'Sailfish guardrails: each *_silver table and whether a matching *_quarantine table exists (a record contract is in place). Snapshot from the last run of notebooks/guardrails/quarantine_views.py.'
AS {cov_sql}
""")

uncovered = [n for n, h in cov_rows if not h]
print(f"Views rebuilt in {OPS}: guardrails_quarantine_recent, guardrails_alert_quarantine, guardrails_contract_coverage")
print(f"Contract coverage: {len(cov_rows) - len(uncovered)} of {len(cov_rows)} silver table(s) have a quarantine table")
for n in uncovered[:50]:
    print(f"  no quarantine: {n}")
if len(uncovered) > 50:
    print(f"  … and {len(uncovered) - 50} more (SELECT * FROM {OPS}.guardrails_contract_coverage WHERE NOT has_quarantine)")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {OPS_FQN}.guardrails_alert_quarantine"))
