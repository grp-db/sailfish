# Sailfish — Advanced Configuration

Deployment options beyond the defaults: skipping layers, routing tables to other catalogs and databases, reading fully qualified tables, and maintaining schemas.

## Contents

- [Skipping Bronze/Silver Layers](#skipping-bronzesilver-layers)
  - [With Multi-Task Jobs (SSS)](#with-multi-task-jobs-sss)
  - [With Single-Task Medallion Job (SSS)](#with-single-task-medallion-job-sss)
  - [With SDP (Spark Declarative Pipeline)](#with-sdp-spark-declarative-pipeline)
- [Per-Table Catalog/Database Configuration](#per-table-catalogdatabase-configuration)
- [Fully Qualified Table Paths](#fully-qualified-table-paths)
  - [Approach 1: Using Simple Input Names (with Database Parameters)](#approach-1-using-simple-input-names-with-database-parameters)
  - [Approach 2: Using Fully Qualified Paths (Best for Skipping Layers)](#approach-2-using-fully-qualified-paths-best-for-skipping-layers)
  - [Configuration Requirements](#configuration-requirements)
- [Checkpoint Management](#checkpoint-management)
- [SSS Job Configuration](#sss-job-configuration)
  - [Execution Options](#execution-options)
  - [Task Parameters](#task-parameters)
  - [Example: Multi-Task Job](#example-multi-task-job)
  - [Example: Single-Task Medallion Job](#example-single-task-medallion-job)
- [Schema Maintenance](#schema-maintenance)
  - [Renaming Columns (Delta Column Mapping)](#renaming-columns-delta-column-mapping)

---

## Skipping Bronze/Silver Layers

### With Multi-Task Jobs (SSS)

Skipping layers is done by **not including those tasks** in your job configuration:

**To Skip Bronze:**
- Remove the Bronze task from your job
- Silver task will read from existing Bronze tables (ensure `bronze_database` parameter points to existing tables)

**To Skip Silver:**
- Remove the Silver task from your job
- Gold task automatically maps existing Silver tables from YAML config (no changes needed)
- Ensure Silver tables exist and match the names in `silver.transform[].name` in your YAML

**To Skip Both Bronze and Silver (Gold Only):**
- Only include the Gold task in your job
- Gold task will use existing Silver tables (mapped from YAML)

```json
{
  "name": "Sailfish Gold Only",
  "tasks": [
    {
      "task_key": "gold",
      "notebook_task": {
        "notebook_path": "/Workspace/Users/user@email.com/sailfish/src/sss_gold",
        "base_parameters": {
          "silver_database": "dsl_lite.cisco",
          "preset_file": "/Workspace/Users/user@email.com/sailfish/pipelines/cisco/ios/preset.yaml",
          "checkpoints_location": "/Volumes/sailfish/checkpoints/gold",
          "continuous": "False"
        }
      }
    }
  ]
}
```

> **Note:** `gold_database` is omitted because all gold tables specify their own `catalog` and `database` in the YAML. If any table omits these, you must provide `gold_database` as a fallback.

**Note:** The `sss_gold.py` notebook automatically maps existing Silver tables from your YAML's `silver.transform[].name` section, so no additional configuration is needed when skipping Silver.

### With Single-Task Medallion Job (SSS)

Skipping layers is done using the `skip_bronze` and `skip_silver` parameters:

**To Skip Bronze:**
- Set `skip_bronze: "True"` in job parameters
- Silver layer will read from existing Bronze tables (ensure `bronze_database` parameter points to existing tables)

**To Skip Silver:**
- Set `skip_silver: "True"` in job parameters
- Gold layer automatically maps existing Silver tables from YAML config
- Ensure Silver tables exist and match the names in `silver.transform[].name` in your YAML

**To Skip Both Bronze and Silver (Gold Only):**

```json
{
  "name": "Sailfish Gold Only (Medallion)",
  "tasks": [
    {
      "task_key": "medallion",
      "notebook_task": {
        "notebook_path": "/Workspace/Users/user@email.com/sailfish/src/sss_medallion",
        "base_parameters": {
          "bronze_database": "dsl_lite.cisco",
          "silver_database": "dsl_lite.cisco",
          "gold_database": "dsl_lite.ocsf",
          "skip_bronze": "True",
          "skip_silver": "True",
          "preset_file": "/Workspace/Users/user@email.com/sailfish/pipelines/cisco/ios/preset.yaml",
          "checkpoints_location": "/Volumes/sailfish/checkpoints",
          "continuous": "False"
        }
      }
    }
  ]
}
```

### With SDP (Spark Declarative Pipeline)

```json
{
  "configuration": {
    "dsl_lite.silver_database_name": "silver",
    "dsl_lite.config_file": "/Workspace/Users/user@email.com/sailfish/pipelines/cisco/ios/preset.yaml",
    "dsl_lite.skip_bronze": "true",
    "dsl_lite.skip_silver": "true"
  }
}
```

> **Note:** `dsl_lite.gold_database_name` is omitted because all gold tables specify their own `catalog` and `database` in the YAML. If any table omits these, you must provide `dsl_lite.gold_database_name` (and optionally `dsl_lite.gold_catalog_name`) as defaults.

---

## Per-Table Catalog/Database Configuration

Both SDP and Spark Job modes support per-table catalog and database configuration in the YAML preset file. This allows you to route different OCSF tables to different catalogs/databases.

**Two Approaches for Flexibility:**

1. **Using Config Parameters** (Recommended for most cases):
   - Specify `bronze_database`, `silver_database`, `gold_database` parameters (or `dsl_lite.*_database_name` for SDP)
   - Tables are constructed from these parameters + table names from YAML
   - Simple and portable across environments

2. **Using Fully Qualified Table Paths** (For advanced scenarios):
   - Specify fully qualified table names directly in YAML `input` fields: `catalog.database.table` or `database.table`
   - No need for database parameters when all tables use fully qualified paths
   - Useful for referencing tables from different catalogs/databases or outside the current pipeline

**Example: Per-Table Catalog/Database in YAML**

```yaml
gold:
  # Table 1: Uses per-table catalog/database
  - name: network_activity
    input: zeek_conn_silver
    catalog: my_catalog_1      # Optional: per-table catalog
    database: my_database_1    # Optional: per-table database
    fields:
      - name: activity_id
        expr: "CASE WHEN conn_state = 'SF' THEN 2 ELSE 6 END"
      # ... other fields ...

  # Table 2: Falls back to global config (gold_database / dsl_lite.gold_database_name)
  - name: dns_activity
    input: zeek_conn_silver
    # No catalog/database specified - uses global defaults
    fields:
      - name: query.hostname
        from: query_name
      # ... other fields ...
```

**Fully Qualified Table Paths:**
- Silver tables can specify `input: catalog.database.table` to reference bronze tables with fully qualified paths
- Gold tables can specify `input: catalog.database.table` to reference silver tables with fully qualified paths
- **Important Distinction:**
  - **YAML `input` fields:** Specify **where to read from** (source tables)
  - **Job/Notebook parameters (`bronze_database`, `silver_database`):** Specify **where to write to** (output tables)
  - **YAML `catalog`/`database` fields (Gold only):** Specify **where to write to** (output tables) — only supported for Gold tables
- **When creating tables** (not skipping), you still need database **parameters** to specify where to write output tables
- **When skipping layers**, database parameters can be omitted if all tables use fully qualified `input` paths
- **Bronze and Silver tables** don't support `catalog`/`database` fields in YAML (unlike Gold tables) — you must use parameters

**How it works:**
- **For Gold Tables:**
  - **Input (where to read from):** If `input` contains a dot (`.`) → treated as fully qualified name, used directly. If `input` has no dot → looked up in `silver_tables` dictionary (constructed from `silver_database` parameter)
  - **Output (where to write to):** If `catalog` and/or `database` are specified in YAML → uses those values. If omitted → falls back to `gold_database` parameter

- **For Silver Tables:**
  - **Input (where to read from):** If `input` is specified and contains a dot (`.`) → treated as fully qualified bronze table name. If `input` is omitted or has no dot → uses default `bronze_table_name` (constructed from `bronze_database` parameter)
  - **Output (where to write to):** Always uses `silver_database` **job parameter** — Silver doesn't support `catalog`/`database` fields in YAML

- **For Bronze Tables:**
  - **Output (where to write to):** Always uses `bronze_database` **job parameter** — Bronze doesn't support `catalog`/`database` fields in YAML

---

## Fully Qualified Table Paths

> **Note:** Fully qualified paths are most useful when **skipping layers**. When creating all layers, you still need database parameters to specify where to write tables.

### Approach 1: Using Simple Input Names (with Database Parameters)

**YAML (`preset.yaml`):**
```yaml
name: cisco_ios
description: "Cisco IOS logs"

autoloader:
  inputs:
    - /Volumes/logs/cisco/ios/
  format: text

bronze:
  name: cisco_ios_bronze
  preTransform:
    - ["*", "TO_TIMESTAMP(...) as time"]

silver:
  transform:
    - name: cisco_ios_silver
      # No input field - uses bronze_database parameter
      fields:
        - name: timestamp
          expr: "..."

gold:
  - name: authentication
    input: cisco_ios_silver  # Simple name - uses silver_database parameter
    filter: facility IN ('AAA', 'SEC_LOGIN')
    fields:
      - name: time
        expr: CAST(timestamp AS TIMESTAMP)
```

**Job Parameters (SSS Medallion):**
```json
{
  "bronze_database": "bronze_db",
  "silver_database": "silver_db",
  "gold_database": "gold_db",
  "preset_file": "/path/to/preset.yaml",
  "checkpoints_location": "/Volumes/checkpoints",
  "skip_bronze": "False",
  "skip_silver": "False"
}
```

**Resulting Tables:**
- Bronze: `bronze_db.cisco_ios_bronze`
- Silver: `silver_db.cisco_ios_silver` (reads from `bronze_db.cisco_ios_bronze`)
- Gold: `gold_db.authentication` (reads from `silver_db.cisco_ios_silver`)

---

### Approach 2: Using Fully Qualified Paths (Best for Skipping Layers)

**Use Case 1: Skipping Bronze, Creating Silver (Cross-Database Read)**

**YAML (`preset.yaml`):**
```yaml
name: cisco_ios
description: "Cisco IOS logs"

# No autoloader or bronze sections needed (skipping bronze)

silver:
  transform:
    - name: cisco_ios_silver
      input: prod_catalog.raw_db.cisco_ios_bronze  # Read from existing bronze in different database
      fields:
        - name: timestamp
          expr: "..."

gold:
  - name: authentication
    input: cisco_ios_silver  # Simple name - uses silver_database parameter
    catalog: prod_catalog
    database: gold_db
    filter: facility IN ('AAA', 'SEC_LOGIN')
    fields:
      - name: time
        expr: CAST(timestamp AS TIMESTAMP)
```

**Job Parameters (SSS Medallion):**
```json
{
  "silver_database": "prod_catalog.enriched_db",
  "preset_file": "/path/to/preset.yaml",
  "checkpoints_location": "/Volumes/checkpoints",
  "skip_bronze": "True",
  "skip_silver": "False"
}
```

**Result:** Silver reads from `prod_catalog.raw_db.cisco_ios_bronze` (existing) but writes to `prod_catalog.enriched_db.cisco_ios_silver` (new table).

---

**Use Case 2: Gold Only — No Database Parameters Needed**

**YAML (`preset.yaml`):**
```yaml
name: cisco_ios
description: "Cisco IOS logs"

gold:
  - name: authentication
    input: prod_catalog.enriched_db.cisco_ios_silver  # Fully qualified path (source table)
    catalog: prod_catalog  # Target catalog where gold table will be written
    database: gold_db      # Target database where gold table will be written
    filter: facility IN ('AAA', 'SEC_LOGIN')
    fields:
      - name: time
        expr: CAST(timestamp AS TIMESTAMP)
```

**Job Parameters (SSS Medallion):**
```json
{
  "preset_file": "/path/to/preset.yaml",
  "checkpoints_location": "/Volumes/checkpoints",
  "skip_bronze": "True",
  "skip_silver": "True"
}
```

---

### Configuration Requirements

**For SSS Mode:**
- `gold_database` parameter is **optional** — only required if any table omits `database` in YAML (used as fallback)
- If **all** tables specify `database` in YAML → you can **omit** `gold_database` parameter
- If **any** table omits `database` in YAML → you **must** provide `gold_database` parameter as fallback
- Per-table `database` in YAML overrides the `gold_database` parameter
- Per-table `catalog` in YAML is optional (if omitted, table uses database only, no catalog)

**For SDP Mode:**
- If **all** tables specify both `catalog` and `database` in YAML → you can **omit** `dsl_lite.gold_database_name` and `dsl_lite.gold_catalog_name` from config
- If **any** table omits `catalog` or `database` in YAML → you **must** provide `dsl_lite.gold_database_name` (and optionally `dsl_lite.gold_catalog_name`) as defaults
- SDP requires both catalog and database to be specified (either per-table in YAML or via Spark conf defaults)

---

## Checkpoint Management

Checkpoint resets, recovering broken Gold flows, moving/splitting pipelines, and reprocessing history after Silver or Gold changes are covered in [Checkpoint Management](checkpoint-management.md) — start with its [decision table](checkpoint-management.md#choosing-a-checkpoint--reprocessing-approach).

---

## SSS Job Configuration

### Execution Options

**Option 1: Multi-Task Job** — 3 tasks running independently. Better separation of concerns; skip individual layers by removing tasks.

| Task | Notebook |
|------|----------|
| Bronze | `src/sss_bronze.py` |
| Silver | `src/sss_silver.py` (depends on Bronze) |
| Gold | `src/sss_gold.py` (depends on Silver) |

**Option 2: Single-Task Medallion Job** — one notebook running all three layers sequentially. Simpler configuration; use `skip_bronze`/`skip_silver` to skip layers.

| Task | Notebook |
|------|----------|
| All layers | `src/sss_medallion.py` |

---

### Task Parameters

**Bronze (`src/sss_bronze.py`):**
- `preset_file` **(required)** — full path to preset YAML
- `bronze_database` **(required)** — UC database for bronze tables (`catalog.database` or `database`)
- `checkpoints_location` **(required)** — checkpoint root; per-input subdirs: `{location}/bronze-{flow_key}` (the sanitized input path, or the input's pinned `flow_name` minus `bronze_`)
- `continuous` (optional, default `False`) — `True` for continuous streaming, `False` for batch

**Silver (`src/sss_silver.py`):**
- `preset_file` **(required)**
- `bronze_database` (required unless silver YAML uses fully qualified `input:` paths)
- `silver_database` **(required)** — UC database for silver tables
- `checkpoints_location` **(required)** — `{location}/silver-{sanitized_table_name}`
- `continuous` (optional, default `False`)

**Gold (`src/sss_gold.py`):**
- `preset_file` **(required)**
- `silver_database` (required unless all gold YAML uses fully qualified `input:` paths)
- `gold_database` (optional — required if any gold table omits `database` in YAML)
- `checkpoints_location` **(required)** — `{location}/gold-{table_name}`
- `continuous` (optional, default `False`)

**Medallion (`src/sss_medallion.py`) — all layers combined:**
- `preset_file` **(required)**
- `bronze_database` (required if `skip_bronze=False`)
- `silver_database` (required if `skip_silver=False`)
- `gold_database` (optional — required if any gold table omits `database` in YAML)
- `skip_bronze` (optional, default `False`)
- `skip_silver` (optional, default `False`)
- `checkpoints_location` **(required)**
- `continuous` (optional, default `False`)

---

### Example: Multi-Task Job

```json
{
  "name": "Sailfish Medallion Pipeline",
  "tasks": [
    {
      "task_key": "bronze",
      "notebook_task": {
        "notebook_path": "/Workspace/Users/user@email.com/sailfish/src/sss_bronze",
        "base_parameters": {
          "bronze_database": "dsl_lite.cisco",
          "preset_file": "/Workspace/Users/user@email.com/sailfish/pipelines/examples/cisco/ios/preset.yaml",
          "checkpoints_location": "/Volumes/sailfish/checkpoints/bronze",
          "continuous": "False"
        }
      }
    },
    {
      "task_key": "silver",
      "depends_on": [{"task_key": "bronze"}],
      "notebook_task": {
        "notebook_path": "/Workspace/Users/user@email.com/sailfish/src/sss_silver",
        "base_parameters": {
          "bronze_database": "dsl_lite.cisco",
          "silver_database": "dsl_lite.cisco",
          "preset_file": "/Workspace/Users/user@email.com/sailfish/pipelines/examples/cisco/ios/preset.yaml",
          "checkpoints_location": "/Volumes/sailfish/checkpoints/silver",
          "continuous": "False"
        }
      }
    },
    {
      "task_key": "gold",
      "depends_on": [{"task_key": "silver"}],
      "notebook_task": {
        "notebook_path": "/Workspace/Users/user@email.com/sailfish/src/sss_gold",
        "base_parameters": {
          "silver_database": "dsl_lite.cisco",
          "gold_database": "dsl_lite.ocsf",
          "preset_file": "/Workspace/Users/user@email.com/sailfish/pipelines/examples/cisco/ios/preset.yaml",
          "checkpoints_location": "/Volumes/sailfish/checkpoints/gold",
          "continuous": "False"
        }
      }
    }
  ]
}
```

### Example: Single-Task Medallion Job

```json
{
  "name": "Sailfish Medallion Pipeline (Combined)",
  "tasks": [
    {
      "task_key": "medallion",
      "notebook_task": {
        "notebook_path": "/Workspace/Users/user@email.com/sailfish/src/sss_medallion",
        "base_parameters": {
          "bronze_database": "dsl_lite.cisco",
          "silver_database": "dsl_lite.cisco",
          "gold_database": "dsl_lite.ocsf",
          "skip_bronze": "False",
          "skip_silver": "False",
          "preset_file": "/Workspace/Users/user@email.com/sailfish/pipelines/examples/cisco/ios/preset.yaml",
          "checkpoints_location": "/Volumes/sailfish/checkpoints",
          "continuous": "False"
        }
      }
    }
  ]
}
```

---

## Schema Maintenance

### Renaming Columns (Delta Column Mapping)

All Sailfish tables are created with `delta.minReaderVersion = 3` and `delta.minWriterVersion = 7`, which satisfies the minimum requirements for Delta column mapping. You can rename any column — including nested OCSF struct fields — with two metadata-only `ALTER TABLE` statements and **no data rewrite**.

**Step 1 — enable column mapping on the table** (one-time per table):
```sql
ALTER TABLE catalog.schema.table_name
SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name');
```

**Step 2 — rename the column**:
```sql
-- Top-level column
ALTER TABLE catalog.schema.table_name RENAME COLUMN old_col TO new_col;

-- Nested struct field (e.g. OCSF src_endpoint, metadata, connection_info)
ALTER TABLE catalog.schema.table_name RENAME COLUMN src_endpoint.ip TO src_endpoint.addr;
ALTER TABLE catalog.schema.table_name RENAME COLUMN metadata.log_provider TO metadata.vendor;
```

Both operations are metadata-only — the underlying Parquet files are untouched.

> **Note:** Column mapping is only needed if you need to rename columns post-deployment. Bronze/silver tables store the raw payload as VARIANT (`data`) or STRING (`value`), so source schema changes are handled by updating silver/gold expressions in the preset — not by renaming columns.
