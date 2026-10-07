# Sailfish — Advanced Configuration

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

## Moving Tables Between Pipelines

Lakeflow supports reassigning a streaming table or materialized view from one SDP pipeline to another without recreating the table or losing existing data — useful when splitting a pipeline into smaller ones, merging pipelines, or reusing an existing Silver table after its Bronze source changes.

> **Reference**: [Move tables between Lakeflow Declarative Pipelines](https://docs.databricks.com/aws/en/dlt/move-table)

### Requirements

- Databricks Runtime 16.3+ (17.2+ for cross-workspace moves)
- You must be the run-as user and owner of **both** the source and destination pipelines
- Both pipelines must share a metastore
- The destination pipeline must use default (Unity Catalog) publishing mode

### Procedure

1. **Stop the source pipeline** and wait for it to fully stop.
2. **Remove the table's definition** from the source pipeline's code (keep a copy for reference).
3. **Reassign ownership** by running `ALTER TABLE ... SET TBLPROPERTIES` against the table. There's no dedicated CLI subcommand for this — use the generic API passthrough against the SQL Statement Execution API:

```bash
databricks api post /api/2.0/sql/statements --json '{
  "warehouse_id": "<warehouse-id>",
  "wait_timeout": "30s",
  "statement": "ALTER STREAMING TABLE <catalog>.<schema>.<table> SET TBLPROPERTIES(\"pipelines.pipelineId\"=\"<destination-pipeline-id>\")"
}'
```

4. **Add the table's definition** to the destination pipeline's code, pointed at its new source if applicable.
5. **Run the destination pipeline.**

### After Moving: Checkpoint Mismatch

If the destination pipeline reads from a genuinely different upstream source than the one this table's flow originally used (e.g. a new Bronze table replacing an old one), the update will likely fail with:

```
DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE
```

This is expected — the flow's checkpoint still remembers the old source table's ID. **Do not run a Full Refresh**, which truncates the table and discards the data you just migrated. Instead, follow [Checkpoint Resets in SDP](#checkpoint-resets-in-sdp-spark-declarative-pipeline) below to clear just that flow's checkpoint while preserving the table's existing rows.

### After Splitting: Duplicate Gold Records from History Replay

When you **split** one pipeline into several (e.g. a combined `zscaler_zia` pipeline into separate `web`, `firewall`, and `dns` pipelines), each new pipeline gets a **brand-new Gold flow with an empty checkpoint**. Unlike Silver streaming tables — whose ownership (and checkpoint) can be moved with `ALTER TABLE ... SET TBLPROPERTIES` — **Gold is a Delta sink (`create_sink` + `append_flow`), not an ownable table, so its checkpoint cannot be carried over to the new pipeline.**

A fresh Gold flow reads its Silver source from **Delta version 0**, replaying the *entire* Silver history — including rows the retired pipeline's Gold flow already wrote — and re-appends them into the shared OCSF Gold table. The result is **duplicate Gold rows carrying the old source path**, each with a fresh `dsl_id` (so they are not detectable as duplicates by `dsl_id`).

#### Prevention: `startingVersion` on the Gold read

Set `startingVersion` (or `startingTimestamp`) on the new Gold transform block so the fresh flow begins at Silver's *current* version instead of replaying from 0:

```yaml
gold:
  - name: http_activity
    flow_name: http_activity_web
    input: zscaler_zia_web_silver
    startingVersion: 1234          # Silver's current version at split time
    fields:
      - name: http_request.http_method
        from: web_reqmethod
      # ... rest of fields unchanged
```

Use `startingTimestamp: "2026-07-08T00:00:00Z"` as an alternative (if both are set, `startingVersion` wins). Find the version to use right before the first run of the new pipeline:

```sql
DESCRIBE HISTORY <catalog>.<silver_schema>.zscaler_zia_web_silver LIMIT 1;
-- use the `version` from the latest (top) row
```

> ⚠️ ***`startingVersion` / `startingTimestamp` only take effect on a fresh checkpoint.*** They are read once, when a flow first initializes with no existing checkpoint. If the Gold flow has **already run** (checkpoint exists), these options are silently ignored — set them **before** the new pipeline's first run. Existing presets that omit both keys are completely unaffected (the read is identical to before).

#### Cleanup: If Duplicates Already Landed

If the replay already happened, first confirm it and scope the damage, then delete only the re-ingested copy. `raw_data` is a VARIANT wrapping JSON-as-string, so the original source path must be extracted with `parse_json(raw_data::string):source::string`.

**1. Is the flow still actively writing duplicates?** (If so, stop the pipeline first — deleting now just races the stream.)

```sql
SELECT
  MAX(metadata.processed_time)                                              AS latest_old_path_write,
  timestampdiff(MINUTE, MAX(metadata.processed_time), current_timestamp()) AS mins_since_last,
  COUNT(*)                                                                  AS old_path_rows
FROM <catalog>.<gold_schema>.<gold_table>
WHERE parse_json(raw_data::string):source::string LIKE '%<old_path_fragment>%';
```

**2. Confirm two distinct `processed_time` clusters** (original rows vs. recent backfill):

```sql
SELECT
  DATE(metadata.processed_time)               AS processed_day,
  parse_json(raw_data::string):source::string AS src_path,
  COUNT(*)                                    AS rows
FROM <catalog>.<gold_schema>.<gold_table>
WHERE metadata.log_provider = '<provider>'
GROUP BY 1, 2
ORDER BY processed_day DESC;
```

**3. Prove they are logical duplicates on a business key** (`dsl_id` differs per write, so group by event content):

```sql
SELECT
  time, src_endpoint.ip, user.name, url.text,   -- adjust to populated OCSF columns
  COUNT(*)               AS copies,
  COUNT(DISTINCT dsl_id) AS distinct_dsl_ids
FROM <catalog>.<gold_schema>.<gold_table>
WHERE metadata.log_provider = '<provider>'
GROUP BY time, src_endpoint.ip, user.name, url.text
HAVING COUNT(*) > 1
ORDER BY copies DESC
LIMIT 50;
```

**4. Delete only the re-ingested copy**, scoped by `processed_time` so the originals survive. **Stop the pipeline first** and use the boundary identified in step 2:

```sql
DELETE FROM <catalog>.<gold_schema>.<gold_table>
WHERE metadata.log_provider = '<provider>'
  AND parse_json(raw_data::string):source::string LIKE '%<old_path_fragment>%'
  AND metadata.processed_time >= '<backfill_start_timestamp>';   -- only the recent replay
```

> ⚠️ Do **not** delete purely on the old source path — that would also remove the legitimate original rows the retired pipeline wrote. The `processed_time` bound is what distinguishes the duplicate backfill from the originals.

---

## Checkpoint Resets in SDP (Spark Declarative Pipeline)

When schema changes or OCSF mapping updates require reprocessing data through a gold table, you may need to reset the checkpoint for specific streaming flows in SDP. Databricks supports **selective checkpoint resets** via the pipeline update API, allowing you to clear checkpoints for individual flows without restarting the entire pipeline.

> **Reference**: [Start a pipeline update to clear selective streaming flows checkpoints](https://docs.databricks.com/aws/en/ldp/updates#start-a-pipeline-update-to-clear-selective-streaming-flows-checkpoints)

### How to Reset a Checkpoint for a Specific Flow

Use the Databricks Pipelines REST API to trigger a selective checkpoint reset, specifying the **fully qualified table path** of the flow to reset:

```bash
curl -X POST \
  -H "Authorization: Bearer <your-token>" \
  -H "Content-Type: application/json" \
  -d '{
    "reset_checkpoint_selection": ["<catalog.schema.table>"]
  }' \
  https://<your-workspace>.cloud.databricks.com/api/2.0/pipelines/<your-pipeline-id>/updates
```

**Example** — resetting the checkpoint for a `network_activity` gold table:

```bash
curl -X POST \
  -H "Authorization: Bearer <your-token>" \
  -H "Content-Type: application/json" \
  -d '{
    "reset_checkpoint_selection": ["my_catalog.gold.network_activity"]
  }' \
  https://my-workspace.cloud.databricks.com/api/2.0/pipelines/abc123/updates
```

This tells SDP to clear only that flow's checkpoint and replay data from the beginning of the silver table. All other flows in the pipeline continue from their existing checkpoints.

### Running as a Service Principal

If the pipeline's `run_as` identity is a service principal, the update must be triggered as that same service principal — a personal token won't satisfy the "must be the owner of the pipeline" requirement. Use the Databricks CLI with OAuth M2M client credentials instead of a personal access token:

```bash
unset DATABRICKS_TOKEN
export DATABRICKS_HOST=https://<your-workspace-url>
export DATABRICKS_CLIENT_ID=<service-principal-client-id>
export DATABRICKS_CLIENT_SECRET=<service-principal-oauth-secret>
databricks pipelines start-update --profile <env> <pipeline-id> --json '{"reset_checkpoint_selection": ["<catalog>.<schema>.<table>"]}'
```

`unset DATABRICKS_TOKEN` first avoids a stale personal-token env var taking precedence over the OAuth client credentials. The service principal needs an OAuth secret already generated and must already be assigned to the workspace — see [Authorize service principal access to Databricks with OAuth](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m).

### Post-Checkpoint Reset: Deleting Stale Records from Gold Tables

After resetting a checkpoint, the gold table will be repopulated from the beginning of the silver stream. If the previous run wrote records with an older schema version (tracked via `metadata.log_version`), delete those stale records before triggering the checkpoint reset to avoid duplicates.

Use a targeted `DELETE` statement scoped by `metadata.log_provider`, `metadata.log_name`, and `metadata.log_version` to remove only the records from the affected source and schema version:

```sql
-- Delete stale records from a gold table for a specific source and schema version
DELETE FROM catalog.db.table
WHERE metadata.log_provider = '<source>'
  AND metadata.log_name = '<sourcetype>'
  AND metadata.log_version = '<source>@<sourcetype>:version@<version>';
```

**Example** — removing old Zeek connection records before replaying with an updated schema:

```sql
DELETE FROM my_catalog.gold.network_activity
WHERE metadata.log_provider = 'zeek'
  AND metadata.log_name = 'conn'
  AND metadata.log_version = 'zeek@conn:version@1.0';
```

**Running the DELETE from the CLI (service principal):** where `databricks experimental aitools` is not available, execute the statement through the [SQL Statement Execution API](https://docs.databricks.com/api/workspace/statementexecution/executestatement) as the service principal. Authenticate with OAuth M2M (same pattern as above) and pass the `warehouse_id` in the request body — the `--warehouse` flag is not available on all CLI versions.

The most reliable way to avoid shell-quoting problems (the SQL string literal needs single quotes, which collide with an inline `--json '{...}'`) is to write the body to a file and pass it with `@`:

```bash
unset DATABRICKS_TOKEN
export DATABRICKS_HOST=https://<your-workspace-url>
export DATABRICKS_CLIENT_ID=<service-principal-client-id>
export DATABRICKS_CLIENT_SECRET=<service-principal-oauth-secret>

# Build the request body (heredoc writes the single quotes literally — no escaping)
cat > /tmp/delete_stale.json <<EOF
{
  "warehouse_id": "<warehouse-id>",
  "wait_timeout": "30s",
  "statement": "DELETE FROM <catalog>.<schema>.<table> WHERE metadata.log_version = '<source>@<sourcetype>:version@<version>'"
}
EOF

databricks api post /api/2.0/sql/statements --profile <env> --json @/tmp/delete_stale.json
```

If you must inline the JSON instead of using a file, escape each single quote in the SQL literal with the `'\''` idiom (close the shell quote, emit an escaped quote, reopen):

```bash
databricks api post /api/2.0/sql/statements --profile <env> --json '{
  "warehouse_id": "<warehouse-id>",
  "wait_timeout": "30s",
  "statement": "DELETE FROM <catalog>.<schema>.<table> WHERE metadata.log_version = '\''<source>@<sourcetype>:version@<version>'\''"
}'
```

> **Note**: `databricks api post` returns HTTP 200 even when the SQL fails — check `status.state` in the response (`SUCCEEDED` / `FAILED`) and read `status.error.message` on failure; `result` carries `num_affected_rows` for a `DELETE`. The service principal needs `CAN_USE` on the warehouse plus `USE CATALOG` / `USE SCHEMA` / `MODIFY` on the target table — a missing `USE SCHEMA` grant can surface as `TABLE_OR_VIEW_NOT_FOUND` rather than a permission error.

After deletion, trigger the SDP pipeline update with `reset_checkpoint_selection` to replay and repopulate with the new schema version (e.g., `zeek@conn:version@1.1`).

> **Note**: Before resetting the checkpoint, manually increment the `metadata.log_version` value in your gold preset YAML (e.g., `zeek@conn:version@1.0` → `zeek@conn:version@1.1`). This ensures all reprocessed rows are written with the new version tag, making them distinguishable from any previously ingested records and enabling targeted deletes or audits in the future.

### Workflow Summary

**SDP (Spark Declarative Pipeline):**

1. **Increment** `metadata.log_version` in your preset YAML (e.g., `1.0` → `1.1`) to tag reprocessed rows with a new version
2. **Update** any other OCSF field mappings in the preset as needed
3. **Delete** stale records from the gold table scoped to the old `metadata.log_version`
4. **Reset** the checkpoint for the specific flow using `reset_checkpoint_selection`
5. **Run** the pipeline — the flow replays from the beginning and writes records tagged with the new schema version

**SSS (Spark Structured Streaming):**

Unlike SDP, SSS does not have a built-in API for selective checkpoint resets. The checkpoint directory must be **manually deleted** before restarting the job.

1. **Increment** `metadata.log_version` in your preset YAML (e.g., `1.0` → `1.1`)
2. **Update** any other OCSF field mappings in the preset as needed
3. **Delete** stale records from the gold table scoped to the old `metadata.log_version`
4. **Delete** the checkpoint directory for the affected stream — either via `dbutils` or the Databricks UI (DBFS/Volumes browser):

```python
# Delete checkpoint for a specific gold stream via dbutils
dbutils.fs.rm("/Volumes/sailfish/checkpoints/gold-network_activity", recurse=True)
```

5. **Restart** the job — the stream replays from the beginning and writes records tagged with the new schema version

> **Note**: The checkpoint path follows the pattern `{checkpoints_location}/gold-{table_name}` as configured in the job parameters.

---

## Reprocessing After Silver Schema Changes (Full Refresh)

The [Checkpoint Resets](#checkpoint-resets-in-sdp-spark-declarative-pipeline) workflow above covers changes to **gold mappings only** — where Silver already contains every column Gold needs, so replaying Silver → Gold is enough.

This scenario is different: you changed **Silver itself** — extracting *new* columns from Bronze, fixing Silver parsing, or adding fields to unmapped. A gold-only checkpoint reset will **not** work here, because replaying Silver → Gold cannot populate columns that Silver never extracted for the historical rows. Silver must be reprocessed from Bronze, which means a **full refresh of the Silver table**.

### Do you even need to reprocess history?

Decide this first — it determines whether you touch anything at all:

- **New data only** — if you only need the new columns/mappings on data going forward, just **deploy the updated preset**. New Silver rows extract the new columns; new Gold rows get the fixed mappings; historical rows stay on the old version. No refresh, no deletes, no duplicates. *This is by far the simplest path — prefer it unless you specifically need historical data corrected.*
- **Reprocess history** — if historical rows must be corrected too, follow the full-refresh procedure below.

### Why full refresh (not a checkpoint reset) for Silver

| Operation on Silver | Effect | Duplicates? |
|---|---|---|
| **Full refresh** | Truncates Silver, clears its checkpoint, rebuilds from Bronze with the new columns | No Silver duplicates (table was truncated) |
| **Checkpoint reset** (`reset_checkpoint_selection`) | Keeps existing Silver rows, replays Bronze from v0 | **Yes** — Silver rows duplicated |

So Silver uses **full refresh**. The duplicates then land in **Gold**: a full refresh of an upstream streaming table (Bronze or Silver) cascades downstream, and because Gold is an append-only sink (`create_sink` + `append_flow`), the cascade **re-appends the entire replayed history as new rows** — confirmed in testing. The sink has no truncate/merge semantics, so nothing removes the pre-existing rows; you get one full extra copy. Those Gold duplicates are removed by a version-scoped `DELETE` (see [Deleting Stale Records](#post-checkpoint-reset-deleting-stale-records-from-gold-tables) above for the statement).

> **Scope the refresh to Silver only** (not Bronze) unless you specifically need to re-ingest source files. A Silver-only full refresh does **not** re-ingest Bronze — Bronze keeps its Auto Loader checkpoint and is untouched. Silver simply re-reads Bronze's existing Delta rows (a table-to-table read, not source ingestion) and rebuilds with the new columns. Only refresh Bronze if the raw source itself must be re-read.

### Prerequisites

- **Bronze must still retain the full history** you want back. A Silver full refresh replays from Bronze — if Bronze has been vacuumed or aged out, that data will not return. Sanity-check Bronze row counts / `DESCRIBE HISTORY` before truncating Silver.
- Confirm you are the owner / run-as identity of the pipeline (same as any other update).

### Procedure (per pipeline)

Run this on **one pipeline first**, verify the full cycle, then repeat for the others. Do not fire all pipelines at once.

1. **Update the preset and bump the version.** Make the Silver column/mapping/unmapped changes, and increment `metadata.log_version` (e.g. `azure@aad_signin:version@1.0` → `...@1.1`) so reprocessed Gold rows are distinguishable from the stale originals. Deploy the bundle to prd.
2. **Full refresh Silver only.** In the SDP UI, select the Silver table and click **Full refresh** (leave Bronze alone). Or via the API:
   ```bash
   databricks pipelines start-update <pipeline-id> --json '{
     "full_refresh_selection": ["<catalog>.<silver_schema>.<silver_table>"]
   }'
   ```
   Silver truncates and rebuilds from Bronze with the new columns; the cascade re-appends Gold as the new version.
3. **Wait for the update to finish and validate** the new-version Gold rows — new columns populated, mappings correct, expected row counts.
4. **Delete the stale old-version Gold rows**, scoped by `metadata.log_version` (see [Deleting Stale Records](#post-checkpoint-reset-deleting-stale-records-from-gold-tables)):
   ```sql
   DELETE FROM <catalog>.<gold_schema>.<gold_table>
   WHERE metadata.log_provider = 'azure'
     AND metadata.log_name = 'aad_signin'
     AND metadata.log_version = 'azure@aad_signin:version@1.0';
   ```

> ⚠️ **Order matters — delete *after* the refresh, not before.** Unlike the gold-only checkpoint-reset workflow (which deletes first), here the new data is produced by the refresh. Deleting the old version *before* a successful refresh would leave a coverage gap if the refresh fails. Delete only once the new-version rows are confirmed present.

> ⚠️ **Gold *will* duplicate — the DELETE in step 4 is mandatory, not optional.** Confirmed in testing: whether you full-refresh **Silver only** or **Bronze and Silver together**, the cascade reaches the Gold sink and re-appends the entire history on top of the existing rows. The sink is append-only (`create_sink` + `append_flow`) — it has no truncate or merge semantics — so both the old-version and new-version copies coexist until you run the version-scoped `DELETE`. Skipping step 4 leaves every Gold row duplicated.

> **Why duplicates happen at all — it's the sink, not full refresh in general.** Sailfish writes Gold via a Delta **sink** (`create_sink` + `append_flow`) rather than a managed **streaming table** (`create_streaming_table`). This is deliberate: a sink lets *many independent pipelines* append into the same shared OCSF Gold table (e.g. `network_activity` fed by cisco, zeek, and aws pipelines at once), which a single-owner streaming table cannot do. The tradeoff is that a sink is **not** truncated by a full-refresh cascade — only re-appended to. If Gold were instead a streaming table, a full refresh would cascade down and **truncate + rebuild** it, producing no duplicates and making the step-4 `DELETE` unnecessary. So the manual cleanup here is the cost of Gold's shared-writer design, not a limitation of full refresh itself.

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
- `checkpoints_location` **(required)** — checkpoint root; per-input subdirs: `{location}/bronze-{sanitized_input_name}`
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
