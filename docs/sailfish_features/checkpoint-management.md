# Sailfish — Checkpoint Management

How to reset, recover, and reprocess streaming checkpoints across the Bronze → Silver → Gold flows without losing data or duplicating Gold rows. Start with the decision table, then follow the linked procedure.

Related: [Advanced Configuration](advanced-configuration.md) · [Architecture — Schema Version Tracking](architecture.md#schema-version-tracking)

## Contents

- [Choosing a Checkpoint / Reprocessing Approach](#choosing-a-checkpoint--reprocessing-approach)
- [What Identifies a Checkpoint](#what-identifies-a-checkpoint)
- [Moving Tables Between Pipelines](#moving-tables-between-pipelines)
  - [Requirements](#requirements)
  - [Procedure](#procedure)
  - [After Moving: Checkpoint Mismatch](#after-moving-checkpoint-mismatch)
  - [After Splitting: Duplicate Gold Records from History Replay](#after-splitting-duplicate-gold-records-from-history-replay)
- [Checkpoint Resets in SDP (Spark Declarative Pipeline)](#checkpoint-resets-in-sdp-spark-declarative-pipeline)
  - [How to Reset a Checkpoint for a Specific Flow](#how-to-reset-a-checkpoint-for-a-specific-flow)
  - [Running as a Service Principal](#running-as-a-service-principal)
  - [Post-Checkpoint Reset: Deleting Stale Records from Gold Tables](#post-checkpoint-reset-deleting-stale-records-from-gold-tables)
  - [Workflow Summary](#workflow-summary)
  - [Recovering a Broken Gold Flow Without Replay (`FAILED_READ_FILE.DBR_FILE_NOT_EXIST`)](#recovering-a-broken-gold-flow-without-replay-failed_read_filedbr_file_not_exist)
- [Reprocessing After Silver Schema Changes (Full Refresh)](#reprocessing-after-silver-schema-changes-full-refresh)
  - [Do you even need to reprocess history?](#do-you-even-need-to-reprocess-history)
  - [Why full refresh (not a checkpoint reset) for Silver](#why-full-refresh-not-a-checkpoint-reset-for-silver)
  - [Prerequisites](#prerequisites)
  - [Procedure (per pipeline)](#procedure-per-pipeline)
- [Other Scenarios](#other-scenarios)
  - [Changing Bronze Input Paths](#changing-bronze-input-paths)
  - [Pinning Bronze Flow Names (Legacy Pipelines)](#pinning-bronze-flow-names-legacy-pipelines)
  - [Resetting a Single Bronze Input (Raw → Bronze)](#resetting-a-single-bronze-input-raw--bronze)
  - [Adding Gold Entries or Silver Transforms](#adding-gold-entries-or-silver-transforms)
  - [Turning On Bronze to Silver Dedup](#turning-on-bronze-to-silver-dedup)
  - [Gold Table Recreated by the DDL Notebook](#gold-table-recreated-by-the-ddl-notebook)
  - [Pipeline Deleted or Recreated](#pipeline-deleted-or-recreated)
  - [Broken Bronze → Silver Stream](#broken-bronze--silver-stream)

---

## Choosing a Checkpoint / Reprocessing Approach

The sections below cover several checkpoint and reprocessing procedures. Use this table to pick the right one. First decide: **do historical Gold rows need to be reprocessed, or only new data going forward?** That answer drives everything else.

| Scenario | Approach | Bump `log_version`? | Delete from Gold? | Replays history? |
|---|---|---|---|---|
| **Gold mapping change — new data only** | Deploy the updated preset; no checkpoint action ([details](#do-you-even-need-to-reprocess-history)) | Optional (tags new rows) | No | No |
| **Gold mapping change — fix history** | `reset_checkpoint_selection` on the Gold flow; SSS: delete the checkpoint dir ([details](#checkpoint-resets-in-sdp-spark-declarative-pipeline)) | **Yes** | **Yes — before** the reset, scoped to the old version | Yes (Silver → Gold) |
| **Silver change (new columns, parsing fix) — new data only** | Deploy the updated preset ([details](#do-you-even-need-to-reprocess-history)) | Optional | No | No |
| **Silver change — fix history** | **Full refresh Silver only**; cascades to Gold ([details](#reprocessing-after-silver-schema-changes-full-refresh)) | **Yes** | **Yes — after** the refresh is validated | Yes (Bronze → Silver → Gold) |
| **Gold flow broken** (`FAILED_READ_FILE.DBR_FILE_NOT_EXIST` — vacuumed / refreshed Silver), mapping unchanged | **New `flow_name` + `startingVersion`** = Silver's latest version, then **batch-backfill the gap** ([details](#recovering-a-broken-gold-flow-without-replay-failed_read_filedbr_file_not_exist)) | No | No | No — the skipped window is backfilled, anti-joined on `dsl_id` |
| **Splitting a pipeline** — new pipeline's Gold flow reads existing Silver | **`startingVersion`** on the new Gold flow before its first run ([details](#prevention-startingversion-on-the-gold-read)) | No | No if set in time; otherwise [cleanup](#cleanup-if-duplicates-already-landed) | No |
| **Moving a table** to another pipeline (`DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE`) | `reset_checkpoint_selection` on that flow — **never** full refresh (wipes migrated rows) ([details](#after-moving-checkpoint-mismatch)) | Usually no | Depends — a replay can duplicate | Yes |
| **Silver stream broken** (`FAILED_READ_FILE.DBR_FILE_NOT_EXIST` reading Bronze) | **Full refresh Silver** — Silver has no `startingVersion` option ([details](#broken-bronze--silver-stream)) | **Yes** | **Yes — after** the refresh is validated | Yes (Bronze → Silver → Gold) |
| **Bronze parsing fix — fix history** (re-read raw files) | **Full refresh Bronze + Silver** — only while the raw files are still in the landing zone ([details](#reprocessing-after-silver-schema-changes-full-refresh)) | **Yes** | **Yes — after** the refresh is validated | Yes (raw → Bronze → Silver → Gold) |
| **Changing an existing Bronze input path** | Don't edit a running path — add the new location as a **new input** (with `cloudFiles.includeExistingFiles: "false"` if its files were already ingested) ([details](#changing-bronze-input-paths)) | No | No (if done this way) | No |
| **One Bronze input stuck** (corrupt S3 feed, large `.gz` files exhausting executors, a failing batch that won't shrink) — other inputs healthy | `modifiedAfter` = max ingested file time on **that input only**, then `reset_checkpoint_selection` on its Bronze flow (triggered mode only); SSS: delete that input's checkpoint dir ([details](#resetting-a-single-bronze-input-raw--bronze)) | No | No — `modifiedAfter` skips already-ingested files | No |
| **Adding a Gold entry or Silver transform** to a running preset | Nothing — it backfills from its upstream automatically; set `startingVersion` on a new Gold entry to skip history ([details](#adding-gold-entries-or-silver-transforms)) | No | No | Yes (into the new target only) |
| **Turning on bronze to silver `dedup`** for a running Silver transform | Deploy with the version bump, then **full refresh Silver only** (SSS: truncate Silver + delete its checkpoint) — adding a stateful operator isn't supported on an existing checkpoint ([details](#turning-on-bronze-to-silver-dedup)) | **Yes** | **Yes — after** the refresh is validated | Yes (Bronze → Silver → Gold), now de-duplicated |
| **Gold table recreated** (re-ran `create_ocsf_tables.py`) | `reset_checkpoint_selection` on **every** flow writing that table, in **every** pipeline ([details](#gold-table-recreated-by-the-ddl-notebook)) | No | No — the table is empty | Yes (Silver → Gold) |
| **Pipeline deleted / recreated** (`bundle destroy`, renamed bundle pipeline key) | Avoid. If unavoidable: bump `log_version` before redeploying, delete the old version after ([details](#pipeline-deleted-or-recreated)) | **Yes** | **Yes — after** the rebuild is validated | Yes (everything) |

**Rules of thumb**

- **Renaming = a new checkpoint.** Any change to what [identifies a checkpoint](#what-identifies-a-checkpoint) — an input path, a Silver `name`, a Gold `flow_name` (or `name` when `flow_name` is unset), or the pipeline itself — starts a fresh stream that replays its upstream from the beginning. Do it deliberately (with `startingVersion` where available), never as a cosmetic edit.
- **Fixing history ⇒ bump version + delete.** Any replay into Gold appends duplicates, because the Gold sink is append-only. The version bump is what makes the old copy safely deletable.
- **Gold-only reset deletes first; Silver full refresh deletes after.** With a Silver refresh, the new rows are produced by the refresh itself — deleting first risks a coverage gap if the refresh fails.
- **Never reset a Silver checkpoint to reprocess.** A reset keeps existing Silver rows and replays Bronze, duplicating Silver itself — use full refresh instead.
- **New `flow_name` + `startingVersion` = "fresh start from here, skip history."** Use it whenever the mapping is unchanged and you only need the stream running again without a replay (broken checkpoints, pipeline splits). It skips every Silver commit before `startingVersion` — if the old flow was behind, [backfill the gap](#backfilling-the-skipped-window) afterwards.
- **Gold vs. Silver change decides reset vs. refresh.** If Gold only needs columns Silver already has, a Gold checkpoint reset suffices; if Silver never extracted them, Silver must be full-refreshed.
- **Retention must outlast downtime.** A stream that falls behind a `VACUUM` (Delta) or a landing-zone lifecycle rule (raw files) can't catch up from what was deleted. Keep `delta.deletedFileRetentionDuration` on Bronze/Silver, and raw-file retention, longer than the longest a downstream flow could be stopped.

---

## What Identifies a Checkpoint

Every stream's checkpoint is keyed on a name derived from the preset. Change that name and the engine creates a **new** flow with an **empty** checkpoint, which replays its entire upstream.

| Layer | SDP flow name | SSS checkpoint path | Changes when you… |
|---|---|---|---|
| **Bronze** | `bronze_<flow key>` — the sanitized input path, or the input's pinned `flow_name` | `{checkpoints_location}/bronze-<flow key>` | edit an `autoloader.inputs` path, or add / remove / change its `flow_name` (a pinned input's path must still never change — see [Pinning](#pinning-bronze-flow-names-legacy-pipelines)) |
| **Silver** | the Silver table (`silver.transform[].name`) | `{checkpoints_location}/silver-<name>` | rename a Silver transform |
| **Gold** | `flow_name` (defaults to `name`) | `{checkpoints_location}/gold-<flow_name>` | change `flow_name`, or `name` when `flow_name` is unset |
| **All** | scoped to the pipeline ID | scoped to `checkpoints_location` | delete/recreate the pipeline, or point SSS at a new `checkpoints_location` |

*Sanitized* = runs of non-alphanumeric characters become `_`, then the last 64 characters are kept and edge `_` trimmed (`src/utils.py` `sanitize_string_for_flow_name`). The window is cut *before* edge `_` are trimmed, so even a trailing `/` can matter: when the path is near or over the window length, adding or dropping it shifts the window by one character and changes the name. Never tidy an input's path string — treat any change to it as a rename. Before 2026-07-16 the window was **20** characters, so older pipelines run under shorter names — see [Pinning Bronze Flow Names](#pinning-bronze-flow-names-legacy-pipelines).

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
  "statement": "DELETE FROM <catalog>.<schema>.<table> WHERE metadata.log_provider = '<source>' AND metadata.log_name = '<sourcetype>' AND metadata.log_version = '<source>@<sourcetype>:version@<version>'"
}
EOF

databricks api post /api/2.0/sql/statements --profile <env> --json @/tmp/delete_stale.json
```

If you must inline the JSON instead of using a file, escape each single quote in the SQL literal with the `'\''` idiom (close the shell quote, emit an escaped quote, reopen):

```bash
databricks api post /api/2.0/sql/statements --profile <env> --json '{
  "warehouse_id": "<warehouse-id>",
  "wait_timeout": "30s",
  "statement": "DELETE FROM <catalog>.<schema>.<table> WHERE metadata.log_provider = '\''<source>'\'' AND metadata.log_name = '\''<sourcetype>'\'' AND metadata.log_version = '\''<source>@<sourcetype>:version@<version>'\''"
}'
```

> **Windows (Git Bash, e.g. the VS Code terminal)**: Git Bash rewrites arguments that start with `/` into Windows paths, so `/api/2.0/sql/statements` reaches the CLI as `C:/Program Files/Git/api/2.0/sql/statements` and the call fails. Disable the conversion by prefixing the command:
>
> ```bash
> MSYS_NO_PATHCONV=1 databricks api post /api/2.0/sql/statements --profile <env> --json @delete_stale.json
> ```
>
> or set it once for every session with `echo 'export MSYS_NO_PATHCONV=1' >> ~/.bashrc` (then open a new terminal or run `source ~/.bashrc`). With conversion off, `/tmp/...` is not translated either, so write the request body to the current directory (`delete_stale.json`) instead of `/tmp/delete_stale.json`.

> **Note**: `databricks api post` returns HTTP 200 even when the SQL fails — check `status.state` in the response (`SUCCEEDED` / `FAILED`) and read `status.error.message` on failure; `result` carries `num_affected_rows` for a `DELETE`. The service principal needs `CAN_USE` on the warehouse plus `USE CATALOG` / `USE SCHEMA` / `MODIFY` on the target table — a missing `USE SCHEMA` grant can surface as `TABLE_OR_VIEW_NOT_FOUND` rather than a permission error.

**Checking the status of a statement:** if the `DELETE` runs longer than `wait_timeout` (max `50s`), the `post` returns early with `status.state` = `PENDING` or `RUNNING` and keeps executing on the warehouse (default `on_wait_timeout: CONTINUE`). Copy the `statement_id` from the response and poll it until the state is `SUCCEEDED`, `FAILED`, or `CANCELED`:

```bash
databricks api get /api/2.0/sql/statements/<statement_id> --profile <env>
```

The response has the same shape as the `post` response: `status.state`, `status.error.message` on failure, and `result` with `num_affected_rows` once it succeeds. To stop a long-running statement, run `databricks api post /api/2.0/sql/statements/<statement_id>/cancel --profile <env>`. In Git Bash on Windows, prefix both commands with `MSYS_NO_PATHCONV=1` as above.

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

> **Note**: The checkpoint path follows the pattern `{checkpoints_location}/gold-{flow_name}` (`flow_name` defaults to the gold `name`) as configured in the job parameters.

### Recovering a Broken Gold Flow Without Replay (`FAILED_READ_FILE.DBR_FILE_NOT_EXIST`)

If a Gold flow fails reading Silver with:

```
FAILED_READ_FILE.DBR_FILE_NOT_EXIST
```

the flow's checkpoint points at Silver data files that no longer exist. Common causes: `VACUUM` (including predictive-optimization auto-vacuum) removed them after the Gold flow fell behind longer than Silver's `delta.deletedFileRetentionDuration` (default 7 days), or Silver was full-refreshed / recreated without its Gold flows. `skipChangeCommits` does not help — it skips data-changing commits, not missing files. Confirm with `DESCRIBE HISTORY` on the Silver table (look for `VACUUM`, `CREATE OR REPLACE`, or full-refresh writes around the time Gold started failing).

The mapping has not changed, so a full replay (checkpoint reset + delete + `log_version` bump) is unnecessary. Instead, give the Gold flow a **fresh checkpoint that starts at Silver's current version** (steps 1–4), then **batch-backfill the Silver rows the broken flow never delivered** ([Backfilling the skipped window](#backfilling-the-skipped-window)):

1. **Find Silver's latest version** right before restarting:

   ```sql
   DESCRIBE HISTORY <catalog>.<silver_schema>.<silver_table> LIMIT 1;
   -- use the `version` from the latest (top) row
   ```

2. **Rename the Gold flow and set `startingVersion`** in the preset. The checkpoint is keyed on `flow_name` (in both SDP and SSS), so a new `flow_name` means a new, empty checkpoint — and `startingVersion` takes effect on it. `name` is unchanged, so the flow keeps writing to the **same** OCSF Gold table:

   ```yaml
   gold:
     - name: http_activity              # unchanged — same Gold sink table
       flow_name: http_activity_cp_v2   # new name → fresh checkpoint
       input: <silver_name>
       startingVersion: 1234            # Silver's latest version from step 1
       fields:
         # ... unchanged
   ```

3. **Deploy and run the pipeline.** No `reset_checkpoint_selection`, no `DELETE`, and **no `metadata.log_version` bump** — nothing is replayed, so nothing is duplicated, and the rows are produced by the same mapping as before.

4. **Verify** no duplicates landed:

   ```sql
   SELECT dsl_id, COUNT(*) AS c
   FROM <catalog>.<gold_schema>.<gold_table>
   WHERE metadata.log_provider = '<source>'
     AND metadata.log_name = '<sourcetype>'
     AND time >= '<restart_date>'
   GROUP BY dsl_id
   HAVING c > 1
   LIMIT 10;
   -- zero rows = no duplicates
   ```

> ⚠️ ***Gap, not duplicates.*** Every Silver row committed after the old flow's last successful batch but before `startingVersion` is skipped — for a flow that was broken for days or weeks, that is everything Silver wrote during the outage. Silver still holds those rows (Bronze and Silver counts will match); only Gold is short.
>
> **Why — `startingVersion` is not time travel.** A *batch* read `VERSION AS OF 1234` returns the full table snapshot at that version, history included. A *streaming* read with `startingVersion: 1234` returns only the rows **added by commit 1234 and later** — the change feed from that point, not a snapshot. That is deliberate (it is what prevents the replay duplicates), but it means nothing committed before 1234 ever reaches the new flow.
>
> **Why an earlier `startingVersion` usually can't close it.** It only works if the data files of the skipped commits still exist. After a `VACUUM` they usually don't: `OPTIMIZE` rewrote those rows into compacted files (an `OPTIMIZE` commit is `dataChange = false`, so streams never read it), then `VACUUM` deleted the originals — the same deletion that broke the old flow. The rows now live only in the current snapshot, which only a **batch** read can reach.

#### Backfilling the skipped window

5. **Confirm and locate the gap.** Compare Silver and Gold by day; the missing rows should cluster in the outage window, ending at the restart:

   ```sql
   WITH s AS (
     SELECT date(time) AS d, COUNT(*) AS silver_rows
     FROM <catalog>.<silver_schema>.<silver_table>
     GROUP BY 1
   ),
   g AS (
     SELECT date(time) AS d, COUNT(*) AS gold_rows
     FROM <catalog>.<gold_schema>.<gold_table>
     WHERE metadata.log_provider = '<source>'
       AND metadata.log_name = '<sourcetype>'
     GROUP BY 1
   )
   SELECT s.d, silver_rows, coalesce(gold_rows, 0) AS gold_rows,
          silver_rows - coalesce(gold_rows, 0) AS missing
   FROM s LEFT JOIN g USING (d)
   WHERE silver_rows <> coalesce(gold_rows, 0)
   ORDER BY s.d;
   ```

   Counts are only directly comparable for a 1:1 Gold entry. A Gold `filter:` / `postFilter:` legitimately drops rows, `explode:` multiplies them, and a Silver table feeding several Gold entries splits them across tables — account for those before reading a difference as a gap. A shortfall spread evenly across *all* days points to one of these, not to the restart.

6. **Backfill with a batch read + `dsl_id` anti-join.** In a notebook, batch-read the current Silver snapshot over the gap window, apply the **same** Gold mapping the stream uses, drop every `dsl_id` already in Gold, and append the rest. The Gold table is a plain Delta table (the pipeline writes it through a sink), so a batch append is safe alongside the running flow:

   ```python
   import sys, yaml
   sys.path.append("<path to sailfish>/src")
   from dsl import generate_field_exprs

   preset  = yaml.safe_load(open("<path to preset.yaml>"))
   tr_conf = next(g for g in preset["gold"] if g.get("flow_name", g["name"]) == "<new flow_name>")
   silver  = "<catalog>.<silver_schema>.<silver_table>"
   gold    = "<catalog>.<gold_schema>.<gold_table>"

   # Batch read of the current snapshot — includes the OPTIMIZE-compacted files.
   # Keep the window generous on both sides; the anti-join below removes any overlap.
   src = (spark.read.table(silver)
          .filter("time >= '<gap_start minus a margin>' AND time < '<restart plus a margin>'"))
   if "filter" in tr_conf:
       src = src.filter(tr_conf["filter"])
   # If the Gold entry uses `explode:`, apply the same explode step as make_gold_table (src/dsl.py) here.

   out = src.selectExpr("dsl_id", *generate_field_exprs(tr_conf["fields"]))
   if "postFilter" in tr_conf:
       out = out.filter(tr_conf["postFilter"])

   existing = (spark.read.table(gold)
               .filter("metadata.log_provider = '<source>' AND metadata.log_name = '<sourcetype>'")
               .select("dsl_id"))
   missing = out.join(existing, "dsl_id", "left_anti")

   print(missing.count())   # should match the shortfall from step 5 — check before writing
   missing.write.mode("append").saveAsTable(gold)
   ```

   - `dsl_id` is stable per event, so the anti-join makes the window boundaries forgiving and the backfill **safe to re-run** — a second run finds nothing missing.
   - Use the **new** Gold entry's `fields` — the mapping is unchanged, so the backfilled rows match what the stream produces (same `metadata.log_version`, no bump needed).
   - Repeat per Gold entry that reads the affected Silver table, then re-run the step 4 duplicate check and the step 5 comparison across the full window — both should come back empty.

> **Alternative — full replay.** Instead of steps 5–6, give the Gold entry a new `flow_name` **without** `startingVersion` (it then streams Silver's full snapshot first), after bumping `metadata.log_version` and deleting this source's old-version Gold rows — the [Workflow Summary](#workflow-summary) pattern. No notebook code, but it rewrites the source's entire Gold history instead of just the gap, and Gold is incomplete for that source until the replay catches up. Prefer the backfill for large tables.

> **Notes**:
> - In SDP the pipeline graph shows the new flow name (e.g. `http_activity_cp_v2`) — expected. The old flow disappears from the graph and its orphaned checkpoint is harmless.
> - Repeat for **every** Gold entry reading the affected Silver table — each has its own checkpoint.
> - `startingVersion` is ignored once the checkpoint exists, so leaving it in the YAML is harmless during normal runs — but a later checkpoint reset would restart from this version, not from Silver version 0. Remove it once the flow is healthy if that matters.
> - To prevent recurrence, keep Gold running well within Silver's file-retention window, never full-refresh Silver without its Gold flows, and/or raise `delta.deletedFileRetentionDuration` / `delta.logRetentionDuration` on Silver. The cheapest safeguard is a **failure notification** on the pipeline/job: a Gold flow fixed while its files are still retained restarts from its existing checkpoint with no gap and none of the steps above.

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

> **Scope the refresh to Silver only** (not Bronze) unless you specifically need to re-ingest source files. A Silver-only full refresh does **not** re-ingest Bronze — Bronze keeps its Auto Loader checkpoint and is untouched. Silver simply re-reads Bronze's existing Delta rows (a table-to-table read, not source ingestion) and rebuilds with the new columns. Only refresh Bronze if the raw source itself must be re-read — and only while the raw files are still in the landing zone: a Bronze full refresh truncates Bronze and re-ingests from the files, so anything a lifecycle rule has already expired is **permanently lost**. Confirm the oldest landing-zone file covers the history you need first.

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

## Other Scenarios

### Changing Bronze Input Paths

The Bronze flow and checkpoint are keyed on the input path ([What Identifies a Checkpoint](#what-identifies-a-checkpoint)). Editing a running input's path creates a **new** Auto Loader stream that treats every file under it as new — re-ingesting the full prefix into Bronze, then Silver and Gold, as duplicates.

- **Adding a location** (new region, account, or bucket): add it as a **new** entry in `autoloader.inputs` and leave the existing ones untouched. It backfills that location's files, which is usually what you want.
- **Replacing a location whose files were already ingested** (e.g. a bucket migration that copied the history): add the new path with backfill disabled, then remove the old path once the new one is flowing:

  ```yaml
  autoloader:
    inputs:
      - /Volumes/sailfish/landing/raw/aws/cloudtrail/          # existing — remove after cut-over
      - path: s3://new-bucket/aws/cloudtrail/
        options:
          cloudFiles.includeExistingFiles: "false"             # only files arriving after first start
  ```

  `includeExistingFiles` is evaluated only on the new stream's **first** start: files already under the path at that moment are skipped, and everything arriving afterwards is ingested. So finish copying history into the new location **before** that first start (copies landing later are re-ingested as duplicates), and keep the old path in place until the source has fully switched delivery — then remove it.

### Pinning Bronze Flow Names (Legacy Pipelines)

On 2026-07-16 the bronze flow-name derivation widened from the last **20** to the last **64** sanitized characters of the input path (to stop partitioned feeds like `feed1/category=X` and `feed2/category=X` colliding). A pipeline deployed before that runs under the 20-char names. Redeploying it with the current engine **renames every input whose sanitized path is longer than 20 characters** — each gets an empty checkpoint and re-ingests its entire source, duplicating Bronze, Silver and Gold.

To prevent it, pin each input to the name it runs under today with `flow_name` — the SDP flow name from the event log. The event log shows it qualified (`<catalog>.<schema>.bronze_...`); either that or the bare `bronze_...` works:

```yaml
autoloader:
  inputs:
    - s3://acme-logs/short/                                    # same name either way — no pin needed
    - path: s3://acme-security-logs/prod/feed1/category=Firewall/
      flow_name: bronze_1_category_firewall                    # the legacy name it runs under today
    - path: s3://acme-security-logs/prod/feed2/category=Firewall/
      options:
        pathGlobFilter: "*.json"
      flow_name: bronze_2_category_firewall
```

**Flow names are case-insensitive, so pin the lowercase spelling.** The engine derives mixed-case names from the path (`feed-AbCdEf123` becomes `..._feed_AbCdEf123`), but SDP lowercases flow names, so the event log only ever shows lowercase (`..._feed_abcdef123`). On SDP both spellings are the same flow and the same checkpoint. Copy the name from the event log as-is (lowercase). `vault/bronze_flow_names.py` compares names case-insensitively and writes lowercase pins. For the same reason, two inputs whose names differ only in case collide, and the engine and validator reject them.

**SDP: Silver and Gold need nothing.** Their flows are keyed on the Silver table name and the Gold `flow_name` (or `name`) as written, which the window change never touched; they only duplicated because Bronze did. Pin Bronze and they carry on from their existing checkpoints.

**Only Bronze inputs take a `flow_name` pin, and nothing else needs one.** Silver tables and Gold flow names never go through the sanitizer. Quarantine flows (`quarantine_<silver transform name>`) do, but they arrived in #26 (2026-11-23), after the 64-char change (2026-07-16), so no quarantine flow has ever run under a 20-char name.

> **SDP only — this procedure does not protect SSS pipelines.** SSS also names its Silver and Gold checkpoint folders with the sanitizer (`silver-<name>`, `gold-<flow_name>`), so any transform or gold name longer than 20 characters moved too, and a legacy SSS pipeline would still replay Silver and Gold with every Bronze input pinned. `vault/bronze_flow_names.py` checks Bronze only. A bronze `flow_name` does set the SSS bronze folder (`bronze-<flow_name minus "bronze_">`), but SSS Silver/Gold pinning isn't supported.

`flow_name` pins one stream, so it's only allowed on an entry whose `path` is a single string — split a `path:` list into one entry per path. **A pinned input's path must never change**: the pin keeps the old checkpoint, but that checkpoint's file history is for the old path, so every file under a new path counts as new and re-ingests (and in file-notification mode the change is unsupported). To move a location, follow [Changing Bronze Input Paths](#changing-bronze-input-paths) instead.

**Procedure (per pipeline that has NOT yet run the new engine):**

1. Get the live bronze flow names (SQL editor or Statement Execution API) and save the output. The bundle template publishes the event log to `<bronze_catalog>.<bronze_database>.<source>_<source_type>_event_log`; for a pipeline without a published event log, use `event_log('<pipeline_id>')` in its place:

   ```sql
   -- bronze flows of the MOST RECENT update that ran bronze — not all history: a pipeline that
   -- already re-ingested has both its old and new names in the log, and the old ones would
   -- make legacy pins look safe
   SELECT DISTINCT origin.flow_name FROM <event_log_table>
   WHERE event_type = 'flow_progress' AND origin.flow_name LIKE '%bronze\_%'
     AND origin.update_id = (SELECT origin.update_id FROM <event_log_table>
                             WHERE event_type = 'flow_progress' AND origin.flow_name LIKE '%bronze\_%'
                             ORDER BY timestamp DESC LIMIT 1)
   ORDER BY 1
   ```

2. Generate the pinned `inputs:` block and paste it into the preset. With `--live` it pins only inputs whose legacy name is live and whose current name isn't, so genuinely new inputs are left alone; it splits `path:` lists where needed. The YAML goes to stdout and the report to stderr:

   ```bash
   python3 vault/bronze_flow_names.py <preset.yaml> --live live_flows.csv --pin-legacy > pins.yaml
   ```

3. Verify against the live names — **it must end with `✓ every bronze flow resumes an existing checkpoint`** (exit 0). Anything marked `✗ NEW` would re-ingest from scratch; the hint says whether the pin is missing or mistyped:

   ```bash
   python3 vault/bronze_flow_names.py <preset.yaml> --live live_flows.csv
   ```

   Adding a genuinely new input in the same deploy? Pass `--allow-new`; the run then ends with `⚠ N NEW flow(s) will ingest from scratch` instead of `✓` — read each `+ NEW` line to make sure it's intentional.

4. Ship the pins **in the same deploy** as the engine update. A single update run without them starts the replay.

5. **Restart the pipeline, then re-verify against the new update.** `databricks bundle deploy` uploads the new engine and preset but does not restart an update that is already running. On a continuous pipeline the deploy reports no resources changed, and the old code keeps running until you restart it. Stop the pipeline and start it again (a triggered pipeline picks up the new files on its next run). Once the new update has run its bronze flows, re-run the step 1 query **against that new update**, not the one from before the deploy, and check again. Checking the pre-deploy update would show the legacy names the old code was already using, so it would look like the pins worked before the new code had run at all:

   ```bash
   python3 vault/bronze_flow_names.py <preset.yaml> --live live_flows_after.csv
   ```

   It must still end with `✓ every bronze flow resumes an existing checkpoint`. Bronze, Silver and Gold row counts should match their pre-deploy values plus only newly arrived files.

> **Do not pin pipelines that already re-ingested.** They now run on the new 64-char names; their legacy checkpoints are stale. Pinning back would resume those old checkpoints and re-ingest everything since the redeploy — a second round of duplicates. Those pipelines need a dedup cleanup instead. `--live` protects you here too, as long as the live names come from the latest update (the step 1 query): they will be the new names, and a legacy pin shows up as `✗ NEW`. If the live list somehow holds both an input's legacy and current names, a legacy pin fails as stale.

The engine and `vault/validate_preset.py` reject an unknown key in an input mapping (so a misspelled `flowName:` fails instead of silently re-ingesting), a blank or malformed `flow_name`, a `flow_name` nested under `options:`, and two inputs that resolve to the same flow name — pinned or derived, compared case-insensitively.

> **Upgrade note.** Input mappings used to ignore unknown keys silently; they now fail at pipeline start (`autoloader.inputs entry has unknown key(s) [...]`). Only `path`, `options` and `flow_name` are allowed. Before deploying the new engine, run `python3 vault/validate_preset.py <preset.yaml>` on every customer preset (`pipelines/customers/` isn't checked in, so CI doesn't see them) and remove any extra keys.

### Resetting a Single Bronze Input (Raw → Bronze)

Use this when **one** `autoloader.inputs` path is stuck and the others are healthy — for example a corrupt S3 feed, large `.gz` files exhausting executor memory (gzip can't be split, so each file is read by a single task), or a micro-batch that keeps failing (OOM, bad file). If **several** inputs are stuck, repeat steps 2–3 for each path and list every flow in one `reset_checkpoint_selection` (step 6). This is a different procedure from the Gold replay and the Silver full refresh: it resets one Auto Loader source, and `modifiedAfter` makes the restarted stream pick up **only files newer than what Bronze already has**, so nothing is re-ingested and nothing downstream needs deleting.

**Why a reset, not just new limits:** a micro-batch's file list is written to the checkpoint when the batch is *planned*. If it fails, every retry re-runs the same planned batch — `cloudFiles.maxFilesPerTrigger` / `maxBytesPerTrigger` (and `modifiedAfter`) only apply to batches planned **after** the change. If the batch can't be made to succeed, resetting that flow's checkpoint is the only way to drop it.

Each input is its own flow and checkpoint (`bronze_<flow key>` — the sanitized input path, or its pinned `flow_name`; see [What Identifies a Checkpoint](#what-identifies-a-checkpoint)), so resetting one leaves the other inputs running from their own checkpoints — they skip and replay nothing.

**1. Pause the pipeline.** Stop any running update (`databricks pipelines stop <pipeline-id>`) and pause its schedule, so no update starts mid-procedure.

**2. Find the cutoff** — the newest file Bronze already ingested from that path, plus the latest `processed_time` as a backup marker (rows written after it came from the restarted stream). Filter on the input path being reset only, so another feed's files can't move the max:

```sql
SET TIME ZONE 'UTC';

SELECT
  max(_metadata.file_modification_time)                                                        AS max_file_mod_time,
  date_format(max(_metadata.file_modification_time), 'yyyy-MM-dd HH:mm:ss.SSSSSS') || ' UTC+0' AS modifiedAfter_value,
  max(processed_time)                                                                          AS max_processed_time
FROM <catalog>.<bronze_schema>.<bronze_table>
WHERE _metadata.file_path LIKE '<input path>%';
```

If your preset tags each feed with its own column (e.g. a feed ID added in `preTransform` or a lookup), filter on that instead of the path.

`modifiedAfter` is strictly "after", so files at exactly the cutoff (already ingested) are not re-read. Optionally confirm no **un-ingested** files are older than the cutoff (they would be skipped) — `binaryFile` lists files without reading their content:

```sql
SELECT count(*) AS would_be_skipped
FROM read_files('<input path>', format => 'binaryFile') f
LEFT ANTI JOIN (SELECT DISTINCT _metadata.file_path AS path FROM <catalog>.<bronze_schema>.<bronze_table>) b
  ON f.path = b.path
WHERE f.modificationTime <= '<max_file_mod_time>';
```

If it's non-zero, either accept skipping those files or move the cutoff earlier and delete the re-ingested overlap afterwards (rows with `processed_time` after `max_processed_time` whose `dsl_id` already existed). Make sure `f.path` and `_metadata.file_path` use the same form (`s3://…`), or the anti-join matches nothing.

**3. Set `modifiedAfter` on that input only** — rewrite its entry as a `path` + `options` mapping with the **exact same path string** — and keep its `flow_name` if it has one (any change to the path, or dropping the pin, changes the flow name and creates a new flow). Never put `modifiedAfter` in the global `autoloader.options`, or it applies to every input:

```yaml
autoloader:
  options:                                    # global — all inputs
    cloudFiles.useManagedFileEvents: "true"
  inputs:
    - s3://<bucket>/<healthy-feed>/           # unchanged
    - path: s3://<bucket>/<feed-to-reset>/    # same path string as before
      options:
        modifiedAfter: "<modifiedAfter_value>"     # ISO-8601 also works: "YYYY-MM-DDTHH:MM:SS.000Z" (UTC)
        cloudFiles.maxFilesPerTrigger: "100"       # optional: smaller batches for the restart
        cloudFiles.maxBytesPerTrigger: "1g"
```

Leave `modifiedAfter` in place afterwards — it only filters out files that are already ingested.

**4. Continuous pipelines: switch to triggered.** `reset_checkpoint_selection` is not supported in continuous mode ("refresh selection is not supported for the continuous mode"). Set `continuous: false` in the bundle's `resources/sdp.yml` for the target.

**5. Deploy the bundle** (`databricks bundle deploy -t <target>`) so `modifiedAfter` (and the mode change) is in place **before** the reset. If the flow restarts with an empty checkpoint and no cutoff, it re-ingests the whole path.

**6. Reset that one flow and start the update** — one command does both. Get the fully qualified flow name from the SDP UI (**Performance** tab → the `Auto Loader` data source for that input) or the event log (`SELECT DISTINCT origin.flow_name FROM <event_log_table> WHERE origin.flow_name LIKE '%bronze_%'`):

```bash
databricks pipelines start-update <pipeline-id> --profile <env> --json '{
  "reset_checkpoint_selection": ["<catalog>.<schema>.bronze_<flow key>"]
}'
```

For several inputs, list each flow: `["<catalog>.<schema>.bronze_<path_a>", "<catalog>.<schema>.bronze_<path_b>"]`. The name must be fully qualified (`catalog.schema.flow_name`) — a bare name fails with `IllegalArgumentException`. Unselected flows run as a normal update from their own checkpoints. If an earlier update failed during initialization (e.g. a preset YAML error), include the reset again — it may not have been applied.

**7. Watch the flow catch up** — in the event log, that flow's `flow_progress` should show completed batches within the new limits. A triggered update stops on its own once all flows are caught up; stopping it earlier is also safe (committed batches stay committed).

**8. Restore and resume** — switch back to `continuous: true` if you changed it, deploy, start the pipeline, and unpause the schedule.

**SSS:** the same idea without the API. Stop the job, set `modifiedAfter` on the input (step 3), delete only that input's checkpoint folder `{checkpoints_location}/bronze-<flow key>` (the pinned `flow_name` minus `bronze_` if the input has one, else the sanitized path), and restart the job. Steps 2 and 7 apply unchanged.

### Adding Gold Entries or Silver Transforms

A **new** Gold entry (e.g. mapping an existing Silver to an additional OCSF class) or a **new** Silver transform is a new flow with an empty checkpoint. It backfills its upstream's full history into its **new** target — no duplicates, because nothing was there before. This is normally the desired behavior.

To start a new Gold entry at "now" instead (e.g. the history isn't needed, or is very large), set `startingVersion` on it before its first run ([Prevention: `startingVersion`](#prevention-startingversion-on-the-gold-read)). Silver transforms have no equivalent option.

> ⚠️ A new Gold entry that writes an OCSF table **another flow already feeds with the same events** (e.g. re-adding a mapping under a new `flow_name`) does duplicate — that is the [accidental rename](#what-identifies-a-checkpoint) case, not this one.

### Turning On Bronze to Silver Dedup

Bronze to Silver [`dedup`](deduplication.md) adds a stateful operator to the Bronze → Silver stream, and Spark doesn't support adding, removing or changing stateful operators on an existing checkpoint (the restarted query may fail, or run without the state it expects). A new preset or new Silver transform needs nothing. For a **running** Silver transform, adding `dedup`, removing it or changing its `key` is a [Silver change — fix history](#reprocessing-after-silver-schema-changes-full-refresh):

1. Bump `metadata.log_version` and add (or change) `dedup` in the same deploy. Stop the pipeline (or pause its schedule) first, so the full refresh is the first update to run the new preset: Gold rows written in between would carry the new version and survive step 3's delete.
2. **Full refresh the Silver table only.** It cascades to Gold. Don't use `reset_checkpoint_selection` on Silver: it keeps the existing Silver rows and replays Bronze on top of them.
   **SSS:** there's no full-refresh action. Stop the job, `TRUNCATE TABLE` the Silver table (not `DROP`: Gold's checkpoint is tied to the table), delete its checkpoint folder `{checkpoints_location}/silver-<name>` (the transform name with each run of non-alphanumerics replaced by `_`, last 64 characters: the job's streaming query name shows it), and run the job. Deleting only the checkpoint replays Bronze on top of the existing Silver rows.
3. **Validate**, then delete the old `log_version` from Gold. A row dropped by mistake leaves no error, so check that every key that passes the transform's `filter` in Bronze is in Silver (Silver keeps the key's columns with `preserve: true`), and that the rows without a key all made it:

   ```sql
   SELECT
     (SELECT count(DISTINCT <dedup key>) FROM <bronze_table> WHERE <silver filter>) AS bronze_keys,
     (SELECT count(DISTINCT <dedup key>) FROM <silver_table>)                       AS silver_keys,
     (SELECT count_if(coalesce(CAST(<dedup key> AS STRING), '') = '') FROM <bronze_table> WHERE <silver filter>) AS bronze_no_key,
     (SELECT count_if(coalesce(CAST(<dedup key> AS STRING), '') = '') FROM <silver_table>)                       AS silver_no_key;
   -- both pairs must match (less any rows a postFilter removes): otherwise keep the old version and investigate
   ```

The refresh replays Bronze through the new state in ingest order (the engine reads Bronze with `withEventTimeOrder` when `dedup` is set), so redeliveries already sitting in Bronze are de-duplicated too, as long as each copy's `processed_time` is within `within` of the first. Until the replay has moved through about 2× `within` of ingest time it forgets nothing, so a history Bronze ingested in one burst holds all of its keys in state at once.

### Gold Table Recreated by the DDL Notebook

`notebooks/ddl/create_ocsf_tables.py` uses `CREATE OR REPLACE` — re-running it empties the Gold tables. The Gold flows' checkpoints still point at Silver's latest version, so they keep appending **new** rows but never restore history.

To repopulate, reset the checkpoint of **every** flow that writes the recreated table — across **all** pipelines that feed it (e.g. every source mapped to `network_activity`):

```bash
databricks pipelines start-update --profile <env> <pipeline-id> \
  --json '{"reset_checkpoint_selection": ["<catalog>.<gold_schema>.<gold_table>"]}'
```

No `DELETE` and no `log_version` bump — the table is empty, so the replay can't duplicate. History comes back only as far as each Silver table retains it.

> **Verify in your workspace:** confirm the Gold flows keep writing to the replaced table (rather than failing) after the DDL re-run, and that the reset replays from Silver version 0. Prefer `notebooks/ddl/extend_ocsf_tables.py` (non-destructive `ALTER TABLE`) for schema changes so this never comes up.

### Pipeline Deleted or Recreated

Checkpoints are scoped to the pipeline. A new pipeline — from `databricks bundle destroy` + `deploy`, or from **renaming the pipeline's resource key** in the bundle (which deploys a new pipeline and removes the old) — starts with **no** checkpoints:

- Deleting a pipeline also removes the streaming tables it owns (Bronze and Silver). The new pipeline re-ingests the landing zone from scratch.
- Gold tables are sinks and **survive** — so the rebuild re-appends the full history on top of the existing Gold rows.

**Avoid it:** treat the bundle's pipeline resource key as permanent once a pipeline has data; change display names instead. To move tables between pipelines without a rebuild, use [Moving Tables Between Pipelines](#moving-tables-between-pipelines).

**If it's unavoidable**, treat it like a full reprocess:

1. **Bump** `metadata.log_version` in the preset before redeploying.
2. **Deploy and run** the new pipeline; let it rebuild from the landing zone.
3. **Validate** the new-version Gold rows.
4. **Delete** the old-version Gold rows ([Deleting Stale Records](#post-checkpoint-reset-deleting-stale-records-from-gold-tables)).

> ⚠️ The rebuild only recovers what's still in the landing zone. If lifecycle rules expired older raw files, those events now exist **only** in the old-version Gold rows — scope the step-4 `DELETE` by `time` to the window the rebuild actually covered, or keep the old version.

> **Verify in your workspace:** table-removal behavior on pipeline deletion depends on the pipeline's publishing mode and settings — check before relying on it either way.

### Broken Bronze → Silver Stream

The same `FAILED_READ_FILE.DBR_FILE_NOT_EXIST` can hit the **Silver** flow when Bronze files were vacuumed or Bronze was refreshed without Silver. The [Gold recovery](#recovering-a-broken-gold-flow-without-replay-failed_read_filedbr_file_not_exist) doesn't apply: Silver flows are named after their table, and the Silver read has no `startingVersion` option.

Recover with a **Silver full refresh**, following [Reprocessing After Silver Schema Changes](#reprocessing-after-silver-schema-changes-full-refresh) as-is (bump `log_version`, full refresh Silver only, validate, then delete the old-version Gold rows). The mapping hasn't changed, but the version bump is still what makes the Gold duplicates from the cascade deletable.
