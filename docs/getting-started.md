# Sailfish — Getting Started

**Goal:** deploy your first Sailfish pipeline end-to-end and see raw logs land in an
OCSF gold table — in about 15 minutes, using **sample data already in this repo** (no
external log source required).

This walkthrough uses the **Okta System Log** example (`okta/system_log`), which normalizes
Okta events into the OCSF `authentication`, `account_change`, and `group_management` gold
tables. The same five steps work for any of the bundled examples
(`cloudflare/gateway_dns`, `cisco/ios`, `aws/vpc_flowlogs`, `zeek/conn`, `github/audit_logs`) —
just swap the source/source_type.

## Contents

- [Pre-flight checklist](#pre-flight-checklist)
- [Step 1 — Create the OCSF gold tables (one-time per catalog)](#step-1--create-the-ocsf-gold-tables-one-time-per-catalog)
- [Step 2 — Land the sample logs in a Volume](#step-2--land-the-sample-logs-in-a-volume)
- [Step 3 — Point the preset at your Volume](#step-3--point-the-preset-at-your-volume)
- [Step 4 — Deploy and run the pipeline](#step-4--deploy-and-run-the-pipeline)
- [Step 5 — Confirm it worked](#step-5--confirm-it-worked)
- [Next: onboard your own source](#next-onboard-your-own-source)
- [Troubleshooting](#troubleshooting)

---

## Pre-flight checklist

Confirm all of these before you start — they are the things that most often trip up a first deploy:

- [ ] **Databricks CLI v1.12+** — `databricks --version`. ([install](https://docs.databricks.com/dev-tools/cli/install.html))
- [ ] **An auth profile** — `databricks auth profiles`. If none, run
      `databricks auth login --host <workspace-url> --profile <profile>`. This guide refers to it as `<profile>`.
- [ ] **A Unity Catalog catalog you can create schemas/volumes/tables in.** This guide uses
      `sailfish` — substitute your own everywhere below if different.
- [ ] **This repo reachable from your machine** (you'll deploy with the local CLI; DABs syncs
      `src/` and the preset to the workspace for you). Deploying from a workspace terminal works too.
- [ ] **A SQL warehouse** to run the verification query at the end (any size).

---

## Step 1 — Create the OCSF gold tables (one-time per catalog)

Gold tables are **not** created automatically. Run the DDL notebook once per catalog.

1. Open `notebooks/ddl/create_ocsf_tables.py` in your workspace.
2. It defaults to catalog `sailfish`, gold schema `ocsf` (see the `catalog_name` / `gold_database`
   cell near the top). Edit those if you're using a different catalog.
3. Set the safety widgets: `confirm_recreate_tables = YES` and `confirm_catalog_name = sailfish`
   (must match `catalog_name`).
4. Run all. You now have the 26 OCSF gold tables in `sailfish.ocsf` (25 event classes plus `base_event`, a catch-all for data with no OCSF class).

> ⚠️ This notebook **drops and recreates** the tables — only run it against a catalog where that's safe.

---

## Step 2 — Land the sample logs in a Volume

Create the landing Volume for the raw Okta sample (and the schema its bronze/silver tables
will use in Step 4), then upload the file shipped in this repo. Run the SQL in a notebook
or the SQL editor:

```sql
-- landing area for raw files: a `raw` Volume in a landing schema,
-- holding <source>/<sourcetype>/ folders
CREATE SCHEMA IF NOT EXISTS sailfish.landing;
CREATE VOLUME IF NOT EXISTS sailfish.landing.raw;

-- schema for this source's bronze/silver tables (Step 4)
CREATE SCHEMA IF NOT EXISTS sailfish.okta;
```

Upload the bundled sample (`raw_logs/okta/system_log/sample.json`) from the repo root:

```bash
databricks fs cp raw_logs/okta/system_log/sample.json \
  dbfs:/Volumes/sailfish/landing/raw/okta/system_log/sample.json --profile <profile>
```

---

## Step 3 — Point the preset at your Volume

The preset ships with a placeholder input path. Edit `pipelines/examples/okta/system_log/preset.yaml`
and set the Auto Loader input to the Volume folder from Step 2:

```yaml
autoloader:
  inputs:
    - /Volumes/sailfish/landing/raw/okta/system_log/   # where you uploaded sample.json
  format: json
```

---

## Step 4 — Deploy and run the pipeline

```bash
cd bundles/examples/okta/system_log

databricks bundle validate -t dev --profile <profile>

# The dev target isolates schemas per-user by default; pin them to the catalog/schema
# where you created the gold tables so everything lines up:
databricks bundle deploy -t dev --profile <profile> \
  --var="bronze_catalog=sailfish,silver_catalog=sailfish,gold_catalog=sailfish,bronze_database=okta,silver_database=okta,gold_database=ocsf"

databricks bundle run okta_system_log_sdp -t dev --profile <profile>
```

`bundle run` triggers one pipeline update (the sample is small and finishes quickly). Watch the
run in the CLI output or open the pipeline from the link it prints.

> **No local CLI?** Sync the repo to your workspace (Repos or Workspace Files), open a
> workspace terminal in the bundle folder, and run the same three `databricks bundle` commands there.

---

## Step 5 — Confirm it worked

Query the gold table (SQL editor / notebook on your warehouse):

```sql
SELECT time, activity_name, actor.user.name AS user, src_endpoint.ip AS src_ip, status
FROM sailfish.ocsf.authentication
ORDER BY time DESC
LIMIT 20;
```

You should see the sample Okta events, normalized into OCSF. Then explore further:

- Open the **OCSF Overview** dashboard to see row counts and freshness across all 26 tables. Deploy it
  (with the other OCSF dashboards) from [`bundles/dashboards/`](../bundles/dashboards/databricks.yml), which
  points its queries at your gold catalog and schema; see [Dashboards](../bundles/README.md#dashboards).
  If you import `notebooks/sql_dashboards/ocsf_overview.lvdash.json` by hand instead, set each dataset's
  catalog and schema to your gold location (e.g. `sailfish.ocsf`) in the dashboard editor.
- Ask **Genie** natural-language questions over the gold schema (`notebooks/genie/`).

---

## Next: onboard your own source

Once the example works, point Sailfish at your own logs. Read the
[Best Practices guide](best-practices.md) first — its onboarding checklist covers landing-zone
layout, delivery-method detection, and naming, which are much cheaper to get right before the first run.

1. **Generate a preset** — run `notebooks/agent/preset_agent.py` against your raw files or a
   bronze/silver table; it drafts the `preset.yaml`. (Set `input_layer` to what you have:
   `raw` files, a `bronze` landing table, or a parsed `silver` table.)
2. **Iterate** — refine the parsing/mapping interactively in `notebooks/explorer/preset_explorer.py`.
3. **Deploy** — copy a bundle from `bundles/templates/`, set `source`/`source_type`, and repeat
   Steps 2–4 above.

> **Editing a preset that has already run?** Re-deploying applies the change to **new data only** —
> existing bronze/silver/gold rows are not reprocessed. To fix history, or before renaming an input
> path or `flow_name`, check the [checkpoint decision table](sailfish_features/checkpoint-management.md#choosing-a-checkpoint--reprocessing-approach).

See [`bundles/README.md`](../bundles/README.md) for the full bundle reference,
[`docs/sailfish_features/architecture.md`](sailfish_features/architecture.md) for how the
layers fit together, and [`checkpoint-management.md`](sailfish_features/checkpoint-management.md)
for resets and reprocessing.

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `TABLE_OR_VIEW_NOT_FOUND` on a gold table | Run Step 1 (DDL) — and make sure `gold_catalog`/`gold_database` in Step 4 match where you created the tables. |
| Pipeline runs but the gold table is empty | Check the preset's Auto Loader `inputs` path (Step 3) matches where you uploaded the sample (Step 2), and that the pipeline update succeeded. |
| `PERMISSION_DENIED` | You need create/write on the catalog + schema. Ask your UC admin, or use a catalog you own. |
| Bundle deploy can't reach Terraform registry | These bundles use `engine: direct` (no Terraform); ensure your CLI is v1.12+. |
| Changed the preset and re-ran, but existing gold rows didn't change | Expected — changes apply to new data only. To reprocess history, follow the [checkpoint decision table](sailfish_features/checkpoint-management.md#choosing-a-checkpoint--reprocessing-approach). |
| Re-ran Step 1 and the gold table is now empty | The DDL notebook recreates the tables; the pipeline's checkpoints don't replay. See [Gold Table Recreated](sailfish_features/checkpoint-management.md#gold-table-recreated-by-the-ddl-notebook). |
| Duplicate gold rows after editing the input path or `flow_name` | Renaming creates a new checkpoint that replays history. See [What Identifies a Checkpoint](sailfish_features/checkpoint-management.md#what-identifies-a-checkpoint) and [Cleanup](sailfish_features/checkpoint-management.md#cleanup-if-duplicates-already-landed). |
| `FAILED_READ_FILE.DBR_FILE_NOT_EXIST` | A flow fell behind a `VACUUM` or an upstream refresh. See [Recovering a Broken Gold Flow](sailfish_features/checkpoint-management.md#recovering-a-broken-gold-flow-without-replay-failed_read_filedbr_file_not_exist). |
