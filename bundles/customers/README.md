# Customer Bundles

This folder is the home for **customer-private** Databricks Asset Bundles.
Anything you add to a subdirectory under here is **gitignored** — it will not
be staged, committed, or pushed to the public `sailfish` repo.

## Layout

Mirrors `bundles/examples/`:

```
bundles/customers/<source>/<source_type>/
  databricks.yml
  resources/
    sdp.yml
    sss.yml
    db.yml      ← optional: creates the bronze/silver vendor schema
```

## How to start a new customer bundle

1. Pick the closest matching example from `bundles/examples/<source>/<source_type>/`
2. Copy the entire bundle directory to `bundles/customers/<source>/<source_type>/`
3. In the new `databricks.yml`:
   - Change the `collection` variable default from `examples` → `customers`
     (the matching preset lives at `pipelines/customers/<source>/<source_type>/preset.yaml`)
   - Update `bundle.name` if you want it to differ from the example
   - Update `bronze_database` / `silver_database` defaults to match the customer's catalog scheme
   - If `bronze_catalog` is set to a real catalog (not left blank), you can uncomment `resources/db.yml` in the `include` block so the bundle creates the vendor schema on deploy instead of running `CREATE DATABASE IF NOT EXISTS` manually
4. The corresponding preset must live at `pipelines/customers/<source>/<source_type>/preset.yaml`
   — see [pipelines/customers/README.md](../../pipelines/customers/README.md) for that side

## Why this folder exists

Customer bundles often reference customer-specific catalogs, schemas, paths,
and Databricks workspaces. Keeping them under `customers/` (gitignored) lets
you develop locally or in a private fork while the upstream public repo stays
clean.

## Working in a private fork

If you maintain a private fork that *does* track customer bundles, simply
remove the relevant lines from the top-level `.gitignore`. The folder structure
is identical — only the gitignore rules differ between public and private repos.
