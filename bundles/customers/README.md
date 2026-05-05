# Customer Bundles

This folder is the home for **customer-private** Databricks Asset Bundles.
Anything you add to a subdirectory under here is **gitignored** — it will not
be staged, committed, or pushed to the public `dsl_lite` repo.

## Layout

```
bundles/customers/<customer-name>/<source>/<source_type>/
  databricks.yml
  resources/
    sdp.yml
    sss.yml
```

## How to start a new customer bundle

1. Pick the closest matching example from `bundles/examples/<source>/<source_type>/`
2. Copy the entire bundle directory under `bundles/customers/<customer-name>/<source>/<source_type>/`
3. In the new `databricks.yml`:
   - Update `bundle.name` to something unique like `dsl_lite_<customer>_<source>_<source_type>`
   - The `collection` variable is already set to `customers` in the bundle template, so no change needed if you copied from there. If you copied from `examples/`, change `collection: examples` → `collection: customers`
   - Update `bronze_database` / `silver_database` defaults if you want different schemas per customer
4. The corresponding preset must live at `pipelines/customers/<customer-name>/<source>/<source_type>/preset.yaml`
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
