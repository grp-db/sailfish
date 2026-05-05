# Customer Presets

This folder is the home for **customer-private** preset YAML files. Anything you
add to a subdirectory under here is **gitignored** — it will not be staged,
committed, or pushed to the public `dsl_lite` repo.

## Layout

```
pipelines/customers/<customer-name>/<source>/<source_type>/preset.yaml
```

For example:

```
pipelines/customers/acme-corp/okta/system_log/preset.yaml
pipelines/customers/acme-corp/zeek/conn/preset.yaml
pipelines/customers/foobar-fed/cisco/ios/preset.yaml
```

## How to start a new customer preset

1. Pick the closest matching example from `pipelines/examples/<source>/<source_type>/`
2. Copy it under `pipelines/customers/<customer-name>/<source>/<source_type>/`
3. Edit the new copy with the customer's vendor-specific paths, fields, and
   data_policy (if applicable)
4. Create a matching bundle under `bundles/customers/<customer-name>/<source>/<source_type>/`
   — start by copying `bundles/examples/<source>/<source_type>/` and adjusting
   `bundle.name` and the `collection: customers` variable

## Why this folder exists

Customer presets often contain organization names, agency identifiers, or
internal log paths that must not appear in the public repo. Keeping them under
`customers/` (gitignored) lets you develop locally or in a private fork while
the upstream public repo stays clean.

## Working in a private fork

If you maintain a private fork that *does* track customer presets, simply
remove the relevant lines from the top-level `.gitignore`. The folder structure
is identical — only the gitignore rules differ between public and private repos.
