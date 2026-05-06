# GitHub Sync Guide — Mirroring DSL Lite to a Customer Repo

This guide covers syncing `grp-db/dsl_lite` to a customer-owned GitHub repo. Use it when a customer cannot access the internal repo directly but needs a copy in their own GitHub organization.

> This is one deployment pattern — not required for all customers. If the customer can access `grp-db/dsl_lite` directly (or uses DABs pointing at the internal repo), skip this.

---

## How it works

```
[grp-db/dsl_lite] ──pull upstream──► [local clone] ──push origin──► [customer repo]
    (upstream)                                                            (origin)
```

### Customer-only files (never exist in grp-db/dsl_lite)

The following paths exist **only in the customer repo** and must never be overwritten by a sync:

| Path | Purpose |
|---|---|
| `bundles/customers/<source>/<sourcetype>/` | Customer-specific DABs bundle configs |
| `pipelines/customers/<source>/<sourcetype>/` | Customer-specific pipeline definitions |

Because these paths do not exist in the internal repo, a standard `git push` (without `--force`) will preserve them automatically — git only updates files that are tracked in both histories.

---

## Setup (first time, or after a cluster restart)

These commands run in a **Databricks cluster terminal**.

> **Cluster terminals are ephemeral** — local clones and `git config` settings are lost when a cluster restarts or terminates. Re-run this full block after any restart.

```bash
git clone https://github.com/grp-db/dsl_lite.git
cd dsl_lite
git remote rename origin upstream
git remote add origin https://<token>@github.com/<customer-org>/dsl_lite.git
git config user.email <email>
git config user.name <name>
```

Replace `<token>` with a GitHub PAT that has write access to the customer repo.

---

## Sync (same session, cluster still running)

```bash
cd dsl_lite
git pull upstream main
git push origin main
```

> **No `--force`.** Dropping `--force` preserves customer-only files that exist on the customer repo's `main` branch but not in the internal repo. Git merges both histories rather than replacing the customer branch entirely.

If the push is rejected because the customer repo has diverged, pull it in first and resolve any conflicts:

```bash
git pull origin main --allow-unrelated-histories
# resolve any conflicts, then:
git push origin main
```

Conflicts will only occur if the **same file** was modified in both the internal repo and the customer repo. Customer-only files (listed above) will never conflict since they don't exist in the internal repo.

---

## After pushing — update the Databricks workspace

| Method | Steps |
|---|---|
| **Databricks Repos UI** | Open the repo in the customer workspace → three-dot menu → **Pull** |
| **DABs deploy** | `databricks bundle deploy --target <env>` (no Repos sync needed) |

---

## Notes

- If the customer repo doesn't exist yet, create it on GitHub first (empty, no README) before running setup.
- For customers using DABs exclusively, the Repos sync step is optional — the bundle deploy reads source files from workspace paths directly.
- If you need to add a new customer-specific file, commit it directly to the customer repo. It will survive future syncs as long as it doesn't share a path with any file in the internal repo.
