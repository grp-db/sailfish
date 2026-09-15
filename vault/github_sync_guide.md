# GitHub Sync Guide — Mirroring Sailfish to a Customer Repo

This guide covers syncing `grp-db/sailfish` to a customer-owned GitHub repo. Use it when a customer cannot access the internal repo directly but needs a copy in their own GitHub organization.

> This is one deployment pattern — not required for all customers. If the customer can access `grp-db/sailfish` directly (or uses DABs pointing at the internal repo), skip this.

---

## How it works

```
[grp-db/sailfish] ──fetch upstream──► [local clone] ──push origin──► [customer repo]
    (upstream)                                                             (origin)
```

### Customer-only files (never exist in grp-db/sailfish)

The following paths exist **only in the customer repo** and must never be overwritten by a sync:

| Path | Purpose |
|---|---|
| `bundles/customers/<source>/<sourcetype>/` | Customer-specific DABs bundle configs |
| `pipelines/customers/<source>/<sourcetype>/` | Customer-specific pipeline definitions |

Because these paths do not exist in the internal repo, a standard merge will preserve them automatically — git only conflicts on files modified by both sides.

---

## Setup (first time, or after a cluster restart)

These commands run in a **Databricks cluster terminal**.

> **Cluster terminals are ephemeral** — local clones and `git config` settings are lost when a cluster restarts or terminates. Re-run the full setup block after any restart.

### Fix: "fatal: detected dubious ownership in repository"

Databricks cluster terminals run as a different user than the one that owns the cloned repo, which causes git to refuse to operate. Run this alias first — it bypasses the ownership check for all git commands in the current session:

```bash
alias git='git -c safe.directory=*'
```

This must be re-run each time you open a new terminal session (it is not persisted). Add it as step 0 in your setup block so it is never forgotten.

```bash
# 1. Clone sailfish — this becomes your upstream source
git clone https://github.com/grp-db/sailfish.git
cd sailfish

# 2. Rename the clone's origin to upstream
git remote rename origin upstream

# 3. Disable push on upstream so you never accidentally push to sailfish
git remote set-url --push upstream DISABLED

# 4. Add the customer repo as origin
git remote add origin https://<token>@github.com/<customer-org>/sailfish.git

# 5. Set git identity
git config user.email "<email>"
git config user.name "<name>"
```

Replace `<token>` with a GitHub PAT that has write access to the customer repo.

### Verify setup before proceeding

Always verify after setup — a bad clone will cause confusing errors later:

```bash
# confirm remotes are correct
git remote -v

# fetch both remotes
git fetch upstream
git fetch origin

# confirm all three refs exist
git branch -a

# compare tip commits — these will be different if origin has diverged
git log upstream/main --oneline -3
git log origin/main --oneline -3
```

Expected output of `git branch -a`: you should see `remotes/origin/main` and `remotes/upstream/main`. If either is missing, the setup is incomplete — re-run the fetch for the missing remote.

---

## Sync — Direct push (simple case)

Use this when origin has **not diverged** from upstream (i.e. no one has committed directly to the customer repo since the last sync).

First confirm origin hasn't diverged — if this prints any commits, stop and use the PR flow instead:

```bash
git fetch origin
git log origin/main --not upstream/main --oneline   # commits only on the customer repo
```

If that output is empty, proceed:

```bash
git fetch upstream
git merge upstream/main -X theirs
git push origin main
```

`-X theirs` auto-resolves any conflicts by taking the upstream version. Customer-only files are untouched since upstream has no knowledge of them.

---

## Sync — Via PR (recommended when origin has diverged)

Use this when origin has customer-specific commits or you want to review changes before merging into the customer's main.

```bash
# 1. Fetch both remotes
git fetch upstream
git fetch origin

# 2. Preview what upstream is adding (read this before merging)
git diff origin/main upstream/main --name-status

# 3. Create a sync branch based on origin/main (CRITICAL — must start from origin/main)
git checkout -b upstream-sync-$(date +%Y%m%d) origin/main

# 4. Merge upstream changes, auto-resolve conflicts with upstream version
git merge upstream/main -X theirs
```

If `pipelines/starters/` files appear after the merge (upstream has them, customer does not):

```bash
git rm -r --cached pipelines/starters/
```

Then commit and open the PR:

```bash
git commit -m "sync upstream main $(date +%Y-%m-%d)"
git push origin upstream-sync-$(date +%Y%m%d)
gh pr create --title "sync upstream main $(date +%Y-%m-%d)" --base main
```

> **Why branch from `origin/main` and not local `main`?**
> After cloning sailfish, local `main` is based on upstream — not the customer repo. If you create the sync branch from local `main`, the merge will say "already up to date" because it's comparing upstream to upstream. Always start the sync branch from `origin/main`.

---

## Conflict reference

| File / Path | Resolution |
|---|---|
| `notebooks/ddl/create_ocsf_tables.py` | `git checkout --theirs <file>` — always take upstream |
| `pipelines/starters/` | `git rm -r --cached pipelines/starters/` — remove, customer does not use these |
| `pipelines/customers/` | `git checkout --ours <file>` — keep customer version |
| `bundles/customers/` | `git checkout --ours <file>` — keep customer version |

After resolving all conflicts: `git add . && git merge --continue`

---

## Troubleshooting

### "Updates were rejected because the tip of your current branch is behind"

`origin` (the customer repo) has commit(s) your local branch doesn't have — someone committed directly to the customer repo, so it has **diverged**. This means the "Direct push (simple case)" path no longer applies. Do **not** force-push over `main`. Switch to the **Sync — Via PR** flow above, which branches from `origin/main` and pushes a *new* branch (a new branch is never rejected for being "behind").

### "Merging is not possible because you have unmerged files"

A previous merge is still half-finished — git won't start a new merge while conflict markers from the last one are unresolved. Check the state, then abandon the stuck merge (safe, non-destructive) and restart cleanly:

```bash
git status          # shows files still marked as unmerged
git merge --abort   # discard the incomplete merge, back to a clean tree
```

Then re-run the **Sync — Via PR** flow from step 1.

> These two errors usually appear together: the push is rejected (branch behind), then an attempt to merge/pull to catch up fails because an earlier conflicted merge was never completed. `git merge --abort` clears the second error; branching from `origin/main` avoids the first.

### Customer folders (`bundles/customers/`, `pipelines/customers/`) keep causing merge conflicts

This happens when customer commits got merged into your local `main`, so `main` is no longer a pure mirror of upstream and every `git merge upstream/main` collides. The usual cause is running `git pull origin main` or `git merge origin/main` while on local `main` — **never do this.** (A plain `git fetch origin` is safe; it only updates remote-tracking refs and never writes files.) Local `main` in a sync clone must stay a clean mirror of upstream; customer content lives only on `origin` (the customer repo) or on a throwaway sync branch.

To recover, reset local `main` back to a clean copy of upstream (discards the accidental customer merge).

> ⚠️ **Before resetting, confirm the customer work is safe on `origin`.** `git reset --hard` permanently deletes any commit that exists **only** on your local `main` and was never pushed. Verify first — `git log origin/main..main --oneline` should list only the accidental upstream/customer merge, nothing you still need. If it shows customer commits that aren't on `origin` yet, push them to a branch first (`git push origin main:rescue-customer-work`) before you reset.

```bash
git merge --abort            # only if a merge is currently stuck; skip otherwise
git fetch upstream origin
git log origin/main..main --oneline   # SAFETY: review what the reset will discard
git checkout main
git reset --hard upstream/main
```

`reset --hard` deletes the merged-in customer files (tracked in local `main` but absent upstream); the `customers/README.md` placeholders stay because those do exist upstream. If customer files linger as **untracked** afterward (reset never touches untracked files), clear just those paths:

```bash
git status                                            # confirm what is left untracked
git clean -fd bundles/customers pipelines/customers   # scoped clean — only these dirs
```

If the clone is too tangled to salvage, deleting it and re-cloning (setup steps 1–5) gives the same clean result. On a cluster terminal a plain `rm -rf` may fail with `Permission denied` because the files are owned by a different user than your session — use `sudo rm -rf <clone-path>`.

### Rotating an expired or invalid `origin` token

`origin` is set up with a GitHub PAT embedded in the URL (`https://<token>@github.com/<customer-org>/sailfish.git`). When that token expires or is revoked, `git fetch origin` / `git push origin` fail with an authentication error (`remote: Invalid username or password` / `403`). You don't need to re-run the whole setup — just rewrite the `origin` URL with a fresh token using **`set-url`** (not `add` — `origin` already exists):

```bash
git remote set-url origin https://<new-token>@github.com/<customer-org>/sailfish.git

# verify + confirm the new token works
git remote -v          # note: this prints the token in plaintext
git fetch origin
```

Notes:

- **`set-url` changes an existing remote; `add` creates a new one.** Run `git remote -v` first if unsure — an `origin` line means use `set-url`. To start clean: `git remote remove origin` then `git remote add origin https://<token>@…`.
- Only `origin` carries a token — `upstream`'s push is `DISABLED`, so it needs no token. If you set a separate push URL, update it too: `git remote set-url --push origin https://<new-token>@…`.
- The token lives in `.git/config` in plaintext and shows in `git remote -v`. On an ephemeral cluster terminal that's acceptable (wiped on restart) — don't commit or screenshot it. To avoid embedding it, use a plain URL plus a credential helper (`git config credential.helper store`) or a Databricks secret instead.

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
- `pipelines/starters/` should be in `.gitignore` on the customer repo. Note that `.gitignore` only prevents untracked files from being staged — if starters get added by a merge they must be removed with `git rm --cached`.
