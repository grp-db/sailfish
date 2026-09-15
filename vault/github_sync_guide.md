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

These paths do not exist in `grp-db/sailfish`, so a merge has nothing to overwrite them *with* — git carries them through untouched, with no conflict for `-X theirs` to mis-resolve. That default behavior is the protection; you don't configure anything for it. The one thing to watch is that a sync never *changes* a customer file, which the safety gate (see the sync flows) enforces by refusing to push if any customer file appears in the diff.

---

## Golden rules — read before every sync

**The flow is one-directional: `upstream (grp-db)` → `local clone` → `origin (customer)`.** Changes travel *from* grp-db *to* the customer, never the other way. Four rules keep it that way:

1. **Customer content is not going to land in grp-db by accident.** Setup step 3 disables the push URL on the `upstream` remote, so `git push upstream …` is refused — you cannot push to grp-db through the remote the sync flow uses. Combined with normally not having write access to `grp-db/sailfish`, the "customer files leaking into upstream" scenario doesn't happen through this workflow. (Strictly, disabling the remote only blocks that remote — someone could still push by spelling out the full grp-db URL — so the guarantee is "the `upstream` remote can't be pushed to," not a law of physics.) Run `git remote -v` and confirm `upstream … DISABLED (push)`.
2. **Customer folders live in `origin` and belong on any branch based on `origin/main`.** A sync branch is created *from* the customer repo, so it *contains* `pipelines/customers/` and `bundles/customers/`. Seeing them in your working tree on a sync branch is **correct — not contamination.** They are not being "copied from origin to upstream"; they are simply already part of the customer repo you branched from.
3. **Never `git rm` customer folders on a sync branch.** That branch merges *into* the customer's `main`; deleting the folders there **deletes the customer's own presets** when the PR merges. If they show up as changes in a diff, *restore* them to match `origin/main` (see Troubleshooting) — never delete them.
4. **Keep `main` a pure grp-db mirror — never merge `origin` (or a sync branch) *into* it.** Pulling the customer repo into `main` is what pollutes it with customer folders. `git branch -vv` must show `main … [upstream/main]`. The Direct-push flow does briefly fast-forward `main` *from* upstream and push it to a **non-diverged** `origin` — that direction is fine. The danger is the reverse (`origin → main`). Once `origin` has diverged (has customer commits), stop using `main` and do sync work on a throwaway branch from `origin/main`.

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
# 1. Clone sailfish — this becomes your upstream source.
#    Clone into a standalone directory (e.g. your home dir) — NEVER inside an existing
#    checkout of the customer repo. A nested clone makes git commands hit the wrong
#    .git and drags customer files into the sync. Start from a clean parent:
cd ~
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

> **Why there's no special "protect customer folders" config:** customer paths (`pipelines/customers/`, `bundles/customers/`) exist only in the customer repo, never in grp-db. A merge from upstream has nothing at those paths, so git carries them through untouched — there's no conflict for `-X theirs` to mis-resolve, and nothing to configure. The safety gate in each sync flow is the real check: it refuses to push if a customer file ever shows up in the diff. (For the rare path that *does* exist in both repos — e.g. the `customers/README.md` placeholders — resolve with `git checkout --ours` per the Conflict reference.)

### Verify setup before proceeding

Always verify after setup — a bad clone will cause confusing errors later:

```bash
# confirm remotes are correct
git remote -v

# confirm this clone is NOT nested inside another repo — must print only ./.git
find . -maxdepth 3 -name .git -type d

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

## Quick sync — the whole happy path (copy-paste)

Setup already done? This is the entire routine sync in one block. Run it from your `~/sailfish` clone. It works whether or not `origin` has diverged, keeps customer files untouched, and drops starters — no decisions to make.

```bash
git fetch upstream && git fetch origin
git checkout -b upstream-sync-$(date +%Y%m%d) origin/main   # branch FROM the customer repo
git merge upstream/main -X theirs --no-commit               # "Auto-merging …" is normal, not damage
git checkout origin/main -- pipelines/customers bundles/customers   # keep customer files exactly as-is
git rm -r --cached pipelines/starters/ 2>/dev/null || true         # drop starters (customer doesn't use them)
git add -A
git diff --staged --name-only origin/main | grep -qE '(pipelines|bundles)/customers/' && echo "⚠️ STOP — see Troubleshooting" || echo "✓ clean"
git commit -m "sync upstream main $(date +%Y-%m-%d)"
git push origin upstream-sync-$(date +%Y%m%d)
gh pr create --base main --title "sync upstream main $(date +%Y-%m-%d)"
```

That should print `✓ clean` before the commit. **Then in GitHub:** confirm the PR is in the **customer** repo and *Files changed* shows **no** `pipelines/customers/`, `bundles/customers/`, or `pipelines/starters/` — then merge.

The two sections below explain the same steps in detail (and when a direct push is possible instead of a PR); jump to **Troubleshooting** if the check above ever prints ⚠️ STOP.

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
git merge upstream/main -X theirs   # sets ORIG_HEAD to the pre-merge commit

# Confirm the merge changed no customer files — should print "✓ clean" before you push:
git diff --name-only ORIG_HEAD | grep -qE '(pipelines|bundles)/customers/' && echo "⚠️ STOP — main isn't a clean mirror; see Troubleshooting" || echo "✓ clean"

git push origin main   # only if it printed ✓ clean
```

`-X theirs` resolves conflicts by taking the upstream version. In this flow the merge runs on local `main`, which is a pure mirror of upstream and holds **no** customer files — so the gate should always print OK. If it ever prints STOP, `main` is not a clean mirror (customer commits leaked into it): stop and see "Customer folders … keep causing merge conflicts" in Troubleshooting rather than pushing.

---

## Sync — Via PR (recommended when origin has diverged)

Use this when origin has customer-specific commits or you want to review changes before merging into the customer's main.

```bash
# 1. Fetch both remotes
git fetch upstream
git fetch origin

# 2. Preview what upstream is adding (read this before merging)
git diff origin/main upstream/main --name-status

# 3. Create a sync branch based on origin/main (CRITICAL — must start from origin/main).
#    The $(date) auto-fills today's date, e.g. upstream-sync-20260915.
git checkout -b upstream-sync-$(date +%Y%m%d) origin/main

# 4. Merge upstream framework updates, without auto-committing so we can pin customer
#    folders before the commit. ("Auto-merging …" output here is normal, not damage.)
git merge upstream/main -X theirs --no-commit

# 5. Pin the customer folders to the customer's own version. This is the step that makes
#    the sync safe regardless of what the merge did: whatever it tried at those paths
#    (add, modify, or delete), we force them back to exactly what's in origin/main.
git checkout origin/main -- pipelines/customers bundles/customers
git add -A
```

If `pipelines/starters/` files appear after the merge (upstream has them, customer does not):

```bash
git rm -r --cached pipelines/starters/
```

**Quick confirm the pin worked — should print `✓ clean`** (with step 5 done, customer files can't be in the diff; this just catches customer content sitting outside the two pinned dirs):

```bash
git diff --staged --name-only origin/main | grep -qE '(pipelines|bundles)/customers/' && echo "⚠️ STOP — customer files changed; see Troubleshooting" || echo "✓ clean"
```

If it printed OK, commit, push, and open the PR. `gh pr create` opens it against `origin` (the customer repo) by default — no `--repo` needed — and the UI check below confirms it landed in the right place:

```bash
git commit -m "sync upstream main $(date +%Y-%m-%d)"
git push origin upstream-sync-$(date +%Y%m%d)
gh pr create --base main --title "sync upstream main $(date +%Y-%m-%d)"
```

> If your `gh` ever opens the PR against **grp-db** instead of the customer repo (it can, if it treats grp-db as the "parent"), close it and recreate with `gh pr create --repo <customer-org>/sailfish --base main` — see Troubleshooting → "The PR shows changes to `pipelines/customers/`".

**Before merging the PR, verify in the GitHub UI:** the PR is in the *customer* repo, the base is the customer's `main`, and **Files changed shows only framework updates — zero `pipelines/customers/` or `bundles/customers/` entries.** If any customer file appears (modified, added, or deleted), do **not** merge — see Troubleshooting.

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

### The PR shows changes to `pipelines/customers/` or `bundles/customers/`

The sync PR should contain **only framework updates** — never customer-owned files. If customer paths appear in the diff, one of two things happened:

**A. The PR is aimed at the wrong repo.** If `gh pr create` defaulted to `grp-db/sailfish` (because the clone was originally made from it), the diff compares your branch against grp-db — which lacks the customer presets — so they show as **additions**. Check the PR URL / `gh pr view --json url,baseRepository`. If it's not the customer repo, **close it** (`gh pr close <n>`) and recreate with `gh pr create --repo <customer-org>/sailfish --base main --head <branch>`. Never merge a PR that would add customer content to grp-db.

**B. `-X theirs` overwrote a customer file** — only possible if a customer path *also* exists upstream (normally it can't, since upstream has no such files; this would mean a path started to overlap). The merge then took upstream's side on that file. **Do not delete the folders to "fix" this** — that deletes the customer's presets on merge (Golden rule 3). Instead, restore the customer's version from `origin/main` and re-verify:

```bash
git checkout <your-sync-branch>
git checkout origin/main -- pipelines/customers/ bundles/customers/   # + any other customer path
git add -A
git commit --amend --no-edit
if ! changed=$(git diff --name-only origin/main); then
  echo "STILL DIRTY — could not compute the diff; re-check before pushing."
elif printf '%s\n' "$changed" | grep -qE '^(pipelines|bundles)/customers/'; then
  echo "STILL DIRTY — customer files still differ from origin."
else
  echo "OK — customer files now match origin."
fi
git push --force-with-lease origin <your-sync-branch>   # branch only — safe; never main
```

If a customer path really does overlap with upstream now, add it to the Conflict reference (`git checkout --ours`) so future syncs keep the customer's version. **To bail out entirely at any point:** `gh pr close <n>` (merges/deletes nothing, reversible), then optionally delete the branch — see below.

### Cancel a sync completely (close the PR, no changes applied)

Closing a PR merges nothing and deletes nothing in either repo — it's fully reversible. To back all the way out:

```bash
gh pr close <pr-number>                          # or open the PR URL → "Close pull request"
git checkout main
git branch -D <your-sync-branch>                 # delete the local branch
git push origin --delete <your-sync-branch>      # delete the pushed branch (safe — not main)
```

Your `main` still mirrors upstream and the customer repo is untouched — clean slate to retry.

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
