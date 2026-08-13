# VS Code + Databricks CLI Setup — Local Laptop (macOS & Windows)

This guide sets up local development for DSL Lite using **VS Code** and the **Databricks CLI** on a local laptop. Use it when you want to edit presets/bundles locally and run or deploy against a Databricks workspace from your own machine.

> This is the local-laptop workflow. If you deploy from a **Databricks cluster terminal** instead, see [`github_sync_guide.md`](github_sync_guide.md) for that path — the CLI auth here still applies, but the cluster terminal is ephemeral.

Authentication uses **OAuth (user-to-machine)** throughout — do not use personal access tokens (PATs).

---

## Prerequisites

- VS Code installed
- Your Databricks **workspace URL** (e.g. `https://your-workspace.cloud.databricks.com` or `https://adb-1234567890123456.7.azuredatabricks.net`)
- Access to a cluster or SQL warehouse in that workspace

---

## 1. Install the Databricks CLI

> Not the legacy `pip install databricks-cli` (the old Python package). Install the modern binary below. DSL Lite bundles set `engine: direct`, which requires CLI **v1.0+** — install a recent version.

### macOS (Homebrew — preferred)

```bash
brew tap databricks/tap
brew install databricks
databricks -v            # verify → "Databricks CLI v1.x.x"
```

Fallback (no Homebrew):

```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
```

### Windows (WinGet — preferred)

```powershell
winget install Databricks.DatabricksCLI
# close and reopen the terminal (PATH refresh), then:
databricks -v
```

Fallback: `choco install databricks-cli` (Chocolatey), or run the curl script above inside **WSL**.

---

## 2. Install the Databricks extension for VS Code

Same on both platforms:

1. Open VS Code → Extensions (`Cmd+Shift+X` / `Ctrl+Shift+X`).
2. Search **"Databricks"** — publisher **Databricks** (`databricks.databricks`).
3. Click **Install**. A Databricks icon appears in the Activity Bar.

> If your network blocks the VS Code Marketplace, download the `.vsix` from the Marketplace page on an unrestricted network and install it via **Extensions → `⋯` → Install from VSIX…**, or `code --install-extension <file>.vsix`.

---

## 3. Authenticate (OAuth)

The CLI and the extension share the same `~/.databrickscfg` profiles. Use a **descriptive profile name** (e.g. `dev-aws`, `prod-azure`) — not `DEFAULT`.

### Option A — CLI (identical on macOS & Windows)

```bash
databricks auth login --host <workspace-url> --profile <profile-name>
# example:
databricks auth login --host https://your-workspace.cloud.databricks.com --profile dev-aws
```

A browser opens → log in → the CLI saves OAuth tokens. Verify:

```bash
databricks auth profiles                       # profile should show Valid = YES
databricks current-user me --profile dev-aws
```

### Option B — From the extension

1. Click the **Databricks icon** → **Configure Databricks** / **Sign in**.
2. Enter/confirm the **host** URL.
3. Choose **OAuth (User to Machine)** → browser login.
4. The extension creates/selects the matching profile automatically.

Config file location (both approaches write the same file):

| OS | Path |
|---|---|
| macOS | `~/.databrickscfg` |
| Windows | `%USERPROFILE%\.databrickscfg` |

---

## 4. Configure the workspace in VS Code

In the Databricks panel:

1. **Profile** — select the profile created in step 3.
2. **Cluster** — pick a cluster to run code on (needed to run notebooks/files on Databricks).
3. **Sync destination** — the extension sets a workspace path it syncs your local project to (e.g. `/Workspace/Users/you@company.com/...`).
4. (Optional) It can generate `.databricks/` config and a `databricks.yml` for bundle-based deploys.

---

## 5. Verify end-to-end

```bash
databricks clusters list --profile <profile-name>     # returns your clusters
```

In VS Code, open a `.py` file and use **Run on Databricks** — it should sync and execute against your selected cluster.

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `cannot configure default credentials` | Re-run `databricks auth login … --profile <name>`; pass `--profile` on every command |
| Two `databricks` binaries on PATH | `which databricks` (macOS) / `where databricks` (Windows) — remove the stray one |
| Windows: `databricks` not found after install | Restart the terminal (PATH refresh) |
| Extension can't find the CLI | Confirm `databricks -v` works in a plain terminal, then restart VS Code |
| Marketplace blocked | Install the extension from a `.vsix` (see step 2 note) |
| OAuth browser callback hangs | Ensure port `8020` is free (`lsof -i :8020` on macOS); close whatever holds it and retry |

---

## Notes

- OAuth tokens expire — re-run `databricks auth login … --profile <name>` to refresh.
- Never commit `~/.databrickscfg` to version control.
- For deploying DSL Lite bundles once authenticated, see [`../bundles/README.md`](../bundles/README.md).
