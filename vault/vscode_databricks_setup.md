# VS Code + Databricks CLI Setup — Local Laptop (macOS & Windows)

This guide sets up local development for Sailfish using **VS Code** and the **Databricks CLI** on a local laptop. Use it when you want to edit presets/bundles locally and run or deploy against a Databricks workspace from your own machine.

> This is the local-laptop workflow. If you deploy from a **Databricks cluster terminal** instead, see [`github_sync_guide.md`](github_sync_guide.md) for that path — the CLI auth here still applies, but the cluster terminal is ephemeral.

Authentication uses **OAuth (user-to-machine)** throughout — do not use personal access tokens (PATs).

---

## Prerequisites

- VS Code installed
- **Git** installed and a **GitHub account** with access to the repo — see [Git integration](#6-git-integration-in-vs-code)
- Your Databricks **workspace URL** (e.g. `https://your-workspace.cloud.databricks.com` or `https://adb-1234567890123456.7.azuredatabricks.net`)
- Access to a cluster or SQL warehouse in that workspace

---

## 1. Install the Databricks CLI

> Not the legacy `pip install databricks-cli` (the old Python package). Install the modern binary below. Sailfish bundles set `engine: direct`, which requires CLI **v1.0+** — install a recent version.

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

## 6. Git integration in VS Code

VS Code has **built-in Git support** (the **Source Control** panel) — clone the repo and stage/commit/push/pull without leaving the editor. This is separate from the Databricks auth above and from [`github_sync_guide.md`](github_sync_guide.md) (which covers command-line git in an ephemeral **cluster** terminal). Use this section for the local-laptop workflow.

### 6.1 Install Git

VS Code drives the system `git` binary.

**macOS** — either method works:

*Xcode Command Line Tools (simplest, no Homebrew):*

```bash
git --version            # if Git is missing, macOS pops up an installer for the Command Line Tools
xcode-select --install   # or trigger that installer explicitly
```

*Homebrew (newer Git version):*

```bash
brew install git
```

> Apple Silicon note: Homebrew installs to `/opt/homebrew/bin` (Intel: `/usr/local/bin`). If `git --version` still shows the older Apple-supplied Git after `brew install git`, your shell profile needs Homebrew on PATH — run `eval "$(/opt/homebrew/bin/brew shellenv)"` and add it to `~/.zprofile`.

First-time gotcha: if Git prints *"agreeing to the Xcode license"*, run `sudo xcodebuild -license` (or `sudo xcodebuild -license accept`) once. After a macOS major update you may need to re-run `xcode-select --install`.

Then verify in a fresh terminal:

```bash
git --version
```

**Windows** — either method works; the official installer is the most reliable:

*Official installer (recommended):*

1. Download the 64-bit installer from <https://git-scm.com/download/win>.
2. Run it. Defaults are fine **except one screen** — *"Adjusting your PATH environment"*: choose **"Git from the command line and also from 3rd-party software"** (the recommended middle option). ⚠️ This is the make-or-break choice: it puts `git` on PATH so **PowerShell and VS Code** can find it. The *"Git Bash only"* option installs Git but does **not** add it to PATH — that's the classic "installed but not detected" symptom.
3. No admin rights? The installer offers a **per-user** install — pick that.

*winget (Windows 10/11):*

```powershell
winget install --id Git.Git -e
```

If `winget` isn't recognized, install **App Installer** from the Microsoft Store (it provides winget), or use the official installer above.

Then **close every terminal and VS Code**, reopen a fresh PowerShell (PATH refresh), and verify:

```powershell
git --version
```

Restart VS Code after installing so it detects Git. Verify inside VS Code: Command Palette (`Cmd/Ctrl+Shift+P`) → **Git: Show Git Output** — there should be no "git not found" error.

### 6.2 Sign in to GitHub (built-in OAuth — preferred)

Like the Databricks auth above, prefer **OAuth over a PAT**. VS Code has native GitHub sign-in:

1. Click the **Accounts** icon (bottom-left of the Activity Bar) → **Sign in with GitHub…** (or just run a Git action that needs auth — VS Code prompts).
2. A browser opens → authorize **Visual Studio Code** → it redirects back and stores the credential in the OS keychain.
3. HTTPS push/pull to any repo you can access now works — no token to manage.

> **Alternatives:**
> - **SSH** (if your org requires it): `ssh-keygen -t ed25519 -C "<email>"`, add the public key at GitHub → *Settings → SSH and GPG keys*, then clone with the `git@github.com:...` URL. VS Code uses your SSH agent automatically.
> - **Git Credential Manager**: Git for Windows ships GCM, which pops a browser login on first push. On macOS the credential lives in the login Keychain.

### 6.3 Clone the repo

**Option A — from VS Code:**

1. Command Palette → **Git: Clone**.
2. Paste the URL — e.g. `https://github.com/grp-db/sailfish.git` (or your customer/`origin` repo).
3. Choose a local folder → **Open** the cloned repo when prompted.

**Option B — terminal:**

```bash
git clone https://github.com/grp-db/sailfish.git
code sailfish
```

### 6.4 Set your commit identity (first time on a machine)

```bash
git config --global user.name  "<Your Name>"
git config --global user.email "<you@company.com>"
```

### 6.5 Everyday flow — the Source Control panel

Open it with the branch/Source Control icon or `Cmd/Ctrl+Shift+G`. It lists every changed file.

| Action | How |
|---|---|
| **Stage** | Hover a file → `+`, or **Stage All Changes** |
| **Commit** | Type a message → the **✓** button (or `Cmd/Ctrl+Enter`) |
| **Push / Pull / Sync** | The **`⋯`** menu → **Push** / **Pull**, or the sync (↻) indicator in the status bar |
| **Branch** | Click the branch name in the bottom-left status bar → **Create new branch…** or switch |

> Create a branch for your changes unless your workflow deliberately pushes straight to `main`. The status-bar branch name always shows where a commit will land — check it before committing.

### 6.6 (Optional) GitHub Pull Requests extension

Install **GitHub Pull Requests** (`github.vscode-pull-request-github`) to open and review PRs inside VS Code. After install, sign in when prompted — a **GitHub** view appears in the Activity Bar, and you can create a PR from the current branch.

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
| Source Control panel says "no source control providers" | Git isn't installed or isn't on PATH — install Git ([6.1](#61-install-git)) and restart VS Code |
| Git output shows "git not found" | Set `git.path` in Settings to the git binary (Windows: `C:\Program Files\Git\cmd\git.exe`), or reinstall Git and restart VS Code |
| Windows: `git` not recognized right after install | Reopen the terminal/VS Code (PATH refresh). If it persists, re-run the installer and pick **"Git from the command line and also from 3rd-party software"** on the PATH screen |
| Push rejected / repeated auth prompt | Accounts icon → sign out of GitHub → sign back in ([6.2](#62-sign-in-to-github-built-in-oauth--preferred)); or clear stale creds in Keychain / Credential Manager |
| Commits show the wrong author | Re-set `git config --global user.name` / `user.email` ([6.4](#64-set-your-commit-identity-first-time-on-a-machine)) |

---

## Notes

- OAuth tokens expire — re-run `databricks auth login … --profile <name>` to refresh.
- Never commit `~/.databrickscfg` to version control.
- For deploying Sailfish bundles once authenticated, see [`../bundles/README.md`](../bundles/README.md).
