# Running SDP Pipelines from the CLI

How to operate a Sailfish **SDP** (Spark Declarative Pipeline) from the Databricks CLI — start a run, watch it, stop it, and force a refresh — once a bundle is deployed.

This is the **runtime** companion to the deploy docs:

- Auth / profile setup → [`vscode_databricks_setup.md`](vscode_databricks_setup.md) and [`databrickscfg.template`](databrickscfg.template)
- Validate / deploy / variables / targets → [`../bundles/README.md`](../bundles/README.md)
- Checkpoint resets → [`../docs/sailfish_features/advanced-configuration.md`](../docs/sailfish_features/advanced-configuration.md)

---

## Before you start

- **Pair the profile with the target.** Every deploy and run needs `--profile`; a bare command falls back to `DEFAULT` (which we keep pinned to **dev**, so a forgotten flag can only hit dev — never stg/prd).

  | Target | Profile |
  |---|---|
  | `dev` | `customer-dev` |
  | `stg` | `customer-stg` |
  | `prd` | `customer-prd` |

- **stg/prd pipelines are owned by the service principal.** Only the owner can start/stop/update them, so run ops commands under the **SP profile** for that workspace. See [Running as the service principal](#running-as-the-service-principal).
- **Confirm your identity first** (should print the SP for stg/prd):
  ```bash
  databricks current-user me --profile customer-stg
  ```

---

## Lifecycle at a glance

```bash
cd bundles/examples/okta/system_log            # the bundle for your pipeline

databricks bundle validate -t stg --profile customer-stg   # 1. check config
databricks bundle deploy   -t stg --profile customer-stg   # 2. push code + resource defs
databricks bundle run okta_system_log_sdp -t stg --profile customer-stg   # 3. start + tail an update
# ... to stop, use `databricks pipelines stop <id>` (see below)
```

`bundle run` and `pipelines start-update` do the **same thing** to the pipeline — they both trigger an *update*. Pick based on context:

| | `databricks bundle run <resource> -t <target>` | `databricks pipelines start-update <pipeline-id>` |
|---|---|---|
| Finds the pipeline by | deployed **bundle state** (resource key + target) | the **raw pipeline id** you pass |
| Needs | to run from the bundle dir, bundle deployed | nothing but the id + auth — works anywhere |
| Output | tails the update progress | returns the update id and exits |
| Best for | dev loop right after `deploy` | ops / scripting against stg/prd |

There is **no** `pipelines start` (it's `start-update`) and **no** `bundle stop` (use `pipelines stop`).

---

## Start a run

**Via the bundle** (resolves the id for you, streams progress):
```bash
databricks bundle run okta_system_log_sdp -t stg --profile customer-stg
```
Resource keys are listed in [`../bundles/README.md`](../bundles/README.md) (Available Bundles) — they follow `<source>_<source_type>_sdp`.

**Via the pipeline id** (see [Find the pipeline id](#find-the-pipeline-id)):
```bash
databricks pipelines start-update <pipeline-id> --profile customer-stg
```

Both start an **incremental** update by default (processes new data from each flow's checkpoint).

### Kick off multiple pipelines at once (`--no-wait`)

By default `bundle run` **blocks** and tails the update until it finishes, so the terminal is tied up one pipeline at a time. Add `--no-wait` to submit the update and return immediately — the CLI prints the update/run URL and exits, letting you fire off the next one right away. The pipelines then run concurrently server-side.

```bash
databricks bundle run okta_system_log_sdp   -t stg --profile customer-stg --no-wait
databricks bundle run aws_cloudtrail_sdp    -t stg --profile customer-stg --no-wait
databricks bundle run aws_vpc_flowlogs_sdp  -t stg --profile customer-stg --no-wait
```

Or loop over several resource keys:
```bash
for key in okta_system_log_sdp aws_cloudtrail_sdp aws_vpc_flowlogs_sdp; do
  databricks bundle run "$key" -t stg --profile customer-stg --no-wait --restart
done
```

- Prefer `--no-wait` over shell backgrounding (`&`) — it submits and exits cleanly instead of leaving a CLI process alive tailing logs.
- Pair with `--restart` if a pipeline might already have an active update (otherwise the trigger fails — see the one-active-update note under [Stop a run](#stop-a-run)).
- Since `--no-wait` gives up log streaming, track progress afterward via [Monitor a run](#monitor-a-run) or the update URL it printed.

---

## Find the pipeline id

```bash
databricks pipelines list-pipelines --profile customer-stg
# narrow it down:
databricks pipelines list-pipelines --filter "name LIKE '%okta%'" --profile customer-stg
```
Copy the `pipeline_id` for the commands below. (You can also read it from `databricks bundle summary -t stg --profile customer-stg`.)

---

## Monitor a run

```bash
# current state + most recent updates
databricks pipelines get <pipeline-id> --profile customer-stg

# just the update history
databricks pipelines list-updates <pipeline-id> --profile customer-stg
```
`bundle run` already tails progress in the foreground, so this is mainly for runs started with `start-update` or from the UI.

---

## Stop a run

`pipelines stop` accepts **either** a bundle resource key (with `-t <target>`, resolved from `databricks.yml`) **or** a raw pipeline id:

```bash
# by bundle key (run from the bundle dir) — no id lookup needed
databricks pipelines stop okta_system_log_sdp -t stg --profile customer-stg

# by pipeline id (works anywhere)
databricks pipelines stop <pipeline-id> --profile customer-stg
```
This cancels the active update regardless of how it was started (`bundle run`, `start-update`, UI, or schedule). It waits for the pipeline to reach IDLE (`--no-wait` to skip; `--timeout` to change the 20m default).

> A pipeline allows only **one active update** — `start-update` / `bundle run` fail if one is already running. To force a fresh run, either `stop` first, or use `databricks bundle run <key> -t <target> --restart`.

---

## Force a refresh

Incremental is the default. To reprocess:

```bash
# full refresh of ALL tables (clears every checkpoint, replays from source)
databricks pipelines start-update <pipeline-id> --full-refresh --profile customer-stg

# selective — refresh only specific tables
databricks pipelines start-update <pipeline-id> \
  --json '{"refresh_selection": ["<catalog>.<schema>.<table>"]}' --profile customer-stg
```

The equivalent through the bundle:
```bash
databricks bundle run okta_system_log_sdp -t stg --full-refresh-all --profile customer-stg
```

> ⚠️ **Full refresh replays from the beginning of the source.** For gold OCSF tables this can create duplicates across schema versions — see the checkpoint-reset + stale-record cleanup procedure in [`advanced-configuration.md`](../docs/sailfish_features/advanced-configuration.md). Flag surface varies slightly by CLI version; run `databricks pipelines start-update --help` to confirm.

---

## Running as the service principal

stg/prd pipelines are owned by an SP, so ops commands must authenticate as that SP. The cleanest way is a per-workspace M2M profile ([`databrickscfg.template`](databrickscfg.template)) — then just pass `--profile customer-stg`.

If you instead use env-var credentials, **clear any stale/interactive auth first** so it doesn't win over the SP creds:
```bash
unset DATABRICKS_TOKEN DATABRICKS_AUTH_TYPE
export DATABRICKS_HOST=https://<workspace-url>
export DATABRICKS_CLIENT_ID=<sp-client-id>
export DATABRICKS_CLIENT_SECRET=<sp-oauth-secret>
databricks pipelines start-update <pipeline-id>
```

---

## Gotchas

| Symptom | Cause / fix |
|---|---|
| `current-user me` shows your user, not the SP | An `auth_type = databricks-cli` line in the profile, or `DATABRICKS_AUTH_TYPE` in the env, forces interactive OAuth and ignores the SP creds. Remove the line / `unset` the env var; `auth describe` should read `oauth-m2m`. |
| Run/stop hits the wrong workspace | Forgot `--profile` → fell back to `DEFAULT` (dev). Always pass the profile matching the target. |
| `PERMISSION_DENIED` on start/stop/update | You're not the pipeline owner. stg/prd are SP-owned — run under the SP profile. |
| VS Code integrated terminal ignores your profile | The Databricks extension injects `DATABRICKS_*` env vars that override `~/.databrickscfg`. `unset` them, or run from a plain terminal. |
| `pipelines start` not found | The command is `start-update`. |
| `bundle stop` not found | There's no `bundle stop` subcommand — use `databricks pipelines stop <KEY\|pipeline-id>` (it accepts the bundle key with `-t <target>`). |
| `start-update` / `bundle run` fails, update already active | A pipeline allows one active update at a time. `stop` it first, or use `bundle run --restart`. |
