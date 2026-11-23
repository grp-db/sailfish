# Databricks notebook source
"""
Sailfish — Pause & Resume OCSF Gold Pipelines

Identifies all DLT pipelines that have actually written to OCSF gold tables
by inspecting Delta table history, then stops or resumes them as a group.
Stopping also pauses their schedule jobs, so a schedule can't start a new
update mid-maintenance; resuming unpauses only the jobs it paused.

Use this before running DDL upgrades (alter_ocsf_tables_ex1.py, clustering,
backfill UPDATEs) to avoid Delta transaction conflicts during maintenance.

Execution order for a full DDL upgrade — run cells individually, do NOT "Run All"
(stop and resume are separate cells with the DDL work in between):
  1. Run cells 1–2 to confirm the pipeline list (dry run)
  2. Set dry_run = False, then run cell 3 (pause schedules + stop) + cell 4 (poll until idle)
  3. Run DDL notebooks: alter → comment → cluster → backfill
  4. Deploy updated preset (bundle deploy / Repos pull)
  5. Run cell 5 (resume + unpause schedules) — also gated by dry_run

Why Delta history instead of spec.target:
  All Sailfish DAB templates set schema: ${var.gold_database} at the pipeline
  level regardless of whether the pipeline writes gold flows. spec.target
  therefore cannot distinguish gold from bronze/silver-only pipelines.
  Delta history contains the actual pipelineId for every commit — reliable.
"""

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import time

w = WorkspaceClient()

# COMMAND ----------

# ── Schedule jobs (shared by stop/start/pause_resume — keep the three copies in sync) ──
# A stopped pipeline can be restarted mid-maintenance by its schedule job (bundles'
# resources/schedule.yml, or one made with the pipeline's Schedule button). So maintenance
# also pauses every job that runs one of these pipelines via a pipeline_task and has a live
# schedule / trigger / continuous setting. Each job it pauses gets the MAINT_TAG tag
# (value = which setting it paused), so resume unpauses only those jobs and leaves schedules
# that were already paused alone. The tag lives on the job, so stop and resume can run in
# different notebooks or sessions.
# SSS bundles: an SSS job's own schedule, or a schedule.yml wrapper using run_job_task, is
# not covered. These scripts only handle SDP pipelines.
# A `bundle deploy` resets each job's pause state to the bundle's target preset.

from databricks.sdk.service.jobs import JobSettings, PauseStatus

MAINT_TAG = "sailfish_maintenance_paused"
TIMER_FIELDS = ("schedule", "trigger", "continuous")

def find_schedule_jobs(pipeline_ids):
    """Jobs with a pipeline_task on any of pipeline_ids and a schedule, trigger or continuous setting."""
    ids = set(pipeline_ids)
    found = []
    for j in w.jobs.list(expand_tasks=True):
        s = j.settings
        if not s or not s.tasks or not any(getattr(s, f) for f in TIMER_FIELDS):
            continue
        if any(t.pipeline_task and t.pipeline_task.pipeline_id in ids for t in s.tasks):
            found.append(j)
    return found

def _timer(s):
    """(field name, settings object) for the job's schedule / trigger / continuous setting."""
    for f in TIMER_FIELDS:
        if getattr(s, f):
            return f, getattr(s, f)
    return None, None

def pause_schedule_jobs(jobs, dry_run):
    for j in jobs:
        s = j.settings
        field, timer = _timer(s)
        if timer.pause_status == PauseStatus.PAUSED:
            print(f"  schedule already paused, leaving as is: {s.name}")
            continue
        if dry_run:
            print(f"[DRY RUN] would pause {field}: {s.name}")
            continue
        try:
            timer.pause_status = PauseStatus.PAUSED
            new = JobSettings(tags={**(s.tags or {}), MAINT_TAG: field})
            setattr(new, field, timer)
            w.jobs.update(job_id=j.job_id, new_settings=new)
            print(f"  paused {field}: {s.name}")
        except Exception as e:
            print(f"  ⚠️  {s.name}: {e}")

def resume_schedule_jobs(jobs, dry_run):
    for j in jobs:
        s = j.settings
        tags = dict(s.tags or {})
        if MAINT_TAG not in tags:
            print(f"  not paused by maintenance, leaving as is: {s.name}")
            continue
        field = tags.pop(MAINT_TAG)
        timer = getattr(s, field, None)
        if dry_run:
            print(f"[DRY RUN] would unpause {field}: {s.name}")
            continue
        try:
            new = JobSettings(tags=tags or None)
            if timer:
                timer.pause_status = PauseStatus.UNPAUSED
                setattr(new, field, timer)
            w.jobs.update(job_id=j.job_id, new_settings=new,
                          fields_to_remove=None if tags else ["tags"])
            print(f"  unpaused {field}: {s.name}")
        except Exception as e:
            print(f"  ⚠️  {s.name}: {e}")

# COMMAND ----------

CATALOG = "sailfish"
SCHEMA  = "ocsf"

# Master safety switch — governs BOTH the stop (cell 3) and resume (cell 5) cells.
# Leave True to preview; set to False only when you actually intend to stop/resume.
dry_run = True

# All 26 OCSF gold tables (must match notebooks/ddl/create_ocsf_tables.py /
# docs/schemas). A missing table means its pipeline is never stopped before a
# maintenance window — the exact Delta conflict this notebook exists to prevent.
GOLD_TABLES = [
    "account_change",
    "api_activity",
    "authentication",
    "authorize_session",
    "base_event",
    "data_security_finding",
    "datastore_activity",
    "detection_finding",
    "dhcp_activity",
    "dns_activity",
    "email_activity",
    "entity_management",
    "file_activity",
    "file_hosting_activity",
    "ftp_activity",
    "group_management",
    "http_activity",
    "incident_finding",
    "kernel_extension_activity",
    "network_activity",
    "process_activity",
    "scheduled_job_activity",
    "script_activity",
    "ssh_activity",
    "user_access",
    "vulnerability_finding",
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Find pipeline IDs that have actually written to OCSF gold

# COMMAND ----------

active_pipeline_ids = set()
for tbl in GOLD_TABLES:
    try:
        history = spark.sql(f"DESCRIBE HISTORY `{CATALOG}`.`{SCHEMA}`.`{tbl}`")
        ids = [
            row.operationParameters.get("pipelineId")
            for row in history.collect()
            if row.operationParameters and row.operationParameters.get("pipelineId")
        ]
        active_pipeline_ids.update(ids)
        print(f"  {tbl}: {set(ids)}")
    except Exception as e:
        print(f"  ⚠️  {tbl}: {e}")

print(f"\nUnique pipeline IDs writing to OCSF gold: {active_pipeline_ids}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Match pipeline IDs to pipeline objects

# COMMAND ----------

all_pipelines = list(w.pipelines.list_pipelines())
pipelines = [p for p in all_pipelines if p.pipeline_id in active_pipeline_ids]

print(f"\n{len(pipelines)} pipeline(s) confirmed writing to OCSF gold:")
for p in pipelines:
    print(f"  {p.pipeline_id}  {p.name}  [{p.state}]")

schedule_jobs = find_schedule_jobs([p.pipeline_id for p in pipelines])
print(f"\n{len(schedule_jobs)} schedule job(s) running these pipelines:")
for j in schedule_jobs:
    paused_by = (j.settings.tags or {}).get(MAINT_TAG)
    print(f"  {j.job_id}  {j.settings.name}{'  [paused by maintenance]' if paused_by else ''}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Pause schedules, then stop all  (set dry_run = False above to actually stop)

# COMMAND ----------

pause_schedule_jobs(schedule_jobs, dry_run)

for p in pipelines:
    if dry_run:
        print(f"[DRY RUN] would stop: {p.name}")
    else:
        try:
            w.pipelines.stop(pipeline_id=p.pipeline_id)
            print(f"  stop requested: {p.name}")
        except Exception as e:
            print(f"  ⚠️  {p.name}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Poll until all stopped

# COMMAND ----------

def wait_for_all_stopped(pipeline_ids, timeout_sec=300):
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        states = {}
        for pid in pipeline_ids:
            st = w.pipelines.get(pipeline_id=pid).state
            states[pid] = st.value if st is not None else None
        running = {pid: s for pid, s in states.items() if s not in ("IDLE", "FAILED", "DELETED")}
        if not running:
            print("✅ All pipelines stopped")
            return
        print(f"  waiting on {len(running)} pipeline(s)...")
        time.sleep(15)
    print("⚠️  Timeout — some pipelines may still be stopping")

wait_for_all_stopped([p.pipeline_id for p in pipelines])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Resume all, then unpause schedules  (respects dry_run — set it to False to actually resume)

# COMMAND ----------

for p in pipelines:
    if dry_run:
        print(f"[DRY RUN] would resume: {p.name}")
    else:
        try:
            w.pipelines.start_update(pipeline_id=p.pipeline_id, full_refresh=False)
            print(f"  resumed: {p.name}")
        except Exception as e:
            print(f"  ⚠️  {p.name}: {e}")

# Refetch: the job list from cell 2 predates the maintenance tags added in cell 3.
resume_schedule_jobs(find_schedule_jobs([p.pipeline_id for p in pipelines]), dry_run)
