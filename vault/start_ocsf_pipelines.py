# Databricks notebook source
"""
Sailfish — Start OCSF Gold Pipelines

Resumes all DLT pipelines whose name contains pipeline_filter and whose
pipeline spec targets the specified catalog and gold database.

Run this after DDL upgrades are complete. Use stop_ocsf_pipelines.py to stop
pipelines before maintenance. Also unpauses the schedule jobs that
stop_ocsf_pipelines.py paused (tagged sailfish_maintenance_paused); schedules
that were already paused before maintenance stay paused.

Note: the pipeline_filter default is "Sailfish", matching pipelines deployed
from the current bundles. Pipelines deployed before the Sailfish rebrand are
named "DSL Lite - ..." — for those, set pipeline_filter to "DSL Lite" (or
redeploy to rename them). pause_resume_ocsf_pipelines.py matches by Delta
history/pipelineId and is unaffected by the name change.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name",      "sailfish", "Catalog")
dbutils.widgets.text("pipeline_filter",   "Sailfish", "Pipeline Name Filter")
dbutils.widgets.text("creator_user_name", "",         "Creator User/SP (blank = all)")
dbutils.widgets.dropdown("dry_run", "NO", ["YES", "NO"], "Dry Run (YES = preview only)")

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

CATALOG            = dbutils.widgets.get("catalog_name").strip()
pipeline_filter    = dbutils.widgets.get("pipeline_filter").strip()
creator_user_name  = dbutils.widgets.get("creator_user_name").strip()
dry_run            = dbutils.widgets.get("dry_run") == "YES"

print(f"Catalog:  {CATALOG}")
print(f"Filter:   '{pipeline_filter}'")
print(f"Creator:  {creator_user_name or '(all)'}")
print(f"Dry run:  {dry_run}")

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

# ── 1. Find matching pipelines ────────────────────────────────────────────────

all_pipelines = list(w.pipelines.list_pipelines())
pipelines = []
for p in all_pipelines:
    if pipeline_filter.lower() not in (p.name or "").lower():
        continue
    detail = w.pipelines.get(pipeline_id=p.pipeline_id)
    if not (detail.spec and detail.spec.catalog == CATALOG):
        continue
    if creator_user_name and detail.creator_user_name != creator_user_name:
        continue
    pipelines.append(p)

print(f"\n{len(pipelines)} pipeline(s) matching '{pipeline_filter}' in catalog '{CATALOG}':")
for p in pipelines:
    print(f"  [{p.state}]  {p.name}  ({p.pipeline_id})")

schedule_jobs = find_schedule_jobs([p.pipeline_id for p in pipelines])
print(f"\n{len(schedule_jobs)} schedule job(s) running these pipelines:")
for j in schedule_jobs:
    paused_by = (j.settings.tags or {}).get(MAINT_TAG)
    print(f"  {j.settings.name}  ({j.job_id}){'  [paused by maintenance]' if paused_by else ''}")

# COMMAND ----------

# ── 2. Resume IDLE pipelines ──────────────────────────────────────────────────

for p in pipelines:
    state_val = p.state.value if p.state else None
    if state_val != "IDLE":
        print(f"  skipping ({p.state}): {p.name}")
        continue
    if dry_run:
        print(f"[DRY RUN] would resume: {p.name}")
    else:
        try:
            w.pipelines.start_update(pipeline_id=p.pipeline_id, full_refresh=False)
            print(f"  starting: {p.name}")
        except Exception as e:
            print(f"  ⚠️  {p.name}: {e}")

# COMMAND ----------

# ── 3. Unpause schedule jobs paused by stop_ocsf_pipelines.py ─────────────────

resume_schedule_jobs(schedule_jobs, dry_run)
