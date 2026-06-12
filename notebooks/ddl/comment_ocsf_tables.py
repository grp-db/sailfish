# Databricks notebook source
"""
DSL Lite / SAILFISH — OCSF Column Comment Backfill

Propagates column descriptions to existing OCSF gold tables using ALTER TABLE.
Non-destructive — no schema changes, no data movement, safe to run at any time.

Use this when:
  - PRD tables were created before COMMENT definitions were added to create_ocsf_tables.py
  - A column description was updated in the DDL and needs to be pushed to live tables
  - You want to verify/refresh comments after a schema migration

Covers:
  - Root-level columns shared across all 23 OCSF tables
  - metadata struct sub-fields (dot-notation supported by Delta)

Table-specific struct fields (actor, user, src_endpoint, device, etc.) carry their
descriptions from the original CREATE TABLE DDL and are not repeated here.
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name", "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database", "ocsf", "Gold Database")

# COMMAND ----------

_cat  = dbutils.widgets.get("catalog_name").strip()
_gold = dbutils.widgets.get("gold_database").strip()

print(f"Catalog:  {_cat}")
print(f"Database: {_gold}")

# COMMAND ----------

_ALL_OCSF_TABLES = {
    'account_change', 'api_activity', 'authentication', 'authorize_session',
    'data_security_finding', 'datastore_activity', 'detection_finding',
    'dhcp_activity', 'dns_activity', 'email_activity', 'entity_management',
    'file_activity', 'file_hosting_activity', 'group_management', 'http_activity',
    'kernel_extension_activity', 'network_activity', 'process_activity',
    'scheduled_job_activity', 'script_activity', 'ssh_activity',
    'user_access', 'vulnerability_finding',
}

# Comments for fields present in ALL 23 OCSF tables.
# Dot-notation addresses nested STRUCT sub-fields (Delta supports ALTER COLUMN on these).
_COMMON_COMMENTS = {
    # ── Universal root columns ──────────────────────────────────────────────
    "dsl_id":           "Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.",
    "time":             "The normalized event timestamp (required OCSF field).",
    "class_uid":        "The OCSF class unique identifier (e.g., 3002 for Authentication, 4001 for Network Activity).",
    "class_name":       "The OCSF class name corresponding to class_uid.",
    "category_uid":     "The OCSF category unique identifier (1=System, 2=Findings, 3=IAM, 4=Network, 6=Application).",
    "category_name":    "The OCSF category name corresponding to category_uid.",
    "severity":         "The event severity name: Unknown, Informational, Low, Medium, High, Critical, Fatal.",
    "severity_id":      "The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other.",
    "status":           "The event outcome name (e.g., Success, Failure, Unknown, Other).",
    "status_id":        "The event outcome ID: 0=Unknown, 1=Success, 2=Failure, 99=Other.",
    "status_code":      "The vendor-specific status or error code returned by the source system.",
    "status_detail":    "Additional details about the event status or outcome.",
    "action":           "The action taken by the system or policy (e.g., Allowed, Denied).",
    "action_id":        "The action ID: 0=Unknown, 1=Allowed, 2=Denied, 99=Other.",
    "disposition":      "The disposition name describing the outcome (e.g., Detected, Blocked, Allowed, Remediated).",
    "disposition_id":   "The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 10=Detected, 99=Other.",
    "message":          "Human-readable description of the event.",
    "activity_name":    "The activity name describing what occurred, normalized from activity_id.",
    "activity_id":      "The activity type ID; values are OCSF class-specific (see schema.ocsf.io for the specific class).",
    "type_name":        "The event type name, formatted as 'ClassName: ActivityName'.",
    "type_uid":         "The event type UID, computed as class_uid * 100 + activity_id.",
    "timezone_offset":  "The event timezone offset in minutes from UTC.",
    "start_time":       "The start time of the event window or session.",
    "end_time":         "The end time of the event window or session.",
    "raw_data":         "The original raw event in its native format, preserved before OCSF normalization.",
    "unmapped":         "Vendor-specific fields that do not map to standard OCSF schema attributes.",
    "enrichments":      "Additional enrichment data appended during normalization (e.g., threat intel, geolocation, asset context).",
    "observables":      "Observable artifacts extracted from this event for cross-event correlation (e.g., IPs, hostnames, file hashes).",
    "osint":            "Open-source threat intelligence indicators associated with this event.",
    # ── metadata struct sub-fields ──────────────────────────────────────────
    "metadata.log_name":            "The source log name identifying the originating log stream (e.g., ActiveDirectory, CrowdstrikeEDR, Zeek).",
    "metadata.log_provider":        "The vendor providing the log (e.g., Microsoft, Zscaler, Palo Alto Networks, CrowdStrike).",
    "metadata.log_source":          "The pipeline-assigned source identifier (e.g., Cribl source tag).",
    "metadata.log_level":           "The verbosity level of the original log entry (e.g., INFO, WARN, ERROR).",
    "metadata.log_format":          "The format of the original log (e.g., JSON, CEF, LEEF, CSV).",
    "metadata.log_version":         "The version of the source log schema or format.",
    "metadata.uid":                 "The unique identifier for this specific event record.",
    "metadata.correlation_uid":     "Identifier linking correlated events (e.g., session ID, request chain ID, transaction ID).",
    "metadata.event_code":          "The vendor-specific event code, rule ID, or event type string.",
    "metadata.logged_time":         "The timestamp when the event was logged by the source system.",
    "metadata.processed_time":      "The timestamp when DSL Lite processed and normalized this event.",
    "metadata.modified_time":       "The timestamp when this event record was last modified.",
    "metadata.original_time":       "The raw time string from the original log before timestamp normalization.",
    "metadata.sequence":            "The event sequence number within a batch or session, used for ordering.",
    "metadata.version":             "The OCSF schema version this event conforms to (e.g., 1.7.0).",
    "metadata.tenant_uid":          "The tenant or Databricks workspace identifier.",
    "metadata.product.name":        "The source product name (e.g., Azure Active Directory, Okta Identity Engine).",
    "metadata.product.vendor_name": "The source product vendor name.",
    "metadata.product.version":     "The source product version.",
    "metadata.reporter.name":       "The reporting system name (e.g., the DSL Lite pipeline name or SDP graph name).",
    "metadata.reporter.uid":        "The unique identifier of the reporting system.",
    "metadata.reporter.org.name":   "The organization name of the reporting system.",
    "metadata.reporter.org.uid":    "The organization UID of the reporting system.",
}

# COMMAND ----------

def _q(s):
    return str(s).replace("'", "''")

errors = []

print(f"Updating column comments across {len(_ALL_OCSF_TABLES)} tables...\n")

for tbl in sorted(_ALL_OCSF_TABLES):
    fq = f"`{_cat}`.`{_gold}`.{tbl}"
    print(f"── {tbl}")
    for fname, comment in _COMMON_COMMENTS.items():
        try:
            spark.sql(f"ALTER TABLE {fq} ALTER COLUMN {fname} COMMENT '{_q(comment)}'")
            print(f"     {fname}")
        except Exception as e:
            msg = str(e)
            if "UNRESOLVED_COLUMN" in msg or "cannot resolve" in msg.lower() or "field" in msg.lower():
                print(f"  --  {fname} (not in this table)")
            else:
                errors.append((tbl, fname, msg))
                print(f"  !! {fname}: {msg}")

if errors:
    print(f"\n⚠️  {len(errors)} unexpected error(s):")
    for t, f, e in errors:
        print(f"    {t}.{f}: {e}")
else:
    print(f"\n✅ Column comments updated on all {len(_ALL_OCSF_TABLES)} tables.")
