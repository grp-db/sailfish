# Kernel Extension Activity

- **Gold table:** `sailfish.ocsf.kernel_extension_activity`
- **OCSF class:** Kernel Extension Activity · class_uid `1002`
- **Category:** System Activity
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/kernel_extension_activity](https://schema.ocsf.io/1.7.0/classes/kernel_extension_activity)

> Tracks kernel module and driver load/unload events at the OS level
>
> Commonly used for: macOS kernel extension logs, Linux kernel module events (kmod), Windows kernel driver loads, EDR telemetry

## Schema (31 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The kernel extension event time (required field)',
  class_name STRING COMMENT 'The OCSF class name: Kernel Extension Activity',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  category_name STRING COMMENT 'The OCSF category name: System Activity',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  class_uid INT COMMENT 'The OCSF class unique identifier: 1002 for Kernel Extension Activity',
  actor STRUCT<process: STRUCT<tid: INT, pid: INT>> COMMENT 'The process (thread ID and PID) that loaded or unloaded the kernel extension',
  category_uid INT COMMENT 'The OCSF category unique identifier: 1 for System Activity',
  activity_id INT COMMENT 'The kernel extension activity ID: 0=Unknown, 1=Load, 2=Unload, 99=Other',
  driver STRUCT<file: STRUCT<path: STRING, name: STRING>> COMMENT 'The kernel extension or driver file that was loaded/unloaded (path and filename)',
  type_name STRING COMMENT 'The event type name, formatted as "Kernel Extension Activity: <activity_name>"',
  start_time TIMESTAMP COMMENT 'The time the kernel extension load/unload operation started',
  activity_name STRING COMMENT 'The kernel extension activity name (e.g., Load, Unload)',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or risk scoring',
  message STRING COMMENT 'Human-readable description of the kernel extension event',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from this event for cross-event correlation',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'Full raw event payload as VARIANT for complete source fidelity',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the event status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  unmapped VARIANT COMMENT 'Vendor-specific kernel extension fields that do not map to OCSF schema attributes'
```
