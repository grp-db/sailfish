# File System Activity

- **Gold table:** `sailfish.ocsf.file_activity`
- **OCSF class:** File System Activity · class_uid `1001`
- **Category:** System Activity
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/file_activity](https://schema.ocsf.io/1.7.0/classes/file_activity)

> Tracks file system operations (create, read, write, delete, rename, etc.)
>
> Commonly used for: File integrity monitoring (FIM), DLP logs, EDR file events, audit logs

## Schema (35 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The file operation time (required field)',
  access_mask INT COMMENT 'The Windows access mask indicating requested file permissions (e.g., READ_DATA, WRITE_DATA, DELETE)',
  action STRING COMMENT 'The action taken on the file operation (e.g., Allowed, Denied, Observed)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The file activity name (e.g., Create, Read, Update, Delete, Rename). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The file activity ID: 0=Unknown, 1=Create, 2=Read, 3=Update, 4=Delete, 5=Rename, 6=Set Attributes, 7=Set Security, 8=Get Attributes, 9=Get Security, 10=Encrypt, 11=Decrypt, 12=Mount, 13=Unmount, 14=Open, 99=Other',
  activity_name STRING COMMENT 'The file activity name (e.g., Create, Update, Delete)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (process or user) that performed the file operation',
  category_name STRING COMMENT 'The OCSF category name: System Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 1 for System Activity',
  class_name STRING COMMENT 'The OCSF class name: File System Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 1001 for File System Activity',
  component STRING COMMENT 'The system component that generated the file event (e.g., kernel, filesystem driver)',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device/host where the file operation occurred',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked, Quarantined). For DLP/security, indicates if file operation was allowed or prevented.',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel (e.g., malicious file hashes), malware scanning results',
  file STRUCT<name: STRING, path: STRING> COMMENT 'The file details: filename, full path, extension, size, hashes (MD5/SHA1/SHA256)',
  file_diff STRING COMMENT 'The file content changes (diff) for file integrity monitoring',
  message STRING COMMENT 'Human-readable description of the file event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: file paths, hashes, process names - critical for threat hunting and IOC matching',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw file activity log in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the file operation status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "File System Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific file activity fields that do not map to OCSF schema attributes'
```
