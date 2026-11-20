# Group Management

- **Gold table:** `sailfish.ocsf.group_management`
- **OCSF class:** Group Management · class_uid `3006`
- **Category:** Identity & Access Management
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/group_management](https://schema.ocsf.io/1.7.0/classes/group_management)

> Tracks group and role lifecycle events including membership changes and group creation/deletion
>
> Commonly used for: Active Directory group changes, Okta group management, GitHub team membership, AWS IAM role management

## Schema (37 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The group management event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The group activity name (e.g., Assign Privileges, Revoke Privileges, Add User). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The group management activity ID: 0=Unknown, 1=Assign Privileges, 2=Revoke Privileges, 3=Add User, 4=Remove User, 5=Delete, 6=Create, 7=Add Subgroup, 8=Remove Subgroup, 99=Other',
  activity_name STRING COMMENT 'The group management activity name (e.g., Assign Privileges, Revoke Privileges, Add User)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The admin or service that performed the group management operation',
  api STRUCT<operation: STRING, request: STRUCT<data: VARIANT, uid: STRING>, response: STRUCT<code: INT, data: VARIANT, error: STRING, message: STRING>> COMMENT 'API call details for programmatic group management',
  category_name STRING COMMENT 'The OCSF category name: Identity & Access Management',
  category_uid INT COMMENT 'The OCSF category unique identifier: 3 for Identity & Access Management',
  class_name STRING COMMENT 'The OCSF class name: Group Management',
  class_uid INT COMMENT 'The OCSF class unique identifier: 3006 for Group Management',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context for cloud IAM group management',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from risk scoring or threat intelligence',
  group STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING> COMMENT 'The group being managed (name, type, privileges, unique identifier)',
  message STRING COMMENT 'Human-readable description of the group management event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: group names, member usernames, admin accounts - for audit and access pattern analysis',
  privileges ARRAY<STRING> COMMENT 'The specific privileges assigned to or removed from the group',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  resource STRUCT<hostname: STRING, ip: STRING, name: STRING, uid: STRING> COMMENT 'The resource the group was granted or denied access to',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (admin workstation or API caller)',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the status or error',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Group Management: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific group management fields that do not map to OCSF schema attributes',
  user STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The user added to or removed from the group'
```
