# Data Security Finding

- **Gold table:** `sailfish.ocsf.data_security_finding`
- **OCSF class:** Data Security Finding · class_uid `2006`
- **Category:** Findings
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/data_security_finding](https://schema.ocsf.io/1.7.0/classes/data_security_finding)

> Captures findings related to sensitive data exposure, data classification violations, and data loss
>
> Commonly used for: DLP platform alerts, data classification scan results, insider threat detection, cloud storage exposure findings

## Schema (51 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The event occurrence time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity_id INT COMMENT 'The data security finding activity ID: 0=Unknown, 1=Create, 2=Update, 3=Close, 4=Suppressed, 99=Other',
  activity_name STRING COMMENT 'The data security finding activity name (e.g., Create, Update, Close)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user or service) associated with the data security finding',
  api STRUCT<operation: STRING, request: STRUCT<data: VARIANT, uid: STRING>, response: STRUCT<code: INT, data: VARIANT, error: STRING, message: STRING>> COMMENT 'API call details if the finding was triggered by an API operation',
  category_name STRING COMMENT 'The OCSF category name: Findings',
  category_uid INT COMMENT 'The OCSF category unique identifier: 2 for Findings',
  class_name STRING COMMENT 'The OCSF class name: Data Security Finding',
  class_uid INT COMMENT 'The OCSF class unique identifier: 2006 for Data Security Finding',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context (AWS, Azure, GCP) for the data security event',
  confidence STRING COMMENT 'The confidence level of the finding (e.g., High, Medium, Low)',
  confidence_id INT COMMENT 'The confidence ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 99=Other',
  confidence_score INT COMMENT 'Numerical confidence score (0-100) from the detection source',
  database STRUCT<desc: STRING, modified_time: TIMESTAMP, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The database involved in the data security finding',
  databucket STRUCT<created_time: TIMESTAMP, desc: STRING, file: STRUCT<name: STRING, path: STRING>, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, is_encrypted: BOOLEAN, is_public: BOOLEAN, modified_time: TIMESTAMP, name: STRING, size: BIGINT, type: STRING, type_id: INT, uid: STRING> COMMENT 'The cloud storage bucket (S3, GCS, ADLS) involved in the finding, including encryption and public access status',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The endpoint device where sensitive data was found or accessed',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked, Quarantined)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination endpoint to which sensitive data was sent',
  end_time TIMESTAMP COMMENT 'The end time of the data security finding window',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel, GeoIP, or classification services',
  file STRUCT<name: STRING, path: STRING> COMMENT 'The file involved in the data security finding',
  finding_info STRUCT<analytic: STRUCT<name: STRING, uid: STRING, category: STRING, desc: STRING, related_analytics: ARRAY<VARIANT>, type: STRING, type_id: INT, version: STRING>, attacks: ARRAY<STRUCT<sub_technique: STRUCT<name: STRING, uid: STRING, src_url: STRING>, tactic: STRUCT<name: STRING, uid: STRING, src_url: STRING>, tactics: ARRAY<STRUCT<name: STRING, uid: STRING, src_url: STRING>>, technique: STRUCT<name: STRING, uid: STRING, src_url: STRING>, version: STRING>>, created_time: TIMESTAMP, data_sources: STRING, desc: STRING, first_seen_time: TIMESTAMP, last_seen_time: TIMESTAMP, modified_time: TIMESTAMP, src_url: STRING, title: STRING, uid: STRING> COMMENT 'Finding details: title, description, rule info, MITRE ATT&CK mappings, timestamps',
  impact STRING COMMENT 'The impact level of the finding (e.g., High, Medium, Low)',
  impact_id INT COMMENT 'The impact ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 99=Other',
  impact_score INT COMMENT 'Numerical impact score from the detection source',
  is_alert BOOLEAN COMMENT 'Indicates whether this finding was promoted to an alert',
  message STRING COMMENT 'Human-readable description of the data security finding',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from the finding (file names, data paths, user names) for threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  risk_details STRING COMMENT 'Additional details about the risk level or risk factors',
  risk_level STRING COMMENT 'The risk level name (e.g., High, Medium, Low)',
  risk_level_id INT COMMENT 'The risk level ID: 0=Info, 1=Low, 2=Medium, 3=High, 4=Critical',
  risk_score INT COMMENT 'Numerical risk score from the detection source',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (user device or system) where sensitive data originated',
  status STRING COMMENT 'The event status name (e.g., New, In Progress, Resolved)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the finding status',
  status_id INT COMMENT 'The finding status ID: 0=Unknown, 1=New, 2=In Progress, 3=Suppressed, 4=Resolved, 99=Other',
  table STRUCT<name: STRING, uid: STRING, created_time: TIMESTAMP, desc: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, modified_time: TIMESTAMP, size: BIGINT> COMMENT 'The database table involved in the data security finding',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Data Security Finding: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific fields that do not map to OCSF schema attributes'
```
