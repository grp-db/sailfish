# Incident Finding

- **Gold table:** `sailfish.ocsf.incident_finding`
- **OCSF class:** Incident Finding · class_uid `2005`
- **Category:** Findings
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/incident_finding](https://schema.ocsf.io/1.7.0/classes/incident_finding)

> Tracks security incident lifecycle: creation, updates, escalation, and closure across SIEM and SOAR platforms
>
> Commonly used for: Microsoft Sentinel incidents, Splunk SOAR cases, PagerDuty incidents, ServiceNow security incidents, XSOAR playbook results

## Schema (58 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The incident event time (required field)',
  action STRING COMMENT 'The action taken in response to the incident (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The incident activity name (e.g., Create, Update, Close). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The incident activity ID: 0=Unknown, 1=Create, 2=Update, 3=Close, 99=Other',
  activity_name STRING COMMENT 'The incident activity name (e.g., Create, Update, Close)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (analyst or automation) that created or updated the incident',
  assignee STRUCT<full_name: STRING, name: STRING, uid: STRING> COMMENT 'The analyst or team member assigned to investigate this incident',
  assignee_group STRUCT<name: STRING, uid: STRING> COMMENT 'The group assigned to investigate this incident',
  category_name STRING COMMENT 'The OCSF category name: Findings',
  category_uid INT COMMENT 'The OCSF category unique identifier: 2 for Findings',
  class_name STRING COMMENT 'The OCSF class name: Incident Finding',
  class_uid INT COMMENT 'The OCSF class unique identifier: 2005 for Incident Finding',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context for the incident',
  confidence STRING COMMENT 'The confidence level of the incident classification (e.g., High, Medium, Low)',
  confidence_id INT COMMENT 'The confidence ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 99=Other',
  confidence_score INT COMMENT 'Numerical confidence score (0-100) from the detection source',
  desc STRING COMMENT 'A brief summary or description of the security incident',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The primary device involved in the incident',
  disposition STRING COMMENT 'The disposition name (e.g., Detected, Blocked, Quarantined)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  end_time TIMESTAMP COMMENT 'The time the incident was resolved or closed',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or behavioral analysis',
  finding_info STRUCT<analytic: STRUCT<name: STRING, uid: STRING, category: STRING, desc: STRING, related_analytics: ARRAY<VARIANT>, type: STRING, type_id: INT, version: STRING>, attacks: ARRAY<STRUCT<sub_technique: STRUCT<name: STRING, uid: STRING, src_url: STRING>, tactic: STRUCT<name: STRING, uid: STRING, src_url: STRING>, tactics: ARRAY<STRUCT<name: STRING, uid: STRING, src_url: STRING>>, technique: STRUCT<name: STRING, uid: STRING, src_url: STRING>, version: STRING>>, created_time: TIMESTAMP, data_sources: STRING, desc: STRING, first_seen_time: TIMESTAMP, last_seen_time: TIMESTAMP, modified_time: TIMESTAMP, src_url: STRING, title: STRING, uid: STRING> COMMENT 'Primary finding details: title, description, MITRE ATT&CK mappings, rule info, and timestamps',
  finding_info_list ARRAY<STRUCT<analytic: STRUCT<name: STRING, uid: STRING, type: STRING, type_id: INT>, created_time: TIMESTAMP, desc: STRING, first_seen_time: TIMESTAMP, last_seen_time: TIMESTAMP, modified_time: TIMESTAMP, src_url: STRING, title: STRING, uid: STRING>> COMMENT 'The list of associated detection findings, alerts, or sub-findings that constitute this incident',
  impact STRING COMMENT 'The impact level of the incident (e.g., High, Medium, Low)',
  impact_id INT COMMENT 'The impact ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 4=Critical, 99=Other',
  impact_score INT COMMENT 'Numerical impact score from the detection source',
  is_alert BOOLEAN COMMENT 'Indicates whether this incident was promoted to an alert',
  message STRING COMMENT 'Human-readable description of the incident',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from the incident (IPs, domains, hashes, usernames) for threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  priority STRING COMMENT 'The incident urgency level name (e.g., Critical, High, Medium, Low)',
  priority_id INT COMMENT 'The incident priority ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 4=Critical, 99=Other',
  raw_data VARIANT COMMENT 'The original raw incident event in its native format',
  remediations ARRAY<STRUCT<desc: STRING, kb_articles: ARRAY<STRING>>> COMMENT 'Recommended remediation steps and knowledge base references',
  resources ARRAY<STRUCT<hostname: STRING, ip: STRING, name: STRING, uid: STRING>> COMMENT 'Affected resources identified in the incident',
  risk_details STRING COMMENT 'Additional details about the risk level or contributing risk factors',
  risk_level STRING COMMENT 'The risk level name (e.g., High, Medium, Low)',
  risk_level_id INT COMMENT 'The risk level ID: 0=Info, 1=Low, 2=Medium, 3=High, 4=Critical',
  risk_score INT COMMENT 'Numerical risk score from the detection source',
  severity STRING COMMENT 'The incident severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The incident severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The primary source endpoint associated with the incident',
  start_time TIMESTAMP COMMENT 'The time the incident was first detected or opened',
  status STRING COMMENT 'The incident status name (e.g., New, In Progress, On Hold, Resolved, Closed)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the incident status',
  status_id INT COMMENT 'The incident status ID: 0=Unknown, 1=New, 2=In Progress, 3=On Hold, 4=Resolved, 5=Closed, 99=Other',
  tickets ARRAY<STRUCT<created_time: TIMESTAMP, desc: STRING, src_url: STRING, title: STRING, uid: STRING>> COMMENT 'Associated support or ticketing system references (e.g., Jira, ServiceNow tickets)',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Incident Finding: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific incident fields that do not map to OCSF schema attributes',
  verdict STRING COMMENT 'The incident verdict name (e.g., True Positive, False Positive, Suspicious, Benign)',
  verdict_id INT COMMENT 'The incident verdict ID: 0=Unknown, 1=False Positive, 2=True Positive, 3=Disregard, 4=Suspicious, 5=Benign, 6=Test, 7=Insufficient Data, 8=Security Risk, 9=Managed Externally, 10=Duplicate, 99=Other'
```
