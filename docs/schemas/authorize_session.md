# Authorize Session

- **Gold table:** `sailfish.ocsf.authorize_session`
- **OCSF class:** Authorize Session · class_uid `3003`
- **Category:** Identity & Access Management
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/authorize_session](https://schema.ocsf.io/1.7.0/classes/authorize_session)

> Tracks authorization and access control decisions (permission grants/denials, role assignments)
>
> Commonly used for: IAM policy evaluations, access denied events, privilege escalations, Cisco IOS authorization failures

## Schema (40 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The authorization event time (required field)',
  action STRING COMMENT 'The action taken on the authorization request (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  activity_id INT COMMENT 'The authorization activity ID: 0=Unknown, 1=Assign Privileges, 2=Assign Groups, 99=Other',
  activity_name STRING COMMENT 'The authorization activity name (e.g., Assign Privileges, Assign Groups)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user or service) requesting authorization',
  category_name STRING COMMENT 'The OCSF category name: Identity & Access Management',
  category_uid INT COMMENT 'The OCSF category unique identifier: 3 for Identity & Access Management',
  class_name STRING COMMENT 'The OCSF class name: Authorize Session',
  class_uid INT COMMENT 'The OCSF class unique identifier: 3003 for Authorize Session',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud environment information (AWS, Azure, GCP) for cloud IAM events',
  device STRUCT<created_time: TIMESTAMP, hostname: STRING, hw_info: STRUCT<bios_date: STRING, bios_manufacturer: STRING, bios_ver: STRING, chassis: STRING, cpu_bits: INT, cpu_cores: INT, cpu_count: INT, cpu_speed: INT, cpu_type: STRING, desktop_display: STRING, keyboard_info: STRING, ram_size: INT, serial_number: STRING>, hypervisor: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, last_seen_time: TIMESTAMP, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, modified_time: TIMESTAMP, name: STRING, network_interfaces: ARRAY<STRUCT<hostname: STRING, ip: STRING, mac: STRING, name: STRING, namespace: STRING, subnet_uid: STRING, type: STRING, type_id: INT, uid: STRING>>, org: STRUCT<name: STRING, ou_name: STRING, ou_uid: STRING, uid: STRING>, os: STRUCT<build: STRING, country: STRING, cpu_bits: INT, edition: STRING, lang: STRING, name: STRING, sp_name: STRING, sp_ver: INT, type: STRING, type_id: INT, version: STRING>, region: STRING, risk_level: STRING, risk_level_id: INT, subnet_uid: STRING, type: STRING, type_id: INT, uid: STRING, uid_alt: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The device from which authorization was requested (includes OS, hardware info, compliance status)',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination resource/service being accessed',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or risk scoring',
  http_request STRUCT<http_headers: ARRAY<STRUCT<name: STRING, value: STRING>>, http_method: STRING, referrer: STRING, url: STRUCT<hostname: STRING, path: STRING, port: INT, query_string: STRING, scheme: STRING, subdomain: STRING, text: STRING, url_string: STRING>, user_agent: STRING, version: STRING, x_forwarded_for: ARRAY<STRING>> COMMENT 'HTTP request details for web/API authorization requests',
  message STRING COMMENT 'Human-readable description of the authorization event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: usernames, resource names, IP addresses - critical for access pattern analysis',
  policy STRUCT<desc: STRING, group: STRUCT<desc: STRING, name: STRING, privileges: ARRAY<STRING>, type: STRING, uid: STRING>, name: STRING, uid: STRING, version: STRING> COMMENT 'The IAM policy that was evaluated for this authorization decision',
  privileges ARRAY<STRING> COMMENT 'The specific privileges/permissions requested (e.g., read, write, execute, admin)',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw authorization log in its native format',
  resource STRUCT<cloud_partition: STRING, criticality: STRING, data: VARIANT, group: STRUCT<desc: STRING, name: STRING, privileges: ARRAY<STRING>, type: STRING, uid: STRING>, labels: ARRAY<STRING>, name: STRING, namespace: STRING, owner: STRUCT<account: STRUCT<name: STRING, uid: STRING>, domain: STRING, email_addr: STRING, full_name: STRING, groups: ARRAY<STRUCT<desc: STRING, name: STRING, privileges: ARRAY<STRING>, type: STRING, uid: STRING>>, name: STRING, org: STRUCT<name: STRING, ou_name: STRING, ou_uid: STRING, uid: STRING>, type: STRING, type_id: INT, uid: STRING, uid_alt: STRING>, region: STRING, type: STRING, uid: STRING, version: STRING> COMMENT 'The resource being accessed (e.g., S3 bucket, database, API endpoint, network device)',
  service STRUCT<name: STRING, uid: STRING> COMMENT 'The service or application being authorized (e.g., AWS S3, Azure AD, Cisco IOS)',
  session STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING> COMMENT 'Session information including creation time, MFA status, remote/VPN flags',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (client making the authorization request)',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific authorization status or error code',
  status_detail STRING COMMENT 'Additional details about why authorization was granted or denied',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Authorize Session: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific authorization fields that do not map to OCSF schema attributes',
  user STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The user requesting authorization'
```
