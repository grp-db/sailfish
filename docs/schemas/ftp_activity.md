# FTP Activity

- **Gold table:** `sailfish.ocsf.ftp_activity`
- **OCSF class:** FTP Activity · class_uid `4008`
- **Category:** Network Activity
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/ftp_activity](https://schema.ocsf.io/1.7.0/classes/ftp_activity)

> Tracks FTP/SFTP file transfer operations including uploads, downloads, deletes, and directory listings
>
> Commonly used for: FTP server audit logs, SFTP transfer logs, file transfer gateway logs, DLP FTP monitoring

## Schema (41 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The FTP event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The FTP activity name (e.g., Put, Get, Delete). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The FTP activity ID: 0=Unknown, 1=Put, 2=Get, 3=Poll, 4=Delete, 5=Rename, 6=List, 99=Other',
  activity_name STRING COMMENT 'The FTP activity name (e.g., Put, Get, Delete, Rename)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user or process) that initiated the FTP operation',
  category_name STRING COMMENT 'The OCSF category name: Network Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 4 for Network Activity',
  class_name STRING COMMENT 'The OCSF class name: FTP Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 4008 for FTP Activity',
  codes ARRAY<INT> COMMENT 'The list of FTP return codes from the server (e.g., 200, 226, 550)',
  command STRING COMMENT 'The FTP command issued (e.g., STOR, RETR, DELE, LIST, RNFR/RNTO)',
  command_responses ARRAY<STRING> COMMENT 'The list of server response messages to the FTP command',
  connection_info STRUCT<direction: STRING, direction_id: INT, flag_history: STRING, tcp_flags: INT, protocol_name: STRING, protocol_num: INT, protocol_ver: STRING, protocol_ver_id: INT, uid: STRING> COMMENT 'Connection details: protocol (FTP/SFTP), direction, connection UID',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The FTP server (destination). Includes IP, port (21 for FTP control, 22 for SFTP), hostname.',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or GeoIP',
  file STRUCT<hashes: ARRAY<STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>>, name: STRING, path: STRING, size: BIGINT, type: STRING, type_id: INT, uid: STRING> COMMENT 'The file that is the target of the FTP operation: name, path, size, type, and hashes',
  message STRING COMMENT 'Human-readable description of the FTP event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  name STRING COMMENT 'The name of the data affiliated with the FTP command (e.g., the directory path being listed)',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: source IPs, hostnames, transferred file names and hashes for threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  port INT COMMENT 'The dynamic data transfer port established for the FTP data channel (passive mode ephemeral port)',
  raw_data VARIANT COMMENT 'The original raw FTP log in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The FTP client (source). Includes client IP, hostname, geolocation.',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the FTP event status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  traffic STRUCT<bytes: BIGINT, bytes_in: BIGINT, bytes_missed: BIGINT, bytes_out: BIGINT, chunks: BIGINT, chunks_in: BIGINT, chunks_out: BIGINT, packets: BIGINT, packets_in: BIGINT, packets_out: BIGINT> COMMENT 'FTP session traffic statistics: bytes transferred in both directions',
  type STRING COMMENT 'The FTP network connection type (e.g., active, passive)',
  type_name STRING COMMENT 'The event type name, formatted as "FTP Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific FTP fields that do not map to OCSF schema attributes'
```
