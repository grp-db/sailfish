# Email Activity

- **Gold table:** `sailfish.ocsf.email_activity`
- **OCSF class:** Email Activity · class_uid `4009`
- **Category:** Network Activity
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/email_activity](https://schema.ocsf.io/1.7.0/classes/email_activity)

> Tracks email send, receive, and relay events including phishing and spam filtering outcomes
>
> Commonly used for: Microsoft 365 mail logs, Google Workspace Gmail logs, Proofpoint/Mimecast email gateway logs, mail server MTA logs

## Schema (36 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The email event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied, Observed)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The email activity name (e.g., Send, Receive, Scan). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The email activity ID: 0=Unknown, 1=Send, 2=Receive, 3=Scan, 4=Trace, 5=MTA Relay, 99=Other',
  activity_name STRING COMMENT 'The email activity name (e.g., Send, Receive, Scan)',
  category_name STRING COMMENT 'The OCSF category name: Network Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 4 for Network Activity',
  class_name STRING COMMENT 'The OCSF class name: Email Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 4009 for Email Activity',
  direction STRING COMMENT 'The email direction name (e.g., Inbound, Outbound, Internal)',
  direction_id INT COMMENT 'The email direction ID: 0=Unknown, 1=Inbound, 2=Outbound, 3=Internal, 99=Other',
  disposition STRING COMMENT 'The disposition name (e.g., Blocked, Quarantined, Dropped)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination mail server (MTA) that received the email',
  email STRUCT<to: STRING> COMMENT 'The email details: recipient address, subject, sender, attachments, and security headers',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from email reputation, URL scanning, or threat intel',
  message STRING COMMENT 'Human-readable description of the email event',
  message_trace_uid STRING COMMENT 'The unique message trace ID for correlating email delivery events end-to-end',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: email addresses, URLs, attachment hashes - for phishing and threat hunting',
  protocol_name STRING COMMENT 'The email protocol name (e.g., SMTP, IMAP, POP3)',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw email log in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The sending mail server (MTA) or client IP that originated the email',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or SMTP error code',
  status_detail STRING COMMENT 'Additional details about the email delivery status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Email Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific email fields that do not map to OCSF schema attributes'
```
