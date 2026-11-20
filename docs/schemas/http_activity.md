# HTTP Activity

- **Gold table:** `sailfish.ocsf.http_activity`
- **OCSF class:** HTTP Activity · class_uid `4002`
- **Category:** Network Activity
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/http_activity](https://schema.ocsf.io/1.7.0/classes/http_activity)

> Tracks HTTP/HTTPS requests and responses for web traffic monitoring and API activity
>
> Commonly used for: Web proxy logs, API gateway logs, WAF logs, load balancer logs

## Schema (40 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The HTTP request time (required field)',
  action STRING COMMENT 'The action taken on the HTTP request (e.g., Allowed, Denied, Observed)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The HTTP activity name (e.g., Connect, Delete, Get). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The HTTP activity ID (the HTTP method): 0=Unknown, 1=Connect, 2=Delete, 3=Get, 4=Head, 5=Options, 6=Post, 7=Put, 8=Trace, 9=Patch, 99=Other',
  activity_name STRING COMMENT 'The HTTP activity name',
  app_name STRING COMMENT 'The application name that generated the HTTP traffic (e.g., browser, mobile app, API client)',
  category_name STRING COMMENT 'The OCSF category name: Network Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 4 for Network Activity',
  class_name STRING COMMENT 'The OCSF class name: HTTP Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 4002 for HTTP Activity',
  connection_info STRUCT<direction: STRING, direction_id: INT, flag_history: STRING, tcp_flags: INT, protocol_name: STRING, protocol_num: INT, protocol_ver: STRING, protocol_ver_id: INT, uid: STRING> COMMENT 'Connection details: protocol (HTTP/HTTPS), direction, connection UID',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked, Quarantined). For web security, indicates if request was blocked/filtered.',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination web server. Includes IP, port (80/443), hostname, geolocation.',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel (e.g., malicious URL indicators), GeoIP, or reputation services',
  file STRUCT<name: STRING, path: STRING> COMMENT 'The file being accessed via HTTP (for file downloads/uploads)',
  firewall_rule STRUCT<name: STRING, uid: STRING, category: STRING, desc: STRING, type: STRING, version: STRING, condition: STRING, duration: BIGINT, match_details: ARRAY<STRING>, match_location: STRING, rate_limit: INT, sensitivity: STRING> COMMENT 'Web application firewall (WAF) rule that matched this request',
  http_cookies ARRAY<STRUCT<domain: STRING, expiration_time: TIMESTAMP, http_only: BOOLEAN, is_http_only: BOOLEAN, is_secure: BOOLEAN, name: STRING, path: STRING, samesite: STRING, secure: BOOLEAN, value: STRING>> COMMENT 'HTTP cookies sent/received. Includes security flags (httpOnly, secure, samesite)',
  http_request STRUCT<args: STRING, body_length: INT, http_headers: ARRAY<STRUCT<name: STRING, value: STRING>>, http_method: STRING, length: INT, referrer: STRING, url: STRING, user_agent: STRING, version: STRING> COMMENT 'HTTP request details: method (GET/POST/PUT/DELETE), URL, headers, user-agent, referrer, query args',
  http_response STRUCT<body_length: INT, code: INT, content_type: STRING, http_headers: ARRAY<STRUCT<name: STRING, value: STRING>>, latency: INT, length: INT, message: STRING, status: STRING> COMMENT 'HTTP response details: status code (200/404/500), content-type, response size, latency in ms',
  message STRING COMMENT 'Human-readable description of the HTTP event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: URLs, domains, IPs, user-agents - critical for threat hunting and IOC matching',
  policy STRUCT<is_applied: BOOLEAN, name: STRING, uid: STRING, version: STRING> COMMENT 'Web security policy or WAF rule that was applied',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw HTTP log in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The HTTP client (source of request). Includes client IP, hostname, port, geolocation.',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status code',
  status_detail STRING COMMENT 'Additional details about the HTTP status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  traffic STRUCT<bytes: BIGINT, bytes_in: BIGINT, bytes_missed: BIGINT, bytes_out: BIGINT, chunks: BIGINT, chunks_in: BIGINT, chunks_out: BIGINT, packets: BIGINT, packets_in: BIGINT, packets_out: BIGINT> COMMENT 'HTTP traffic statistics: request size (bytes_out), response size (bytes_in), total bytes',
  type_name STRING COMMENT 'The event type name, formatted as "HTTP Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific HTTP fields that do not map to OCSF schema attributes'
```
