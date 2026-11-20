# DNS Activity

- **Gold table:** `sailfish.ocsf.dns_activity`
- **OCSF class:** DNS Activity · class_uid `4003`
- **Category:** Network Activity
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/dns_activity](https://schema.ocsf.io/1.7.0/classes/dns_activity)

> Tracks DNS query and response events for threat detection and investigation
>
> Commonly used for: DNS server logs, DNS firewall logs, Zeek/Suricata DNS logs, Cloudflare Gateway, Pi-hole

## Schema (39 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The DNS query time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The DNS activity name (e.g., Query, Response). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The DNS activity ID: 0=Unknown, 1=Query, 2=Response, 6=Traffic, 99=Other',
  activity_name STRING COMMENT 'The DNS activity name (e.g., Query, Response)',
  answers ARRAY<STRUCT<class: STRING, packet_uid: INT, type: STRING, flag_ids: ARRAY<INT>, flags: ARRAY<STRING>, rdata: STRING, ttl: INT>> COMMENT 'DNS response answers. Each answer contains: class (IN/CH), type (A/AAAA/CNAME/MX/TXT), rdata (resolved data), ttl (time-to-live in seconds)',
  app_name STRING COMMENT 'The application name that generated the DNS query (e.g., browser, email client)',
  category_name STRING COMMENT 'The OCSF category name: Network Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 4 for Network Activity',
  class_name STRING COMMENT 'The OCSF class name: DNS Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 4003 for DNS Activity',
  connection_info STRUCT<direction: STRING, direction_id: INT, flag_history: STRING, tcp_flags: INT, protocol_name: STRING, protocol_num: INT, protocol_ver: STRING, protocol_ver_id: INT, uid: STRING> COMMENT 'Connection details: protocol (UDP/TCP), direction, connection UID',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked, Quarantined). For DNS security, indicates if query was blocked/filtered.',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The DNS server (resolver) that handled the query. Includes IP, port (typically 53), hostname.',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel (e.g., malicious domain indicators), GeoIP, or DNS reputation services',
  message STRING COMMENT 'Human-readable description of the DNS event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from the event: queried domains, resolved IPs, DNS servers - critical for threat hunting and IOC matching',
  policy STRUCT<is_applied: BOOLEAN, name: STRING, uid: STRING, version: STRING> COMMENT 'DNS security policy or filtering rule that was applied (e.g., Cloudflare Gateway policy, Pi-hole blocklist)',
  query STRUCT<class: STRING, packet_uid: INT, type: STRING, hostname: STRING, opcode: STRING, opcode_id: INT> COMMENT 'DNS query details: hostname (FQDN queried), type (A/AAAA/CNAME/MX/TXT/etc), class (usually IN), opcode (QUERY/IQUERY/STATUS)',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw DNS log in its native format',
  rcode STRING COMMENT 'DNS response code name (e.g., NoError, NXDomain, Refused). Indicates query result status.',
  rcode_id INT COMMENT 'DNS response code ID: 0=NoError, 1=FormError, 2=ServError, 3=NXDomain, 4=NotImp, 5=Refused, 99=Other (full list: ocsf-ids.md)',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The DNS client (source of query). Includes client IP, hostname, port, geolocation.',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status code',
  status_detail STRING COMMENT 'Additional details about the DNS query/response status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  traffic STRUCT<bytes: BIGINT, bytes_in: BIGINT, bytes_missed: BIGINT, bytes_out: BIGINT, chunks: BIGINT, chunks_in: BIGINT, chunks_out: BIGINT, packets: BIGINT, packets_in: BIGINT, packets_out: BIGINT> COMMENT 'DNS traffic statistics (bytes/packets for query and response)',
  type_name STRING COMMENT 'The event type name, formatted as "DNS Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific DNS fields that do not map to OCSF schema attributes (e.g., DNS flags, EDNS options)'
```
