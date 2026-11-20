# Network Activity

- **Gold table:** `sailfish.ocsf.network_activity`
- **OCSF class:** Network Activity · class_uid `4001`
- **Category:** Network Activity
- **OCSF reference:** [https://schema.ocsf.io/1.7.0/classes/network_activity](https://schema.ocsf.io/1.7.0/classes/network_activity)

> Tracks network connection and traffic events (open, close, traffic flow, etc.)
>
> Commonly used for: Zeek conn logs, firewall logs, VPC flow logs, network device logs

## Schema (39 columns)

> **Source of truth.** These column definitions drive the gold table: `notebooks/ddl/create_ocsf_tables.py` has this block spliced in by `vault/schema_lib.py sync`. Edit columns here, then run sync.

```sql
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The event occurrence time (typically connection start or log time)',
  action STRING COMMENT 'The action taken by the network device (e.g., Allowed, Denied, Observed)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The network activity name (e.g., Open, Close, Traffic, Fail). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The network activity ID: 0=Unknown, 1=Open, 2=Close, 3=Reset, 4=Fail, 5=Refuse, 6=Traffic, 7=Listen, 99=Other',
  activity_name STRING COMMENT 'The network activity name (e.g., Open, Close, Traffic)',
  category_name STRING COMMENT 'The OCSF category name: Network Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 4 for Network Activity',
  class_name STRING COMMENT 'The OCSF class name: Network Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 4001 for Network Activity',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud environment information (AWS, Azure, GCP)',
  connection_info STRUCT<direction: STRING, direction_id: INT, flag_history: STRING, tcp_flags: INT, protocol_name: STRING, protocol_num: INT, protocol_ver: STRING, protocol_ver_id: INT, uid: STRING> COMMENT 'Connection details: direction (Inbound/Outbound), protocol (TCP/UDP/ICMP), TCP flags, connection UID',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked, Dropped)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination endpoint (server/responder). Includes IP, port, hostname, geolocation.',
  end_time TIMESTAMP COMMENT 'The connection end/close time',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel, GeoIP, or other sources',
  message STRING COMMENT 'Human-readable description of the network event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from the event (IPs, domains, ports, protocols) for threat hunting',
  policy STRUCT<is_applied: BOOLEAN, name: STRING, uid: STRING, version: STRING> COMMENT 'Network policy or firewall rule that was applied to this connection',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (client/initiator). Includes IP, port, hostname, geolocation.',
  start_time TIMESTAMP COMMENT 'The connection start/open time',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or connection state code (e.g., Zeek conn_state)',
  status_detail STRING COMMENT 'Additional details about the connection status or state',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  tls STRUCT<alert: INT, certificate: STRUCT<created_time: TIMESTAMP, expiration_time: TIMESTAMP, fingerprints: ARRAY<STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>>, issuer: STRING, serial_number: STRING, subject: STRING, version: STRING>, certificate_chain: ARRAY<STRING>, cipher: STRING, client_ciphers: ARRAY<STRING>, handshake_dur: INT, ja3_hash: STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>, ja3s_hash: STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>, key_length: INT, server_ciphers: ARRAY<STRING>, sni: STRING, tls_extension_list: ARRAY<STRUCT<type: STRING, type_id: INT, data: STRING>>, version: STRING> COMMENT 'TLS protocol information including cipher suite, certificate details, JA3/JA3S fingerprints, and Server Name Indication (SNI)',
  traffic STRUCT<bytes: BIGINT, bytes_in: BIGINT, bytes_missed: BIGINT, bytes_out: BIGINT, chunks: BIGINT, chunks_in: BIGINT, chunks_out: BIGINT, packets: BIGINT, packets_in: BIGINT, packets_out: BIGINT> COMMENT 'Traffic statistics: bytes and packets transmitted in both directions',
  type_name STRING COMMENT 'The event type name, formatted as "Network Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific network fields that do not map to OCSF schema attributes',
  url STRUCT<url_string: STRING> COMMENT 'The URL associated with the network connection (for HTTP proxy or web gateway logs)'
```
