# Databricks notebook source
"""
Sailfish - OCSF Table Creation

⚠️  DESTRUCTIVE: This notebook runs CREATE OR REPLACE on all 26 OCSF gold tables.
   Every existing table is DROPPED and recreated from scratch — all data is lost.

   Use this ONLY for initial environment setup or a full schema rebuild.
   To add ONE new table to an existing environment (e.g. base_event): run the setup cells,
   then only that table's cell — never Run All. See "Create the OCSF gold tables before the first run" in docs/best-practices.md.
   For all other operations use the dedicated safe notebooks:
     - notebooks/ddl/extend_ocsf_tables.py    — add columns / update schema
     - notebooks/ddl/comment_ocsf_tables.py   — update column descriptions
     - notebooks/ddl/cluster_ocsf_tables.py   — configure liquid clustering

OCSF (Open Cybersecurity Schema Framework) Gold Table Definitions
Reference: https://schema.ocsf.io/

This notebook creates OCSF-compliant tables for the gold layer. OCSF organizes
event classes into categories aligned with specific security domains:

Categories:
- Category 0: Uncategorized (Base Event: generic catch-all / non-OCSF data)
- Category 1: System Activity (process, file, kernel events)
- Category 2: Findings (security, vulnerability, compliance findings)
- Category 3: Identity & Access Management (authentication, authorization)
- Category 4: Network Activity (network, DNS, HTTP, email)
- Category 5: Discovery (inventory, queries)
- Category 6: Application Activity (API, web resources, datastores)

Common OCSF Field Patterns:
- *_id fields: Numeric identifiers (e.g., activity_id, severity_id)
- *_name fields: Human-readable names (e.g., activity_name, class_name)
- *_uid fields: Unique identifiers (e.g., type_uid = class_uid * 100 + activity_id)
- time: Event occurrence timestamp (required)
- metadata: Event metadata (product, version, timestamps)
- observables: Extracted indicators (IPs, domains, hashes)
- raw_data: Original event data (VARIANT for any format)
- unmapped: Vendor-specific fields not in OCSF schema
"""

# COMMAND ----------

# MAGIC %md
# MAGIC # ⚠️ SAFETY CHECK REQUIRED
# MAGIC 
# MAGIC **This notebook will DROP and RECREATE all OCSF tables, deleting all existing data!**
# MAGIC 
# MAGIC You must explicitly confirm by setting the `confirm_recreate_tables` widget to `"YES"` below.

# COMMAND ----------

dbutils.widgets.dropdown("confirm_recreate_tables", "NO", ["YES", "NO"], "⚠️ Confirm: Recreate all OCSF tables (will DROP existing data)")
dbutils.widgets.text("confirm_catalog_name", "", "⚠️ Type the catalog name to confirm (e.g. sailfish)")

# COMMAND ----------

catalog_name = 'sailfish'
gold_database = 'ocsf'
bronze_database = 'bronze' # or name of vendor oem (i.e. cisco)
silver_database = 'silver' # or name of vendor oem (i.e. cisco)

# COMMAND ----------

confirmation = dbutils.widgets.get("confirm_recreate_tables")
confirm_catalog = dbutils.widgets.get("confirm_catalog_name").strip()

if confirmation != "YES":
    raise Exception(
        "❌ SAFETY CHECK FAILED: You must set 'confirm_recreate_tables' widget to 'YES' to proceed.\n"
        "This notebook will DROP and recreate all OCSF tables, deleting all existing data.\n"
        "If you did not intend to run this, please STOP NOW."
    )

if confirm_catalog != catalog_name:
    raise Exception(
        f"❌ SAFETY CHECK FAILED: Catalog name mismatch.\n"
        f"Expected '{catalog_name}' but got '{confirm_catalog}'.\n"
        f"Set the 'confirm_catalog_name' widget to the exact catalog name to proceed."
    )

print("✅ Confirmation received. Proceeding with OCSF table creation...")
print("⚠️  WARNING: This will CREATE OR REPLACE all tables, dropping existing data!")

# COMMAND ----------

if catalog_name != "hive_metastore":
    spark.sql(f"CREATE CATALOG if not EXISTS `{catalog_name}`")

spark.sql(f"CREATE DATABASE if not EXISTS `{catalog_name}`.`{gold_database}`")
spark.sql(f"CREATE DATABASE if not EXISTS `{catalog_name}`.`{bronze_database}`")
spark.sql(f"CREATE DATABASE if not EXISTS `{catalog_name}`.`{silver_database}`")

# COMMAND ----------


# COMMAND ----------

# Account Change (Class UID: 3001, Category: Identity & Access Management)
# Tracks user account lifecycle events (create, modify, delete, lock, unlock, password changes)
# Commonly used for: Active Directory logs, IAM account management, user provisioning/deprovisioning
# Reference: https://schema.ocsf.io/1.7.0/classes/account_change
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.account_change (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The account change event time (required field)',
  action STRING COMMENT 'The action taken on the account change (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The account activity name (e.g., Create, Enable, Password Change). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The account activity ID: 0=Unknown, 1=Create, 2=Enable, 3=Password Change, 4=Password Reset, 5=Disable, 6=Delete, 7=Attach Policy, 8=Detach Policy, 9=Lock, 10=MFA Factor Enable, 11=MFA Factor Disable, 12=Unlock, 99=Other',
  activity_name STRING COMMENT 'The account activity name (e.g., Create, Delete, Password Change)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (admin or service) that performed the account change',
  api STRUCT<operation: STRING, request: STRUCT<data: VARIANT, uid: STRING>, response: STRUCT<code: INT, data: VARIANT, error: STRING, message: STRING>> COMMENT 'API details for programmatic account changes (e.g., AWS IAM API, Azure AD Graph API)',
  category_name STRING COMMENT 'The OCSF category name: Identity & Access Management',
  category_uid INT COMMENT 'The OCSF category unique identifier: 3 for Identity & Access Management',
  class_name STRING COMMENT 'The OCSF class name: Account Change',
  class_uid INT COMMENT 'The OCSF class unique identifier: 3001 for Account Change',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud environment information for cloud IAM account changes (AWS IAM, Azure AD, GCP IAM)',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked). Indicates if account change was successful or prevented.',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from risk scoring or threat intelligence',
  message STRING COMMENT 'Human-readable description of the account change event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: account names, admin usernames, source IPs - critical for insider threat detection',
  policies ARRAY<STRUCT<is_applied: BOOLEAN, name: STRING, uid: STRING, version: STRING>> COMMENT 'IAM policies attached or detached from the account',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw account change log in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (admin workstation or API caller) that initiated the account change',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the account change status or error',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Account Change: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific account management fields that do not map to OCSF schema attributes',
  user STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The user account before the change (previous state)',
  user_result STRUCT<has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The user account after the change (new state) - use this to track what changed')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# API Activity (Class UID: 6003, Category: Application Activity)
# Tracks API calls to cloud services and applications
# Commonly used for: GitHub Audit Logs, AWS CloudTrail API events, Databricks REST API audit logs, cloud control plane logs
# Reference: https://schema.ocsf.io/1.7.0/classes/api_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.api_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The event occurrence time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity_id INT COMMENT 'The API activity ID: 0=Unknown, 1=Create, 2=Read, 3=Update, 4=Delete, 99=Other',
  activity_name STRING COMMENT 'The API activity name (e.g., Create, Read, Update, Delete)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user, service, or application) that made the API call',
  api STRUCT<operation: STRING, request: STRUCT<data: VARIANT, uid: STRING>, response: STRUCT<code: INT, data: VARIANT, error: STRING, message: STRING>> COMMENT 'API call details: operation name, request/response data, and unique identifier',
  category_name STRING COMMENT 'The OCSF category name: Application Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 6 for Application Activity',
  class_name STRING COMMENT 'The OCSF class name: API Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 6003 for API Activity',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context (AWS, Azure, GCP) where the API was called',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination API endpoint (service host, IP, port)',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or GeoIP',
  http_request STRUCT<args: STRING, body_length: INT, http_headers: ARRAY<STRUCT<name: STRING, value: STRING>>, http_method: STRING, length: INT, referrer: STRING, url: STRING, user_agent: STRING, version: STRING> COMMENT 'HTTP request details: method, URL, headers, user-agent',
  http_response STRUCT<body_length: INT, code: INT, content_type: STRING, http_headers: ARRAY<STRUCT<name: STRING, value: STRING>>, latency: INT, length: INT, message: STRING, status: STRING> COMMENT 'HTTP response details: status code, content-type, latency',
  message STRING COMMENT 'Human-readable description of the API call event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from the event (IPs, domains, hashes) for threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  resources ARRAY<STRUCT<hostname: STRING, ip: STRING, name: STRING, uid: STRING>> COMMENT 'Resources accessed or affected by the API call',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (caller) that made the API call',
  start_time TIMESTAMP COMMENT 'The API call start time',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the status or error',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "API Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Authentication (Class UID: 3002, Category: Identity & Access Management)
# Tracks user authentication events (logon, logoff, authentication failures)
# Reference: https://schema.ocsf.io/1.7.0/classes/authentication
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.authentication (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The event occurrence time (required field)',
  action STRING COMMENT 'The action taken by the system (e.g., Allowed, Denied). See action_id for numeric representation.',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The authentication activity name (e.g., Logon, Logoff). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The authentication activity ID: 0=Unknown, 1=Logon, 2=Logoff, 3=Authentication Ticket, 4=Service Ticket Request, 5=Service Ticket Renew, 6=Preauth, 7=Account Switch, 99=Other',
  activity_name STRING COMMENT 'The authentication activity name (e.g., Logon, Logoff)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (application or process) initiating the authentication',
  auth_factors ARRAY<STRUCT<factor_type: STRING, factor_type_id: INT>> COMMENT 'Authentication factors used (e.g., password, MFA token, biometric)',
  auth_protocol STRING COMMENT 'The authentication protocol (e.g., NTLM, Kerberos, SAML, OAUTH 2.0)',
  auth_protocol_id INT COMMENT 'The authentication protocol ID: 0=Unknown, 1=NTLM, 2=Kerberos, 3=Digest, 4=OpenID, 5=SAML, 6=OAUTH 2.0, 7=PAP, 8=CHAP, 9=EAP, 10=RADIUS, 11=Basic Authentication, 12=LDAP, 99=Other',
  category_name STRING COMMENT 'The OCSF category name: Identity & Access Management',
  category_uid INT COMMENT 'The OCSF category unique identifier: 3 for Identity & Access Management',
  class_name STRING COMMENT 'The OCSF class name: Authentication',
  class_uid INT COMMENT 'The OCSF class unique identifier: 3002 for Authentication',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context for cloud IAM authentication events (AWS Cognito, Azure AD, GCP Identity)',
  disposition STRING COMMENT 'The event disposition name (e.g., Allowed, Blocked, Quarantined). Describes the outcome/action taken.',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination endpoint (authentication target/server)',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel, GeoIP, or other sources',
  is_mfa BOOLEAN COMMENT 'Indicates whether multi-factor authentication was used',
  is_remote BOOLEAN COMMENT 'Indicates whether the authentication was from a remote location',
  logon_type STRING COMMENT 'The logon type name (e.g., Interactive, Network, OS Service)',
  logon_type_id INT COMMENT 'The Windows logon type ID: 0=Unknown, 1=System, 2=Interactive, 3=Network, 4=Batch, 5=OS Service, 7=Unlock, 8=Network Cleartext, 9=New Credentials, 10=Remote Interactive, 11=Cached Interactive, 12=Cached Remote Interactive, 13=Cached Unlock, 99=Other',
  message STRING COMMENT 'Human-readable description of the event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from the event (e.g., IP addresses, usernames, domains) for threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format (JSON, XML, text, etc.)',
  service STRUCT<name: STRING, uid: STRING> COMMENT 'The service or application being authenticated to',
  session STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING> COMMENT 'Session information including creation time, expiration, and session attributes',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (client/device initiating authentication)',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the status or error',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Authentication: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific fields that do not map to OCSF schema attributes',
  user STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The user being authenticated (name, UID, type, MFA status)')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Authorize Session (Class UID: 3003, Category: Identity & Access Management)
# Tracks authorization and access control decisions (permission grants/denials, role assignments)
# Commonly used for: IAM policy evaluations, access denied events, privilege escalations, Cisco IOS authorization failures
# Reference: https://schema.ocsf.io/1.7.0/classes/authorize_session
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.authorize_session (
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
  user STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The user requesting authorization')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.domainMetadata' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7',
  'delta.parquet.compression.codec' = 'zstd')
""")

# COMMAND ----------

# Base Event (Class UID: 0, Category: Uncategorized)
# Generic catch-all for events that don't fit any other OCSF class, or that a customer chooses to land here (non-OCSF data)
# Commonly used for: application/service logs, health or heartbeat feeds, vendor logs without an OCSF class (start template: augment columns as needed)
# Reference: https://schema.ocsf.io/1.7.0/classes/base_event
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.base_event (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The event occurrence time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity_id INT COMMENT 'The Base Event activity ID: 0=Unknown, 99=Other (describe the activity in activity_name)',
  activity_name STRING COMMENT 'The activity name; for activity_id 99 (Other), the source-specific activity',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user, service, process, or application) associated with the event',
  category_name STRING COMMENT 'The OCSF category name: Uncategorized',
  category_uid INT COMMENT 'The OCSF category unique identifier: 0 for Uncategorized',
  class_name STRING COMMENT 'The OCSF class name: Base Event',
  class_uid INT COMMENT 'The OCSF class unique identifier: 0 for Base Event',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context (AWS, Azure, GCP) where the event occurred',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device/host that reported or is the subject of the event',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  end_time TIMESTAMP COMMENT 'The end time of the event or activity window',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or GeoIP',
  message STRING COMMENT 'Human-readable description of the event (e.g., the original log message)',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from the event (IPs, domains, hashes) for threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  start_time TIMESTAMP COMMENT 'The start time of the event or activity window',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the status or error',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name: the type_uid caption, Base Event: Unknown (0) or Base Event: Other (99)',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id (0=Unknown, 99=Other)',
  unmapped VARIANT COMMENT 'Source fields that do not map to OCSF attributes; for non-OCSF data this typically holds the parsed payload')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Data Security Finding (Class UID: 2006, Category: Findings)
# Captures findings related to sensitive data exposure, data classification violations, and data loss
# Commonly used for: DLP platform alerts, data classification scan results, insider threat detection, cloud storage exposure findings
# Reference: https://schema.ocsf.io/1.7.0/classes/data_security_finding
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.data_security_finding (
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
  unmapped VARIANT COMMENT 'Vendor-specific fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Detection Finding (Class UID: 2004, Category: Findings)
# Captures security detections from EDR, SIEM, IDS/IPS, and alert platforms
# Reference: https://schema.ocsf.io/1.7.0/classes/detection_finding
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.detection_finding (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The detection event time (required)',
  action STRING COMMENT 'The action taken in response to the detection (e.g., Allowed, Denied, Observed)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity_id INT COMMENT 'The detection finding activity ID: 0=Unknown, 1=Create, 2=Update, 3=Close, 99=Other',
  activity_name STRING COMMENT 'The detection finding activity name (e.g., Create, Update, Close)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user or service) associated with the detection',
  api STRUCT<operation: STRING, request: STRUCT<data: VARIANT, uid: STRING>, response: STRUCT<code: INT, data: VARIANT, error: STRING, message: STRING>> COMMENT 'API call details if the detection was triggered by an API operation',
  category_name STRING COMMENT 'The OCSF category name: Findings',
  category_uid INT COMMENT 'The OCSF category unique identifier: 2 for Findings',
  class_name STRING COMMENT 'The OCSF class name: Detection Finding',
  class_uid INT COMMENT 'The OCSF class unique identifier: 2004 for Detection Finding',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context (AWS, Azure, GCP) for the detection event',
  confidence STRING COMMENT 'The confidence level of the detection (e.g., High, Medium, Low)',
  confidence_id INT COMMENT 'The confidence ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 99=Other',
  confidence_score INT COMMENT 'Numerical confidence score (0-100) from the detection source',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device where the detection occurred',
  disposition STRING COMMENT 'The disposition name (e.g., Detected, Blocked, Quarantined)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  end_time TIMESTAMP COMMENT 'The end time of the detection window',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or GeoIP',
  evidences ARRAY<VARIANT> COMMENT 'Evidence artifacts supporting the detection (rules matched, indicators triggered)',
  finding_info STRUCT<analytic: STRUCT<name: STRING, uid: STRING, category: STRING, desc: STRING, related_analytics: ARRAY<VARIANT>, type: STRING, type_id: INT, version: STRING>, attacks: ARRAY<STRUCT<sub_technique: STRUCT<name: STRING, uid: STRING, src_url: STRING>, tactic: STRUCT<name: STRING, uid: STRING, src_url: STRING>, tactics: ARRAY<STRUCT<name: STRING, uid: STRING, src_url: STRING>>, technique: STRUCT<name: STRING, uid: STRING, src_url: STRING>, version: STRING>>, created_time: TIMESTAMP, data_sources: STRING, desc: STRING, first_seen_time: TIMESTAMP, last_seen_time: TIMESTAMP, modified_time: TIMESTAMP, src_url: STRING, title: STRING, uid: STRING> COMMENT 'Detection finding details: title, description, rule info, MITRE ATT&CK mappings, timestamps',
  impact STRING COMMENT 'The impact level of the detection (e.g., High, Medium, Low)',
  impact_id INT COMMENT 'The impact ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 99=Other',
  impact_score INT COMMENT 'Numerical impact score from the detection source',
  is_alert BOOLEAN COMMENT 'Indicates whether this detection was promoted to an alert',
  message STRING COMMENT 'Human-readable description of the detection',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from the detection (IPs, domains, hashes) for threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw detection event in its native format',
  remediations ARRAY<STRUCT<desc: STRING, kb_articles: ARRAY<STRING>>> COMMENT 'Recommended remediation steps and knowledge base references',
  resources ARRAY<STRUCT<hostname: STRING, ip: STRING, name: STRING, uid: STRING>> COMMENT 'Affected resources identified by the detection',
  risk_details STRING COMMENT 'Additional details about the risk level or risk factors',
  risk_level STRING COMMENT 'The risk level name (e.g., High, Medium, Low)',
  risk_level_id INT COMMENT 'The risk level ID: 0=Info, 1=Low, 2=Medium, 3=High, 4=Critical',
  risk_score INT COMMENT 'Numerical risk score from the detection source',
  severity STRING COMMENT 'The detection severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The detection severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (device or host) where the detection occurred',
  start_time TIMESTAMP COMMENT 'The start time of the detection window',
  status STRING COMMENT 'The detection status name (e.g., New, In Progress, Suppressed, Resolved)',
  status_code STRING COMMENT 'Vendor-specific status code',
  status_detail STRING COMMENT 'Additional details about the detection status',
  status_id INT COMMENT 'The detection status ID: 0=Unknown, 1=New, 2=In Progress, 3=Suppressed, 4=Resolved, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Detection Finding: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific detection fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Datastore Activity (Class UID: 6005, Category: Application Activity)
# Tracks read/write/delete operations against databases, object storage, and data warehouses
# Commonly used for: Snowflake/Databricks query logs, S3/ADLS access logs, database audit logs, NoSQL operation logs
# Reference: https://schema.ocsf.io/1.7.0/classes/datastore_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.datastore_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The event occurrence time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity_id INT COMMENT 'The datastore activity ID: 0=Unknown, 1=Read, 2=Update, 3=Connect, 4=Query, 5=Write, 6=Create, 7=Delete, 8=List, 9=Encrypt, 10=Decrypt, 99=Other',
  activity_name STRING COMMENT 'The datastore activity name (e.g., Read, Create, Query, Delete)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user or service) that performed the datastore operation',
  api STRUCT<operation: STRING, request: STRUCT<data: VARIANT, uid: STRING>, response: STRUCT<code: INT, data: VARIANT, error: STRING, message: STRING>> COMMENT 'API call details for programmatic datastore access',
  category_name STRING COMMENT 'The OCSF category name: Application Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 6 for Application Activity',
  class_name STRING COMMENT 'The OCSF class name: Datastore Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 6005 for Datastore Activity',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context for cloud-hosted datastores (RDS, BigQuery, Synapse)',
  database STRUCT<desc: STRING, modified_time: TIMESTAMP, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The database accessed (name, type, unique identifier)',
  databucket STRUCT<created_time: TIMESTAMP, desc: STRING, file: STRUCT<name: STRING, path: STRING>, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, is_encrypted: BOOLEAN, is_public: BOOLEAN, modified_time: TIMESTAMP, name: STRING, size: BIGINT, type: STRING, type_id: INT, uid: STRING> COMMENT 'The cloud storage bucket accessed (S3, GCS, ADLS), including encryption and public access status',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device or host performing the datastore operation',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination datastore endpoint (database server, cloud storage endpoint)',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or GeoIP',
  http_request STRUCT<args: STRING, body_length: INT, http_headers: ARRAY<STRUCT<name: STRING, value: STRING>>, http_method: STRING, length: INT, referrer: STRING, url: STRING, user_agent: STRING, version: STRING> COMMENT 'HTTP request details for web-based datastore access',
  http_response STRUCT<body_length: INT, code: INT, content_type: STRING, http_headers: ARRAY<STRUCT<name: STRING, value: STRING>>, latency: INT, length: INT, message: STRING, status: STRING> COMMENT 'HTTP response details for web-based datastore access',
  message STRING COMMENT 'Human-readable description of the datastore event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: database names, table names, user names - for threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (client querying the datastore)',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the status or error',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  table STRUCT<name: STRING, uid: STRING, created_time: TIMESTAMP, desc: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, modified_time: TIMESTAMP, size: BIGINT> COMMENT 'The database table accessed (name, size, access groups)',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type STRING COMMENT 'The datastore type name (e.g., Database, Databucket, Table)',
  type_id INT COMMENT 'The datastore type ID: 0=Unknown, 1=Database, 2=Databucket, 3=Table, 99=Other',
  type_name STRING COMMENT 'The event type name, formatted as "Datastore Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# DHCP Activity (Class UID: 4004, Category: Network Activity)
# Tracks DHCP lease assignments, renewals, and releases on the network
# Commonly used for: Windows DHCP server logs, Cisco DHCP logs, network infrastructure syslog, IP address management (IPAM) systems
# Reference: https://schema.ocsf.io/1.7.0/classes/dhcp_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.dhcp_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The DHCP event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The DHCP activity name (e.g., Discover, Offer, Request). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The DHCP activity ID: 0=Unknown, 1=Discover, 2=Offer, 3=Request, 4=Decline, 5=Ack, 6=Nak, 7=Release, 8=Inform, 9=Expire, 99=Other',
  activity_name STRING COMMENT 'The DHCP activity name (e.g., Discover, Offer, Request)',
  app_name STRING COMMENT 'The application or DHCP server that generated the event',
  category_name STRING COMMENT 'The OCSF category name: Network Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 4 for Network Activity',
  class_name STRING COMMENT 'The OCSF class name: DHCP Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 4004 for DHCP Activity',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context for cloud-hosted DHCP services',
  connection_info STRUCT<direction: STRING, direction_id: INT, flag_history: STRING, tcp_flags: INT, protocol_name: STRING, protocol_num: INT, protocol_ver: STRING, protocol_ver_id: INT, uid: STRING> COMMENT 'Connection details: protocol (UDP port 67/68), direction, connection UID',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The DHCP server (destination) endpoint',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from asset inventory or threat intel',
  is_renewal BOOLEAN COMMENT 'Indicates whether this is a DHCP lease renewal (true) or new assignment (false)',
  lease_dur INT COMMENT 'The DHCP lease duration in seconds',
  message STRING COMMENT 'Human-readable description of the DHCP event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: MAC addresses, assigned IPs, hostnames - for asset tracking and rogue device detection',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw DHCP log in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The DHCP client (device requesting the lease). Includes MAC address, hostname, requested IP.',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the DHCP lease status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  traffic STRUCT<bytes: BIGINT, bytes_in: BIGINT, bytes_missed: BIGINT, bytes_out: BIGINT, chunks: BIGINT, chunks_in: BIGINT, chunks_out: BIGINT, packets: BIGINT, packets_in: BIGINT, packets_out: BIGINT> COMMENT 'DHCP traffic statistics (bytes/packets exchanged)',
  transaction_uid STRING COMMENT 'The DHCP transaction ID (xid) correlating request and response',
  type_name STRING COMMENT 'The event type name, formatted as "DHCP Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific DHCP fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# DNS Activity (Class UID: 4003, Category: Network Activity)
# Tracks DNS query and response events for threat detection and investigation
# Commonly used for: DNS server logs, DNS firewall logs, Zeek/Suricata DNS logs, Cloudflare Gateway, Pi-hole
# Reference: https://schema.ocsf.io/1.7.0/classes/dns_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.dns_activity (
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
  unmapped VARIANT COMMENT 'Vendor-specific DNS fields that do not map to OCSF schema attributes (e.g., DNS flags, EDNS options)')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Email Activity (Class UID: 4009, Category: Network Activity)
# Tracks email send, receive, and relay events including phishing and spam filtering outcomes
# Commonly used for: Microsoft 365 mail logs, Google Workspace Gmail logs, Proofpoint/Mimecast email gateway logs, mail server MTA logs
# Reference: https://schema.ocsf.io/1.7.0/classes/email_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.email_activity (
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
  unmapped VARIANT COMMENT 'Vendor-specific email fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Entity Management (Class UID: 3004, Category: Identity & Access Management)
# Tracks creation, modification, and deletion of managed entities such as repos, orgs, apps, and resources
# Commonly used for: GitHub repo/org management, cloud resource lifecycle events, service account management, configuration change tracking
# Reference: https://schema.ocsf.io/1.7.0/classes/entity_management
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.entity_management (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The entity management event time (required field)',
  access_list ARRAY<STRING> COMMENT 'The list of permissions or access rights on the entity',
  access_mask INT COMMENT 'The Windows access mask indicating requested permissions on the entity',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity_id INT COMMENT 'The entity management activity ID: 0=Unknown, 1=Create, 2=Read, 3=Update, 4=Delete, 5=Move, 6=Enroll, 7=Unenroll, 8=Enable, 9=Disable, 10=Activate, 11=Deactivate, 12=Suspend, 13=Resume, 99=Other',
  activity_name STRING COMMENT 'The entity management activity name (e.g., Create, Update, Delete)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (admin or service) that performed the entity management operation',
  api STRUCT<operation: STRING, request: STRUCT<data: VARIANT, uid: STRING>, response: STRUCT<code: INT, data: VARIANT, error: STRING, message: STRING>> COMMENT 'API call details for programmatic entity management (e.g., GitHub API, cloud management APIs)',
  category_name STRING COMMENT 'The OCSF category name: Identity & Access Management',
  category_uid INT COMMENT 'The OCSF category unique identifier: 3 for Identity & Access Management',
  class_name STRING COMMENT 'The OCSF class name: Entity Management',
  class_uid INT COMMENT 'The OCSF class unique identifier: 3004 for Entity Management',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context for cloud entity management events',
  comment STRING COMMENT 'A human-readable comment or description associated with the entity management action',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device from which the entity management operation was performed',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or risk scoring',
  entity STRUCT<name: STRING, uid: STRING, data: VARIANT, email: STRUCT<to: STRING>, group: STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, policies: ARRAY<STRUCT<is_applied: BOOLEAN, name: STRING, uid: STRING, version: STRING>>, type: STRING, type_id: INT, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>, version: STRING> COMMENT 'The managed entity before the change (repo, org, app, resource, service account)',
  entity_result STRUCT<name: STRING, uid: STRING, data: VARIANT, email: STRUCT<to: STRING>, group: STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, policies: ARRAY<STRUCT<is_applied: BOOLEAN, name: STRING, uid: STRING, version: STRING>>, type: STRING, type_id: INT, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>, version: STRING> COMMENT 'The managed entity after the change (new state)',
  message STRING COMMENT 'Human-readable description of the entity management event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: entity names, UIDs, actor identities - for audit and threat hunting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (admin workstation or API caller)',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the status or error',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Entity Management: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific entity management fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# File Hosting Activity (Class UID: 6006, Category: Application Activity)
# Tracks file upload, download, delete, copy, and integrity attestation events for hosted storage services
# Commonly used for: S3 object access, CloudTrail digest integrity attestations, Google Drive, SharePoint
# Reference: https://schema.ocsf.io/1.7.0/classes/file_hosting_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.file_hosting_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The file hosting event timestamp (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity_id INT COMMENT 'The file hosting activity ID: 0=Unknown, 1=Upload, 2=Download, 3=Update, 4=Delete, 5=Rename, 6=Copy, 7=Move, 8=Restore, 9=Preview, 10=Lock, 11=Unlock, 12=Share, 13=Unshare, 14=Open, 15=Sync, 16=Unsync, 17=Access Check, 99=Other',
  activity_name STRING COMMENT 'The file hosting activity name (e.g., Upload, Download, Delete)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user or service) that performed the file hosting operation',
  category_name STRING COMMENT 'The OCSF category name: Application Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 6 for Application Activity',
  class_name STRING COMMENT 'The OCSF class name: File Hosting Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 6006 for File Hosting Activity',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context for the file hosting service',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked, Logged)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination endpoint (file hosting service endpoint)',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data (e.g., threat intel on file hashes)',
  file STRUCT<name: STRING, path: STRING, hashes: ARRAY<STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>>, url: STRUCT<url_string: STRING>> COMMENT 'The hosted file details including name, path, integrity hashes, and URL',
  message STRING COMMENT 'Human-readable description of the file hosting event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: file paths, file names, account UIDs — used for threat hunting and pivoting',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (client accessing the file hosting service)',
  status STRING COMMENT 'The event status name (e.g., Success, Failure, Other)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the file hosting operation status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "File Hosting Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# File System Activity (Class UID: 1001, Category: System Activity)
# Tracks file system operations (create, read, write, delete, rename, etc.)
# Commonly used for: File integrity monitoring (FIM), DLP logs, EDR file events, audit logs
# Reference: https://schema.ocsf.io/1.7.0/classes/file_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.file_activity (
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
  unmapped VARIANT COMMENT 'Vendor-specific file activity fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7',
  'delta.workloadBasedColumns.optimizerStatistics' = '`raw_data`')
""")

# COMMAND ----------

# Group Management (Class UID: 3006, Category: Identity & Access Management)
# Tracks group and role lifecycle events including membership changes and group creation/deletion
# Commonly used for: Active Directory group changes, Okta group management, GitHub team membership, AWS IAM role management
# Reference: https://schema.ocsf.io/1.7.0/classes/group_management
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.group_management (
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
  user STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The user added to or removed from the group')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# HTTP Activity (Class UID: 4002, Category: Network Activity)
# Tracks HTTP/HTTPS requests and responses for web traffic monitoring and API activity
# Commonly used for: Web proxy logs, API gateway logs, WAF logs, load balancer logs
# Reference: https://schema.ocsf.io/1.7.0/classes/http_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.http_activity (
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
  unmapped VARIANT COMMENT 'Vendor-specific HTTP fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7',
  'delta.workloadBasedColumns.optimizerStatistics' = '`time`')
""")

# COMMAND ----------

# Kernel Extension Activity (Class UID: 1002, Category: System Activity)
# Tracks kernel module and driver load/unload events at the OS level
# Commonly used for: macOS kernel extension logs, Linux kernel module events (kmod), Windows kernel driver loads, EDR telemetry
# Reference: https://schema.ocsf.io/1.7.0/classes/kernel_extension_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.kernel_extension_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The kernel extension event time (required field)',
  class_name STRING COMMENT 'The OCSF class name: Kernel Extension Activity',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  category_name STRING COMMENT 'The OCSF category name: System Activity',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  class_uid INT COMMENT 'The OCSF class unique identifier: 1002 for Kernel Extension Activity',
  actor STRUCT<process: STRUCT<tid: INT, pid: INT>> COMMENT 'The process (thread ID and PID) that loaded or unloaded the kernel extension',
  category_uid INT COMMENT 'The OCSF category unique identifier: 1 for System Activity',
  activity_id INT COMMENT 'The kernel extension activity ID: 0=Unknown, 1=Load, 2=Unload, 99=Other',
  driver STRUCT<file: STRUCT<path: STRING, name: STRING>> COMMENT 'The kernel extension or driver file that was loaded/unloaded (path and filename)',
  type_name STRING COMMENT 'The event type name, formatted as "Kernel Extension Activity: <activity_name>"',
  start_time TIMESTAMP COMMENT 'The time the kernel extension load/unload operation started',
  activity_name STRING COMMENT 'The kernel extension activity name (e.g., Load, Unload)',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or risk scoring',
  message STRING COMMENT 'Human-readable description of the kernel extension event',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts extracted from this event for cross-event correlation',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'Full raw event payload as VARIANT for complete source fidelity',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the event status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  unmapped VARIANT COMMENT 'Vendor-specific kernel extension fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Network Activity (Class UID: 4001, Category: Network Activity)
# Tracks network connection and traffic events (open, close, traffic flow, etc.)
# Commonly used for: Zeek conn logs, firewall logs, VPC flow logs, network device logs
# Reference: https://schema.ocsf.io/1.7.0/classes/network_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.network_activity (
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
  url STRUCT<url_string: STRING> COMMENT 'The URL associated with the network connection (for HTTP proxy or web gateway logs)')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7',
  'delta.workloadBasedColumns.optimizerStatistics' = '`time`')
""")

# COMMAND ----------

# Process Activity (Class UID: 1007, Category: System Activity)
# Tracks process lifecycle events (launch, terminate, injection, etc.)
# Commonly used for: EDR logs, Windows Security logs, Sysmon, auditd, system monitoring
# Reference: https://schema.ocsf.io/1.7.0/classes/process_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.process_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The process event time (required field)',
  action STRING COMMENT 'The action taken on the process (e.g., Allowed, Denied, Observed)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The process activity name (e.g., Launch, Terminate, Inject). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The process activity ID: 0=Unknown, 1=Launch (process started), 2=Terminate (process ended), 3=Open (process handle opened), 4=Inject (code injection), 5=Set User ID, 99=Other',
  activity_name STRING COMMENT 'The process activity name (e.g., Launch, Terminate)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (parent process or user) that initiated the process activity',
  category_name STRING COMMENT 'The OCSF category name: System Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 1 for System Activity',
  class_name STRING COMMENT 'The OCSF class name: Process Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 1007 for Process Activity',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device/host where the process activity occurred',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked, Quarantined). For EDR, indicates if process was allowed to run or blocked.',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel (e.g., malicious process hashes), behavioral analysis',
  exit_code INT COMMENT 'The process exit code (0=success, non-zero=error)',
  injection_type STRING COMMENT 'The type of code injection technique used (e.g., Remote Thread, Load Library, Queue APC)',
  injection_type_id INT COMMENT 'The injection type ID: 0=Unknown, 1=Remote Thread, 2=Load Library, 3=Queue APC, 99=Other',
  message STRING COMMENT 'Human-readable description of the process event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  module STRUCT<base_address: STRING, file: STRUCT<name: STRING, path: STRING>, function_name: STRING, load_type: STRING, load_type_id: INT, start_address: STRING, type: STRING> COMMENT 'Module/DLL loaded by the process. Includes file path, load address, load type.',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: process names, file hashes, command lines, parent processes - critical for threat hunting',
  process STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The process details: name, PID, command line, parent PID, user, session info',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw process log in its native format',
  requested_permissions INT COMMENT 'The access rights/permissions requested for the process',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the process status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Process Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific process fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Scheduled Job Activity (Class UID: 1006, Category: System Activity)
# Tracks creation, execution, and deletion of scheduled tasks and automation jobs
# Commonly used for: Windows Task Scheduler logs, Linux cron job logs, CI/CD pipeline execution, cloud function scheduler events
# Reference: https://schema.ocsf.io/1.7.0/classes/scheduled_job_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.scheduled_job_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The scheduled job event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The scheduled job activity name (e.g., Create, Enable, Start). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The scheduled job activity ID: 0=Unknown, 1=Create, 2=Update, 3=Delete, 4=Enable, 5=Disable, 6=Start, 99=Other',
  activity_name STRING COMMENT 'The scheduled job activity name (e.g., Create, Enable, Start)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The actor (user or service) that created, modified, or triggered the scheduled job',
  category_name STRING COMMENT 'The OCSF category name: System Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 1 for System Activity',
  class_name STRING COMMENT 'The OCSF class name: Scheduled Job Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 1006 for Scheduled Job Activity',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device/host where the scheduled job is registered or executed',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or behavioral analysis',
  job STRUCT<cmd_line: STRING, created_time: TIMESTAMP, desc: STRING, file: STRUCT<name: STRING, path: STRING>, last_run_time: TIMESTAMP, name: STRING, next_run_time: TIMESTAMP, run_state: STRING, run_state_id: INT, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The scheduled job details: name, command line, schedule times, run state, and run-as user',
  message STRING COMMENT 'Human-readable description of the scheduled job event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: job names, command lines, run-as users - for persistence mechanism detection',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  risk_details STRING COMMENT 'Additional details about the risk level or risk factors',
  risk_level STRING COMMENT 'The risk level name (e.g., High, Medium, Low)',
  risk_level_id INT COMMENT 'The risk level ID: 0=Info, 1=Low, 2=Medium, 3=High, 4=Critical',
  risk_score INT COMMENT 'Numerical risk score from the detection source',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  start_time TIMESTAMP COMMENT 'The scheduled job execution start time',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the job execution status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Scheduled Job Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific scheduled job fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Script Activity (Class UID: 1009, Category: System Activity)
# Tracks script execution events for threat detection and insider threat investigation
# Commonly used for: PowerShell/bash script execution logs, EDR script telemetry, Windows ScriptBlock logging, AMSI events
# Reference: https://schema.ocsf.io/1.7.0/classes/script_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.script_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The script execution event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The script activity name (e.g., Execute). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The script activity ID: 0=Unknown, 1=Execute, 99=Other',
  activity_name STRING COMMENT 'The script activity name (e.g., Execute)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The process or user that executed the script',
  category_name STRING COMMENT 'The OCSF category name: System Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 1 for System Activity',
  class_name STRING COMMENT 'The OCSF class name: Script Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 1009 for Script Activity',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device/host where the script was executed',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked). For EDR/AMSI, indicates if script execution was permitted or blocked.',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or behavioral analysis',
  message STRING COMMENT 'Human-readable description of the script event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: script names, hashes, content - for threat hunting and IOC matching',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw script event log in its native format',
  script STRUCT<file: STRUCT<name: STRING, path: STRING>, hashes: ARRAY<STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>>, name: STRING, parent_uid: STRING, script_content: STRUCT<is_truncated: BOOLEAN, untruncated_size: INT, value: STRING>, type: STRING, type_id: INT, uid: STRING> COMMENT 'The script details: name, file path, content (with truncation flag), hashes, type (PowerShell/bash/etc)',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the script execution status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Script Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific script fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# SSH Activity (Class UID: 4007, Category: Network Activity)
# Tracks SSH connection, authentication, and session events
# Commonly used for: OpenSSH server logs, Linux auth logs, bastion host access logs, Cisco/Palo Alto SSH session logs
# Reference: https://schema.ocsf.io/1.7.0/classes/ssh_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.ssh_activity (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The SSH event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity_id INT COMMENT 'The SSH activity ID: 0=Unknown, 1=Open, 2=Close, 3=Reset, 4=Fail, 5=Refuse, 6=Traffic, 7=Listen, 99=Other',
  activity_name STRING COMMENT 'The SSH activity name (e.g., Open, Close, Reset)',
  app_name STRING COMMENT 'The SSH application or client name (e.g., OpenSSH, PuTTY)',
  auth_type STRING COMMENT 'The SSH authentication type name (e.g., Password, Public Key, Keyboard Interactive)',
  auth_type_id INT COMMENT 'The SSH authentication type ID: 0=Unknown, 1=Certificate Based, 2=GSSAPI, 3=Host Based, 4=Keyboard Interactive, 5=Password, 6=Public Key, 99=Other',
  category_name STRING COMMENT 'The OCSF category name: Network Activity',
  category_uid INT COMMENT 'The OCSF category unique identifier: 4 for Network Activity',
  class_name STRING COMMENT 'The OCSF class name: SSH Activity',
  class_uid INT COMMENT 'The OCSF class unique identifier: 4007 for SSH Activity',
  client_hassh STRUCT<algorithm: STRING, fingerprint: STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>> COMMENT 'The HASSH fingerprint of the SSH client: algorithm string (KEx;cipher;mac;compression) and fingerprint hash (algorithm_id=99 Other, algorithm=HASSH)',
  server_hassh STRUCT<algorithm: STRING, fingerprint: STRUCT<algorithm: STRING, algorithm_id: INT, value: STRING>> COMMENT 'The HASSH fingerprint of the SSH server: algorithm string (KEx;cipher;mac;compression) and fingerprint hash (algorithm_id=99 Other, algorithm=HASSH)',
  connection_info STRUCT<direction: STRING, direction_id: INT, flag_history: STRING, tcp_flags: INT, protocol_name: STRING, protocol_num: INT, protocol_ver: STRING, protocol_ver_id: INT, uid: STRING> COMMENT 'Connection details: protocol (SSH), direction, connection UID',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  dst_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The destination SSH server. Includes IP, port (typically 22), hostname.',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel or GeoIP',
  file STRUCT<name: STRING, path: STRING> COMMENT 'The SSH key file or known_hosts file involved in the event',
  message STRING COMMENT 'Human-readable description of the SSH event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: usernames, source IPs, SSH key fingerprints - for threat hunting',
  protocol_ver STRING COMMENT 'The SSH protocol version (e.g., SSH-2.0)',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw SSH log in its native format',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The SSH client (source). Includes client IP, hostname, geolocation.',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the SSH event status',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  traffic STRUCT<bytes: BIGINT, bytes_in: BIGINT, bytes_missed: BIGINT, bytes_out: BIGINT, chunks: BIGINT, chunks_in: BIGINT, chunks_out: BIGINT, packets: BIGINT, packets_in: BIGINT, packets_out: BIGINT> COMMENT 'SSH session traffic statistics: bytes and packets transferred in both directions',
  type_name STRING COMMENT 'The event type name, formatted as "SSH Activity: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific SSH fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# User Access Management (Class UID: 3005, Category: Identity & Access Management)
# Tracks permission grants, role assignments, and access policy changes for users
# Commonly used for: GitHub repo access grants, AWS IAM policy attachments, Azure RBAC role assignments, OAuth token issuance
# Reference: https://schema.ocsf.io/1.7.0/classes/user_access
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.user_access (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The user access event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The user access activity name (e.g., Assign Privileges, Revoke Privileges). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The user access activity ID: 0=Unknown, 1=Assign Privileges, 2=Revoke Privileges, 99=Other',
  activity_name STRING COMMENT 'The user access activity name (e.g., Assign Privileges, Revoke Privileges)',
  actor STRUCT<app_name: STRING, app_uid: STRING, authorizations: ARRAY<STRUCT<decision: STRING>>, idp: STRUCT<domain: STRING, name: STRING, protocol_name: STRING, tenant_uid: STRING, uid: STRING>, process: STRUCT<cmd_line: STRING, cpid: STRING, name: STRING, pid: INT, session: STRUCT<created_time: TIMESTAMP, credential_uid: STRING, expiration_reason: STRING, expiration_time: TIMESTAMP, is_mfa: BOOLEAN, is_remote: BOOLEAN, is_vpn: BOOLEAN, issuer: STRING, terminal: STRING, uid: STRING, uid_alt: STRING, uuid: STRING>, uid: STRING, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>>, user: STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING>> COMMENT 'The admin or service that performed the access management operation',
  api STRUCT<operation: STRING, request: STRUCT<data: VARIANT, uid: STRING>, response: STRUCT<code: INT, data: VARIANT, error: STRING, message: STRING>> COMMENT 'API call details for programmatic access management (e.g., GitHub API, AWS IAM API)',
  category_name STRING COMMENT 'The OCSF category name: Identity & Access Management',
  category_uid INT COMMENT 'The OCSF category unique identifier: 3 for Identity & Access Management',
  class_name STRING COMMENT 'The OCSF class name: User Access Management',
  class_uid INT COMMENT 'The OCSF class unique identifier: 3005 for User Access Management',
  cloud STRUCT<account: STRUCT<name: STRING, uid: STRING>, cloud_partition: STRING, project_uid: STRING, provider: STRING, region: STRING, zone: STRING> COMMENT 'Cloud provider context for cloud IAM access management events',
  disposition STRING COMMENT 'The disposition name (e.g., Allowed, Blocked)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from risk scoring or threat intelligence',
  message STRING COMMENT 'Human-readable description of the user access event',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: usernames, resource names, permission sets - for audit and access pattern analysis',
  privileges ARRAY<STRING> COMMENT 'The specific privileges granted or revoked from the user',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw event data in its native format',
  resource STRUCT<hostname: STRING, ip: STRING, name: STRING, uid: STRING> COMMENT 'The resource the user was granted or denied access to',
  severity STRING COMMENT 'The event severity name (e.g., Informational, Low, Medium, High, Critical)',
  severity_id INT COMMENT 'The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  src_endpoint STRUCT<domain: STRING, hostname: STRING, instance_uid: STRING, interface_name: STRING, interface_uid: STRING, ip: STRING, name: STRING, port: INT, svc_name: STRING, type: STRING, type_id: INT, uid: STRING, location: STRUCT<city: STRING, continent: STRING, country: STRING, lat: FLOAT, long: FLOAT, postal_code: STRING, region: STRING>, mac: STRING, subnet_uid: STRING, vpc_uid: STRING, zone: STRING> COMMENT 'The source endpoint (admin workstation or API caller)',
  status STRING COMMENT 'The event status name (e.g., Success, Failure)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the status or error',
  status_id INT COMMENT 'The event status ID: 0=Unknown, 1=Success, 2=Failure, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "User Access Management: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific access management fields that do not map to OCSF schema attributes',
  user STRUCT<full_name: STRING, has_mfa: BOOLEAN, name: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The user whose access is being granted, revoked, or modified')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Vulnerability Finding (Class UID: 2002, Category: Findings)
# Captures vulnerability scan results and CVE-based findings from security assessment tools
# Commonly used for: Qualys/Tenable/Rapid7 scan results, GitHub Dependabot alerts, container image vulnerability scans, SBOM analysis
# Reference: https://schema.ocsf.io/1.7.0/classes/vulnerability_finding
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.vulnerability_finding (
  dsl_id STRING COMMENT 'Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.',
  time TIMESTAMP COMMENT 'The vulnerability finding event time (required field)',
  action STRING COMMENT 'The action taken (e.g., Allowed, Denied)',
  action_id INT COMMENT 'The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other',
  activity STRING COMMENT 'The vulnerability finding activity name (e.g., Create, Update, Close). Normalized value based on activity_id.',
  activity_id INT COMMENT 'The vulnerability finding activity ID: 0=Unknown, 1=Create, 2=Update, 3=Close, 99=Other',
  activity_name STRING COMMENT 'The vulnerability finding activity name (e.g., Create, Update, Close)',
  category_name STRING COMMENT 'The OCSF category name: Findings',
  category_uid INT COMMENT 'The OCSF category unique identifier: 2 for Findings',
  class_name STRING COMMENT 'The OCSF class name: Vulnerability Finding',
  class_uid INT COMMENT 'The OCSF class unique identifier: 2002 for Vulnerability Finding',
  device STRUCT<created_time: TIMESTAMP, desc: STRING, domain: STRING, groups: ARRAY<STRUCT<name: STRING, privileges: STRING, type: STRING, uid: STRING>>, hostname: STRING, ip: STRING, is_compliant: BOOLEAN, is_managed: BOOLEAN, is_personal: BOOLEAN, is_trusted: BOOLEAN, name: STRING, region: STRING, risk_level: STRING, risk_level_id: INT, risk_score: INT, subnet: STRING, type: STRING, type_id: INT, uid: STRING> COMMENT 'The device/host where the vulnerability was discovered',
  disposition STRING COMMENT 'The disposition name (e.g., Detected, Corrected, No Action)',
  disposition_id INT COMMENT 'The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other',
  end_time TIMESTAMP COMMENT 'The end time of the vulnerability scan or finding window',
  enrichments ARRAY<STRUCT<data: VARIANT, desc: STRING, name: STRING, value: STRING>> COMMENT 'Additional enrichment data from threat intel (e.g., exploit availability, EPSS scores)',
  finding_info STRUCT<analytic: STRUCT<name: STRING, uid: STRING, category: STRING, desc: STRING, related_analytics: ARRAY<VARIANT>, type: STRING, type_id: INT, version: STRING>, attacks: ARRAY<STRUCT<sub_technique: STRUCT<name: STRING, uid: STRING, src_url: STRING>, tactic: STRUCT<name: STRING, uid: STRING, src_url: STRING>, tactics: ARRAY<STRUCT<name: STRING, uid: STRING, src_url: STRING>>, technique: STRUCT<name: STRING, uid: STRING, src_url: STRING>, version: STRING>>, created_time: TIMESTAMP, data_sources: STRING, desc: STRING, first_seen_time: TIMESTAMP, last_seen_time: TIMESTAMP, modified_time: TIMESTAMP, src_url: STRING, title: STRING, uid: STRING> COMMENT 'Finding details: title, description, scanner rule info, MITRE ATT&CK mappings, first/last seen timestamps',
  message STRING COMMENT 'Human-readable description of the vulnerability finding',
  metadata STRUCT<correlation_uid: STRING, event_code: STRING, log_level: STRING, log_name: STRING, log_provider: STRING, log_format: STRING, log_version: STRING, logged_time: TIMESTAMP, modified_time: TIMESTAMP, original_time: STRING, processed_time: TIMESTAMP, product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>, profiles: ARRAY<STRING>, log_source: STRING, sequence: INT, data_classifications: ARRAY<STRUCT<confidentiality: STRING, confidentiality_id: INT, category: STRING, category_id: INT, status: STRING, status_id: INT, uid: STRING, labels: ARRAY<VARIANT>>>, reporter: STRUCT<name: STRING, uid: STRING, org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>>, tags: VARIANT, tenant_uid: STRING, uid: STRING, version: STRING> COMMENT 'Event metadata including product info, timestamps, and unique identifiers',
  observables ARRAY<STRUCT<name: STRING, type: STRING, value: STRING>> COMMENT 'Observable artifacts: affected hostnames, IPs, package names - for patch prioritization and asset correlation',
  osint ARRAY<STRUCT<tlp: STRING, labels: ARRAY<STRING>, confidence: STRING, confidence_id: INT, uid: STRING, name: STRING>> COMMENT 'OCSF OSINT indicators associated with this event',
  raw_data VARIANT COMMENT 'The original raw vulnerability scan result in its native format',
  resources ARRAY<STRUCT<hostname: STRING, ip: STRING, name: STRING, uid: STRING>> COMMENT 'Resources affected by the vulnerability',
  severity STRING COMMENT 'The vulnerability severity name (e.g., Critical, High, Medium, Low, Informational)',
  severity_id INT COMMENT 'The vulnerability severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other',
  start_time TIMESTAMP COMMENT 'The start time of the vulnerability scan',
  status STRING COMMENT 'The finding status name (e.g., New, In Progress, Suppressed)',
  status_code STRING COMMENT 'The vendor-specific status or error code',
  status_detail STRING COMMENT 'Additional details about the vulnerability finding status',
  status_id INT COMMENT 'The finding status ID: 0=Unknown, 1=New, 2=In Progress, 3=Suppressed, 4=Resolved, 99=Other',
  timezone_offset INT COMMENT 'The timezone offset in minutes from UTC',
  type_name STRING COMMENT 'The event type name, formatted as "Vulnerability Finding: <activity_name>"',
  type_uid BIGINT COMMENT 'The event type unique identifier, calculated as class_uid * 100 + activity_id',
  unmapped VARIANT COMMENT 'Vendor-specific vulnerability fields that do not map to OCSF schema attributes',
  vulnerabilities ARRAY<STRUCT<cve: STRUCT<created_time: TIMESTAMP, cvss: ARRAY<STRUCT<base_score: FLOAT, overall_score: FLOAT, severity: STRING, src_url: STRING>>, uid: STRING>, desc: STRING, exploit_last_seen_time: TIMESTAMP, first_seen_time: TIMESTAMP, fix_available: BOOLEAN, is_exploit_available: BOOLEAN, is_fix_available: BOOLEAN>> COMMENT 'CVE details for each vulnerability: CVE ID, CVSS scores, description, exploit and fix availability')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")
# COMMAND ----------

# FTP Activity (Class UID: 4008, Category: Network Activity)
# Tracks FTP/SFTP file transfer operations including uploads, downloads, deletes, and directory listings
# Commonly used for: FTP server audit logs, SFTP transfer logs, file transfer gateway logs, DLP FTP monitoring
# Reference: https://schema.ocsf.io/1.7.0/classes/ftp_activity
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.ftp_activity (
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
  unmapped VARIANT COMMENT 'Vendor-specific FTP fields that do not map to OCSF schema attributes')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

# Incident Finding (Class UID: 2005, Category: Findings)
# Tracks security incident lifecycle: creation, updates, escalation, and closure across SIEM and SOAR platforms
# Commonly used for: Microsoft Sentinel incidents, Splunk SOAR cases, PagerDuty incidents, ServiceNow security incidents, XSOAR playbook results
# Reference: https://schema.ocsf.io/1.7.0/classes/incident_finding
spark.sql(f"""CREATE OR REPLACE TABLE `{catalog_name}`.`{gold_database}`.incident_finding (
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
  verdict_id INT COMMENT 'The incident verdict ID: 0=Unknown, 1=False Positive, 2=True Positive, 3=Disregard, 4=Suspicious, 5=Benign, 6=Test, 7=Insufficient Data, 8=Security Risk, 9=Managed Externally, 10=Duplicate, 99=Other')
USING delta
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.variantType-preview' = 'supported',
  'delta.feature.variantShredding-preview' = "supported",
  'delta.minReaderVersion' = '3',
  'delta.minWriterVersion' = '7')
""")

# COMMAND ----------

print("✅ All OCSF tables created.")
