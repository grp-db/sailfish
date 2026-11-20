# Databricks notebook source
"""
Sailfish — OCSF Column Comment Backfill

Propagates column descriptions to existing OCSF gold tables using ALTER TABLE.
Non-destructive — no schema changes, no data movement, safe to run at any time.

Use this when:
  - PRD tables were created before COMMENT definitions were added to create_ocsf_tables.py
  - A column description was updated in the DDL and needs to be pushed to live tables
  - You want to verify/refresh comments after a schema migration

Covers:
  - Root-level scalar columns shared across OCSF tables
  - All common struct columns (actor, api, cloud, device, src_endpoint, dst_endpoint,
    user, connection_info, finding_info, session, etc.)
  - metadata struct sub-fields (dot-notation supported by Delta)
  - Table-specific scalar columns (auth fields, DNS, DHCP, email, findings, etc.)

Columns absent from a given table are silently skipped (UNRESOLVED_COLUMN is caught).
"""

# COMMAND ----------

dbutils.widgets.text("catalog_name", "sailfish", "Catalog")
dbutils.widgets.text("gold_database", "ocsf", "Gold Database")

# COMMAND ----------

_cat  = dbutils.widgets.get("catalog_name").strip()
_gold = dbutils.widgets.get("gold_database").strip()

print(f"Catalog:  {_cat}")
print(f"Database: {_gold}")

# COMMAND ----------

_ALL_OCSF_TABLES = {
    'account_change', 'api_activity', 'authentication', 'authorize_session', 'base_event',
    'data_security_finding', 'datastore_activity', 'detection_finding',
    'dhcp_activity', 'dns_activity', 'email_activity', 'entity_management',
    'file_activity', 'file_hosting_activity', 'ftp_activity', 'group_management',
    'http_activity', 'incident_finding', 'kernel_extension_activity', 'network_activity',
    'process_activity', 'scheduled_job_activity', 'script_activity', 'ssh_activity',
    'user_access', 'vulnerability_finding',
}

# Comments for fields present in ALL 26 OCSF tables.
# Dot-notation addresses nested STRUCT sub-fields (Delta supports ALTER COLUMN on these).
_COMMON_COMMENTS = {
    # ── Universal root columns ──────────────────────────────────────────────
    "dsl_id":           "Unique ID generated and maintained by Databricks Security Lakehouse for data lineage from ingestion throughout all medallion layers.",
    "time":             "The normalized event timestamp (required OCSF field).",
    "class_uid":        "The OCSF class unique identifier (e.g., 3002 for Authentication, 4001 for Network Activity).",
    "class_name":       "The OCSF class name corresponding to class_uid.",
    "category_uid":     "The OCSF category unique identifier (0=Uncategorized, 1=System, 2=Findings, 3=IAM, 4=Network, 6=Application).",
    "category_name":    "The OCSF category name corresponding to category_uid.",
    "severity":         "The event severity name: Unknown, Informational, Low, Medium, High, Critical, Fatal.",
    "severity_id":      "The event severity ID: 0=Unknown, 1=Informational, 2=Low, 3=Medium, 4=High, 5=Critical, 6=Fatal, 99=Other.",
    "status":           "The event outcome name (e.g., Success, Failure, Unknown, Other).",
    "status_id":        "The event outcome ID: 0=Unknown, 1=Success, 2=Failure, 99=Other.",
    "status_code":      "The vendor-specific status or error code returned by the source system.",
    "status_detail":    "Additional details about the event status or outcome.",
    "action":           "The action taken by the system or policy (e.g., Allowed, Denied).",
    "action_id":        "The action ID: 0=Unknown, 1=Allowed, 2=Denied, 3=Observed, 4=Modified, 99=Other.",
    "disposition":      "The disposition name describing the outcome (e.g., Detected, Blocked, Allowed).",
    "disposition_id":   "The disposition ID: 0=Unknown, 1=Allowed, 2=Blocked, 3=Quarantined, 4=Isolated, 5=Deleted, 6=Dropped, 7=Custom Action, 8=Approved, 9=Restored, 10=Exonerated, 11=Corrected, 12=Partially Corrected, 13=Uncorrected, 14=Delayed, 15=Detected, 16=No Action, 17=Logged, 18=Tagged, 19=Alert, 20=Count, 21=Reset, 22=Captcha, 23=Challenge, 24=Access Revoked, 25=Rejected, 26=Unauthorized, 27=Error, 99=Other.",
    "message":          "Human-readable description of the event.",
    "activity_name":    "The activity name describing what occurred, normalized from activity_id.",
    "activity_id":      "The activity type ID; values are OCSF class-specific (see schema.ocsf.io for the specific class).",
    "type_name":        "The event type name, formatted as 'ClassName: ActivityName'.",
    "type_uid":         "The event type UID, computed as class_uid * 100 + activity_id.",
    "timezone_offset":  "The event timezone offset in minutes from UTC.",
    "start_time":       "The start time of the event window or session.",
    "end_time":         "The end time of the event window or session.",
    "raw_data":         "The original raw event in its native format, preserved before OCSF normalization.",
    "unmapped":         "Vendor-specific fields that do not map to standard OCSF schema attributes.",
    "enrichments":      "Additional enrichment data appended during normalization (e.g., threat intel, geolocation, asset context).",
    "observables":      "Observable artifacts extracted from this event for cross-event correlation (e.g., IPs, hostnames, file hashes).",
    "osint":            "Open-source threat intelligence indicators associated with this event.",
    # ── metadata struct sub-fields ──────────────────────────────────────────
    "metadata.log_name":            "The source log name identifying the originating log stream (e.g., ActiveDirectory, CrowdstrikeEDR, Zeek).",
    "metadata.log_provider":        "The vendor providing the log (e.g., Microsoft, Zscaler, Palo Alto Networks, CrowdStrike).",
    "metadata.log_source":          "The pipeline-assigned source identifier (e.g., Cribl source tag).",
    "metadata.log_level":           "The verbosity level of the original log entry (e.g., INFO, WARN, ERROR).",
    "metadata.log_format":          "The format of the original log (e.g., JSON, CEF, LEEF, CSV).",
    "metadata.log_version":         "The version of the source log schema or format.",
    "metadata.uid":                 "The unique identifier for this specific event record.",
    "metadata.correlation_uid":     "Identifier linking correlated events (e.g., session ID, request chain ID, transaction ID).",
    "metadata.event_code":          "The vendor-specific event code, rule ID, or event type string.",
    "metadata.logged_time":         "The timestamp when the event was logged by the source system.",
    "metadata.processed_time":      "The timestamp when Sailfish processed and normalized this event.",
    "metadata.modified_time":       "The timestamp when this event record was last modified.",
    "metadata.original_time":       "The raw time string from the original log before timestamp normalization.",
    "metadata.sequence":            "The event sequence number within a batch or session, used for ordering.",
    "metadata.version":             "The OCSF schema version this event conforms to (e.g., 1.7.0).",
    "metadata.tenant_uid":          "The tenant or Databricks workspace identifier.",
    "metadata.product.name":        "The source product name (e.g., Azure Active Directory, Okta Identity Engine).",
    "metadata.product.vendor_name": "The source product vendor name.",
    "metadata.product.version":     "The source product version.",
    "metadata.reporter.name":       "The reporting system name (e.g., the Sailfish pipeline name or SDP graph name).",
    "metadata.reporter.uid":        "The unique identifier of the reporting system.",
    "metadata.reporter.org.name":   "The organization name of the reporting system.",
    "metadata.reporter.org.uid":    "The organization UID of the reporting system.",
    # ── Common struct columns ────────────────────────────────────────────────
    "metadata":          "Event metadata including product info, log source, timestamps, and unique event identifiers.",
    "actor":             "The actor (user, process, or service) that performed the action.",
    "api":               "API call details including operation name, request/response service, and unique request identifier.",
    "cloud":             "Cloud provider context for the event (provider, region, account, project, zone).",
    "device":            "The device or endpoint where the event occurred (OS, hardware, compliance status).",
    "src_endpoint":      "The source endpoint (client IP, hostname, port) that initiated the activity.",
    "dst_endpoint":      "The destination endpoint (service host, IP, port) for the activity.",
    "user":              "The user account associated with the event.",
    "connection_info":   "Network connection details: protocol, direction, boundary, session UID.",
    "finding_info":      "Finding details: title, description, rule info, MITRE ATT&CK mappings, timestamps.",
    "session":           "Session information including creation time, expiration, and session attributes.",
    "service":           "The service or application being authenticated to.",
    "resource":          "The resource being accessed (e.g., S3 bucket, database, API endpoint, network device).",
    "resources":         "Resources accessed or affected by the API call.",
    "policy":            "The policy that was evaluated or applied to this event.",
    "policies":          "IAM policies attached or detached from the account.",
    "process":           "The process details: name, PID, command line, parent PID, user, session info.",
    "file":              "The file involved in the event (name, path, extension, size, hashes, permissions).",
    "http_request":      "HTTP request details: method, URL, headers, user-agent.",
    "http_response":     "HTTP response details: status code, content-type, latency.",
    "traffic":           "Network traffic statistics: bytes and packets sent and received.",
    "tls":               "TLS/SSL session details: version, cipher suite, certificate, JA3/JA3S fingerprints.",
    # ── Near-universal scalar fields ─────────────────────────────────────────
    "activity":          "The activity name describing what occurred, normalized from activity_id.",
    "app_name":          "The application name that generated the event.",
    "privileges":        "The specific privileges or permissions involved in the event.",
    "is_alert":          "Indicates whether this finding was promoted to an alert.",
    # ── Findings fields ──────────────────────────────────────────────────────
    "confidence":        "The confidence level of the finding (e.g., High, Medium, Low).",
    "confidence_id":     "The confidence ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 99=Other.",
    "confidence_score":  "Numerical confidence score (0-100) from the detection source.",
    "impact":            "The impact level of the finding (e.g., High, Medium, Low).",
    "impact_id":         "The impact ID: 0=Unknown, 1=Low, 2=Medium, 3=High, 99=Other.",
    "impact_score":      "Numerical impact score from the detection source.",
    "risk_level":        "The risk level name (e.g., High, Medium, Low).",
    "risk_level_id":     "The risk level ID: 0=Info, 1=Low, 2=Medium, 3=High, 4=Critical.",
    "risk_score":        "Numerical risk score from the detection source.",
    "risk_details":      "Additional details about the risk level or risk factors.",
    "evidences":         "Evidence artifacts supporting the detection (rules matched, indicators triggered).",
    "remediations":      "Recommended remediation steps and knowledge base references.",
    "vulnerabilities":   "CVE details for each vulnerability: CVE ID, CVSS scores, description, exploit and fix availability.",
    "databucket":        "The cloud storage bucket (S3, GCS, ADLS) involved in the finding, including encryption and public access status.",
    "database":          "The database involved in the data security finding.",
    "table":             "The database table involved in the data security finding.",
    # ── IAM / Identity fields ─────────────────────────────────────────────────
    "entity":            "The managed entity before the change (repo, org, app, resource, service account).",
    "entity_result":     "The managed entity after the change (new state).",
    "user_result":       "The user account after the change (new state).",
    "group":             "The group being managed (name, type, privileges, unique identifier).",
    "access_list":       "The list of permissions or access rights on the entity.",
    "access_mask":       "The Windows access mask indicating requested permissions on the entity.",
    # ── Authentication fields ─────────────────────────────────────────────────
    "is_mfa":            "Indicates whether multi-factor authentication was used.",
    "is_remote":         "Indicates whether the authentication was from a remote location.",
    "auth_protocol":     "The authentication protocol (e.g., NTLM, Kerberos, SAML, OAUTH 2.0).",
    "auth_protocol_id":  "The authentication protocol ID: 0=Unknown, 1=NTLM, 2=Kerberos, 3=Digest, 4=OpenID, 5=SAML, 6=OAUTH 2.0, 7=PAP, 8=CHAP, 9=EAP, 10=RADIUS, 11=Basic Authentication, 12=LDAP, 99=Other.",
    "auth_type":         "The SSH authentication type name (e.g., Password, Public Key, Keyboard Interactive).",
    "auth_type_id":      "The SSH authentication type ID: 0=Unknown, 1=Certificate Based, 2=GSSAPI, 3=Host Based, 4=Keyboard Interactive, 5=Password, 6=Public Key, 99=Other.",
    "auth_factors":      "Authentication factors used (e.g., password, MFA token, biometric).",
    "logon_type":        "The logon type name (e.g., Interactive, Network, OS Service).",
    "logon_type_id":     "The Windows logon type ID: 0=Unknown, 1=System, 2=Interactive, 3=Network, 4=Batch, 5=OS Service, 7=Unlock, 8=Network Cleartext, 9=New Credentials, 10=Remote Interactive, 11=Cached Interactive, 12=Cached Remote Interactive, 13=Cached Unlock, 99=Other.",
    # ── DNS fields ───────────────────────────────────────────────────────────
    "query":             "DNS query details: hostname (FQDN queried), type (A/AAAA/CNAME/MX/TXT/etc), class (usually IN), opcode.",
    "answers":           "DNS response answers: class, type (A/AAAA/CNAME/MX/TXT), rdata (resolved data), ttl.",
    "rcode":             "DNS response code name (e.g., NoError, NXDomain, Refused).",
    "rcode_id":          "DNS response code ID: 0=NoError, 1=FormError, 2=ServError, 3=NXDomain, 4=NotImp, 5=Refused, 99=Other (full list: ocsf-ids.md).",
    # ── DHCP fields ──────────────────────────────────────────────────────────
    "is_renewal":        "Indicates whether this is a DHCP lease renewal (true) or new assignment (false).",
    "lease_dur":         "The DHCP lease duration in seconds.",
    "transaction_uid":   "The DHCP transaction ID (xid) correlating request and response.",
    # ── Email fields ─────────────────────────────────────────────────────────
    "email":             "The email details: recipient address, subject, sender, attachments, and security headers.",
    "direction":         "The email direction name (e.g., Inbound, Outbound, Internal).",
    "direction_id":      "The email direction ID: 0=Unknown, 1=Inbound, 2=Outbound, 3=Internal, 99=Other.",
    "protocol_name":     "The email protocol name (e.g., SMTP, IMAP, POP3).",
    "message_trace_uid": "The unique message trace ID for correlating email delivery events end-to-end.",
    # ── HTTP / Web fields ─────────────────────────────────────────────────────
    "http_cookies":      "HTTP cookies sent/received. Includes security flags (httpOnly, secure, samesite).",
    "firewall_rule":     "Web application firewall (WAF) rule that matched this request.",
    "url":               "The URL associated with the network connection (for HTTP proxy or web gateway logs).",
    # ── System Activity fields ────────────────────────────────────────────────
    "script":            "The script details: name, file path, content (with truncation flag), hashes, type (PowerShell/bash/etc).",
    "module":            "Module or DLL loaded by the process: file path, load address, load type.",
    "driver":            "The kernel extension or driver file that was loaded/unloaded (path and filename).",
    "file_diff":         "The file content changes (diff) for file integrity monitoring.",
    "component":         "The system component that generated the event (e.g., kernel, filesystem driver).",
    "exit_code":         "The process exit code (0=success, non-zero=error).",
    "requested_permissions": "The access rights or permissions requested for the process.",
    "injection_type":    "The code injection technique used (e.g., Remote Thread, Load Library, Queue APC).",
    "injection_type_id": "The injection type ID: 0=Unknown, 1=Remote Thread, 2=Load Library, 3=Queue APC, 99=Other.",
    # ── Application Activity fields ───────────────────────────────────────────
    "type":              "The datastore type name (e.g., Database, Databucket, Table).",
    "type_id":           "The datastore type ID: 0=Unknown, 1=Database, 2=Databucket, 3=Table, 99=Other.",
    # ── Miscellaneous fields ──────────────────────────────────────────────────
    "job":               "The scheduled job details: name, command line, schedule times, run state, and run-as user.",
    "comment":           "A human-readable comment or description associated with the entity management action.",
    "protocol_ver":      "The SSH protocol version (e.g., SSH-2.0).",
    "client_hassh":      "The HASSH fingerprint of the SSH client: algorithm string (KEx;cipher;mac;compression) and fingerprint hash.",
    "server_hassh":      "The HASSH fingerprint of the SSH server: algorithm string (KEx;cipher;mac;compression) and fingerprint hash.",
}

# Finding classes use a finding-lifecycle status_id (New / In Progress / ...), not the event
# outcome (Success / Failure) in _COMMON_COMMENTS. These override the common entries per table.
_FINDING_STATUS = {
    "status":    "The finding status name (e.g., New, In Progress, Suppressed, Resolved).",
    "status_id": "The finding status ID: 0=Unknown, 1=New, 2=In Progress, 3=Suppressed, 4=Resolved, 5=Archived, 6=Deleted, 99=Other.",
}
_TABLE_OVERRIDES = {
    "detection_finding":     _FINDING_STATUS,
    "vulnerability_finding": _FINDING_STATUS,
    "data_security_finding": _FINDING_STATUS,
    "incident_finding": {
        "status":    "The incident status name (e.g., New, In Progress, On Hold, Resolved, Closed).",
        "status_id": "The incident status ID: 0=Unknown, 1=New, 2=In Progress, 3=On Hold, 4=Resolved, 5=Closed, 99=Other.",
    },
    # Same text as docs/schemas/base_event.md, so the backfill doesn't replace it with the generic comment.
    "base_event": {
        "activity_id":   "The Base Event activity ID: 0=Unknown, 99=Other (describe the activity in activity_name)",
        "activity_name": "The activity name; for activity_id 99 (Other), the source-specific activity",
        "type_name":     "The event type name: the type_uid caption, Base Event: Unknown (0) or Base Event: Other (99)",
        "type_uid":      "The event type unique identifier, calculated as class_uid * 100 + activity_id (0=Unknown, 99=Other)",
        "unmapped":      "Source fields that do not map to OCSF attributes; for non-OCSF data this typically holds the parsed payload",
    },
}

# COMMAND ----------

def _q(s):
    return str(s).replace("'", "''")

errors = []

# Tables not created yet (e.g. a class added after this environment was built) are skipped,
# not reported as errors; create them first (see the create_ocsf_tables.py header).
_existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN `{_cat}`.`{_gold}`").collect()}
_present = sorted(_ALL_OCSF_TABLES & _existing)
if _ALL_OCSF_TABLES - _existing:
    print(f"Skipping table(s) not created yet: {', '.join(sorted(_ALL_OCSF_TABLES - _existing))}\n")
print(f"Updating column comments across {len(_present)} tables...\n")

for tbl in _present:
    fq = f"`{_cat}`.`{_gold}`.{tbl}"
    print(f"── {tbl}")
    for fname, comment in {**_COMMON_COMMENTS, **_TABLE_OVERRIDES.get(tbl, {})}.items():
        try:
            spark.sql(f"ALTER TABLE {fq} ALTER COLUMN {fname} COMMENT '{_q(comment)}'")
            print(f"     {fname}")
        except Exception as e:
            msg = str(e)
            if "UNRESOLVED_COLUMN" in msg or "cannot resolve" in msg.lower() or "field" in msg.lower():
                print(f"  --  {fname} (not in this table)")
            else:
                errors.append((tbl, fname, msg))
                print(f"  !! {fname}: {msg}")

if errors:
    print(f"\n⚠️  {len(errors)} unexpected error(s):")
    for t, f, e in errors:
        print(f"    {t}.{f}: {e}")
else:
    print(f"\n✅ Column comments updated on all {len(_present)} tables.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table Descriptions
# MAGIC
# MAGIC Sets the OCSF 1.7 table-level description for each of the 26 OCSF gold tables.

# COMMAND ----------

_TABLE_COMMENTS = {

    # ── System Activity (category_uid: 1) ─────────────────────────────────────

    "file_activity": (
        "OCSF System Activity (class 1001) — File System Activity. "
        "Reports file and directory operations performed by processes: create, read, update, delete, rename, move, copy, encrypt, decrypt, and permission changes."
    ),
    "scheduled_job_activity": (
        "OCSF System Activity (class 1006) — Scheduled Job Activity. "
        "Documents lifecycle events for scheduled tasks, cron jobs, and automation workflows: creation, modification, deletion, and execution."
    ),
    "process_activity": (
        "OCSF System Activity (class 1007) — Process Activity. "
        "Reports when a process launches, injects, opens, or terminates another process, successful or otherwise."
    ),
    "kernel_extension_activity": (
        "OCSF System Activity (class 1002) — Kernel Extension Activity. "
        "Reports when a driver or kernel extension is loaded or unloaded, including kernel modules (LKM), macOS system extensions, and Windows device drivers."
    ),
    "script_activity": (
        "OCSF System Activity (class 1009) — Script Activity. "
        "Reports when a process executes a script, covering PowerShell, bash, Python, VBScript, and macro-enabled documents."
    ),

    # ── Findings (category_uid: 2) ────────────────────────────────────────────

    "vulnerability_finding": (
        "OCSF Findings (class 2002) — Vulnerability Finding. "
        "Reports weaknesses in information systems, security procedures, or controls that could be exploited, applied when security controls detect vulnerabilities requiring assessment or remediation."
    ),
    "detection_finding": (
        "OCSF Findings (class 2004) — Detection Finding. "
        "Reports detections or alerts generated by security products using correlation engines, detection engines, or other methodologies, including MITRE ATT&CK mappings and evidence artifacts."
    ),
    "data_security_finding": (
        "OCSF Findings (class 2006) — Data Security Finding. "
        "Reports detections or alerts from DLP, data classification, and secrets management tools that identify sensitive data access, exposure, or policy violations."
    ),
    "incident_finding": (
        "OCSF Findings (class 2005) — Incident Finding. "
        "Reports security incident lifecycle events — creation, updates, and closure — aggregating associated detection findings and alerts with verdict, priority, assignee, and linked tickets."
    ),

    # ── Identity & Access Management (category_uid: 3) ───────────────────────

    "account_change": (
        "OCSF Identity & Access Management (class 3001) — Account Change. "
        "Reports user account management activities: creation, modification, deletion, password resets, MFA adjustments, and account locking/unlocking."
    ),
    "authentication": (
        "OCSF Identity & Access Management (class 3002) — Authentication. "
        "Reports authentication session activities including logon and logoff attempts and their outcomes, covering authentication protocol (NTLM, Kerberos, SAML, OAuth), MFA usage, and logon type."
    ),
    "authorize_session": (
        "OCSF Identity & Access Management (class 3003) — Authorize Session. "
        "Documents privileges or groups assigned to a new user session, typically occurring at login time, including privilege escalation and token issuance events."
    ),
    "entity_management": (
        "OCSF Identity & Access Management (class 3004) — Entity Management. "
        "Reports CRUD activities on managed entities such as service accounts, OAuth clients, API keys, repositories, applications, and other machine identities."
    ),
    "user_access": (
        "OCSF Identity & Access Management (class 3005) — User Access Management. "
        "Reports management updates to a user's privileges, encompassing permission grants, revocations, and role assignments."
    ),
    "group_management": (
        "OCSF Identity & Access Management (class 3006) — Group Management. "
        "Reports management updates to a group including membership changes and permission assignments such as adding and removing users and subgroups."
    ),

    # ── Network Activity (category_uid: 4) ────────────────────────────────────

    "network_activity": (
        "OCSF Network Activity (class 4001) — Network Activity. "
        "Reports network connection and traffic activity including connection lifecycle (open, close, traffic, reset), src/dst endpoints, protocol, bytes/packets, and policy action."
    ),
    "http_activity": (
        "OCSF Network Activity (class 4002) — HTTP Activity. "
        "Reports HTTP connection and traffic information from web proxies and application gateways, including method, URL, user-agent, response code, and detected threats."
    ),
    "dns_activity": (
        "OCSF Network Activity (class 4003) — DNS Activity. "
        "Reports DNS queries and answers as seen on the network, including queried hostname, record type, response code, and resolved answers."
    ),
    "dhcp_activity": (
        "OCSF Network Activity (class 4004) — DHCP Activity. "
        "Reports MAC-to-IP assignment via DHCP, capturing lease request, offer, acknowledgement, and renewal events used for IP-to-hostname and IP-to-MAC correlation."
    ),
    "ftp_activity": (
        "OCSF Network Activity (class 4008) — FTP Activity. "
        "Reports FTP and SFTP file transfer operations including uploads (Put), downloads (Get), deletes, renames, polls, and directory listings, along with server return codes and connection type (active/passive)."
    ),
    "ssh_activity": (
        "OCSF Network Activity (class 4007) — SSH Activity. "
        "Reports remote client connections to a server using the SSH protocol, including authentication method, protocol version, client/server HASSH fingerprints, and session outcome."
    ),
    "email_activity": (
        "OCSF Network Activity (class 4009) — Email Activity. "
        "Reports SMTP protocol and email activities including sender, recipients, subject, attachments, SPF/DKIM/DMARC results, spam/phishing verdicts, and policy actions across inbound, outbound, and internal flows."
    ),

    # ── Application Activity (category_uid: 6) ────────────────────────────────

    "api_activity": (
        "OCSF Application Activity (class 6003) — API Activity. "
        "Reports general CRUD API activities capturing detailed information about API calls and their outcomes within cloud and application environments, including the operation, caller identity, source IP, and result."
    ),
    "datastore_activity": (
        "OCSF Application Activity (class 6005) — Datastore Activity. "
        "Reports general activities (read, update, query, delete, schema change, etc.) affecting datastores or data within those datastores, including the object accessed, bytes returned, and actor identity."
    ),
    "file_hosting_activity": (
        "OCSF Application Activity (class 6006) — File Hosting Activity. "
        "Documents actions performed by file management applications and cloud file sharing services: uploads, downloads, deletes, copies, moves, and sharing/permission changes."
    ),

    # ── Uncategorized (category_uid: 0) ───────────────────────────────────────

    "base_event": (
        "OCSF Uncategorized (class 0) — Base Event. "
        "Generic catch-all for events that do not fit any other OCSF class, or that are deliberately landed outside the event classes (non-OCSF data): common OCSF envelope fields plus the source payload in unmapped."
    ),
}

# COMMAND ----------

def _q(s):
    return str(s).replace("'", "''")

_existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN `{_cat}`.`{_gold}`").collect()}
print("Setting table descriptions...\n")
_tbl_errors = []
for tbl, comment in sorted(_TABLE_COMMENTS.items()):
    if tbl not in _existing:
        print(f"  --  {tbl} (not created yet, skipped)")
        continue
    fq = f"`{_cat}`.`{_gold}`.`{tbl}`"
    try:
        spark.sql(f"COMMENT ON TABLE {fq} IS '{_q(comment)}'")
        print(f"  ✅ {tbl}")
    except Exception as e:
        _tbl_errors.append((tbl, str(e)))
        print(f"  ⚠️  {tbl}: {e}")

if _tbl_errors:
    print(f"\n⚠️  {len(_tbl_errors)} table(s) failed:")
    for t, e in _tbl_errors:
        print(f"    {t}: {e}")
else:
    print(f"\n✅ Table descriptions set on all {len(set(_TABLE_COMMENTS) & _existing)} tables.")
