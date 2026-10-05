# OCSF Numeric ID Reference

Quick reference for OCSF `*_id` fields used across tables. Use when mapping or decoding events in YAML or queries.

> **`activity_id` enums verified against the OCSF schema server (schema.ocsf.io) at version
> 1.7.0.** `type_uid` = `class_uid × 100 + activity_id`; `type_name` = `"<Class Name>: <activity_name>"`.
> When a source value doesn't map to a listed id, use `0` (Unknown) or `99` (Other) per the class.

---

## Common (multiple tables)

### action_id

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Allowed |
| 2 | Denied (or Blocked) |
| 3 | Observed |
| 4 | Modified |
| 99 | Other |

### user.type_id

User object `type_id` / `type` (top-level `user`, and nested `actor.user` / `actor.process.user`).

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | User |
| 2 | Admin |
| 3 | System |
| 4 | Service (service account) |
| 99 | Other |

An application / service principal / service account → `4` (Service) or `3` (System); an interactive admin → `2` (Admin). Keep the `type` string in sync with `type_id`.

### status_id

Event classes (System, IAM, Network, Application Activity):

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Success |
| 2 | Failure |
| 99 | Other |

Finding classes use a finding-lifecycle `status_id` instead — **not** Success/Failure.

Detection Finding (2004), Vulnerability Finding (2002), Data Security Finding (2006):

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | New |
| 2 | In Progress |
| 3 | Suppressed |
| 4 | Resolved |
| 5 | Archived |
| 6 | Deleted |
| 99 | Other |

Incident Finding (2005):

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | New |
| 2 | In Progress |
| 3 | On Hold |
| 4 | Resolved |
| 5 | Closed |
| 99 | Other |

### severity_id

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Informational |
| 2 | Low |
| 3 | Medium |
| 4 | High |
| 5 | Critical |
| 6 | Fatal |
| 99 | Other |

### disposition_id

Used in Network Activity, Authentication, File Activity, Process Activity, and others. Some tables use a subset.

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Allowed |
| 2 | Blocked |
| 3 | Quarantined |
| 4 | Isolated |
| 5 | Deleted |
| 6 | Dropped |
| 7 | Custom Action |
| 8 | Approved |
| 9 | Restored |
| 10 | Exonerated |
| 11 | Corrected |
| 12 | Partially Corrected |
| 13 | Uncorrected |
| 14 | Delayed |
| 15 | Detected |
| 16 | No Action |
| 17 | Logged |
| 18 | Tagged |
| 19 | Alert |
| 20 | Count |
| 21 | Reset |
| 22 | Captcha |
| 23 | Challenge |
| 24 | Access Revoked |
| 25 | Rejected |
| 26 | Unauthorized |
| 27 | Error |
| 99 | Other |

---

## activity_id (by class)

*`type_uid` = class_uid × 100 + activity_id*

### System Activity (category_uid 1)

#### File System Activity (class_uid 1001)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Read |
| 3 | Update |
| 4 | Delete |
| 5 | Rename |
| 6 | Set Attributes |
| 7 | Set Security |
| 8 | Get Attributes |
| 9 | Get Security |
| 10 | Encrypt |
| 11 | Decrypt |
| 12 | Mount |
| 13 | Unmount |
| 14 | Open |
| 99 | Other |

#### Kernel Extension Activity (class_uid 1002)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Load |
| 2 | Unload |
| 99 | Other |

#### Scheduled Job Activity (class_uid 1006)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Update |
| 3 | Delete |
| 4 | Enable |
| 5 | Disable |
| 6 | Start |
| 99 | Other |

#### Process Activity (class_uid 1007)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Launch |
| 2 | Terminate |
| 3 | Open |
| 4 | Inject |
| 5 | Set User ID |
| 99 | Other |

#### Script Activity (class_uid 1009)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Execute |
| 99 | Other |

### Findings (category_uid 2)

#### Vulnerability Finding (class_uid 2002)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Update |
| 3 | Close |
| 99 | Other |

#### Detection Finding (class_uid 2004)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Update |
| 3 | Close |
| 99 | Other |

#### Incident Finding (class_uid 2005)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Update |
| 3 | Close |
| 99 | Other |

#### Data Security Finding (class_uid 2006)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Update |
| 3 | Close |
| 4 | Suppressed |
| 99 | Other |

### Identity & Access Management (category_uid 3)

#### Account Change (class_uid 3001)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Enable |
| 3 | Password Change |
| 4 | Password Reset |
| 5 | Disable |
| 6 | Delete |
| 7 | Attach Policy |
| 8 | Detach Policy |
| 9 | Lock |
| 10 | MFA Factor Enable |
| 11 | MFA Factor Disable |
| 12 | Unlock |
| 99 | Other |

#### Authentication (class_uid 3002)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Logon |
| 2 | Logoff |
| 3 | Authentication Ticket |
| 4 | Service Ticket Request |
| 5 | Service Ticket Renew |
| 6 | Preauth |
| 7 | Account Switch |
| 99 | Other |

#### Authorize Session (class_uid 3003)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Assign Privileges |
| 2 | Assign Groups |
| 99 | Other |

#### Entity Management (class_uid 3004)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Read |
| 3 | Update |
| 4 | Delete |
| 5 | Move |
| 6 | Enroll |
| 7 | Unenroll |
| 8 | Enable |
| 9 | Disable |
| 10 | Activate |
| 11 | Deactivate |
| 12 | Suspend |
| 13 | Resume |
| 99 | Other |

#### User Access Management (class_uid 3005)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Assign Privileges |
| 2 | Revoke Privileges |
| 99 | Other |

#### Group Management (class_uid 3006)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Assign Privileges |
| 2 | Revoke Privileges |
| 3 | Add User |
| 4 | Remove User |
| 5 | Delete |
| 6 | Create |
| 7 | Add Subgroup |
| 8 | Remove Subgroup |
| 99 | Other |

### Network Activity (category_uid 4)

#### Network Activity (class_uid 4001)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Open |
| 2 | Close |
| 3 | Reset |
| 4 | Fail |
| 5 | Refuse |
| 6 | Traffic |
| 7 | Listen |
| 99 | Other |

#### HTTP Activity (class_uid 4002)

`activity_id` is the HTTP method.

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Connect |
| 2 | Delete |
| 3 | Get |
| 4 | Head |
| 5 | Options |
| 6 | Post |
| 7 | Put |
| 8 | Trace |
| 9 | Patch |
| 99 | Other |

#### DNS Activity (class_uid 4003)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Query |
| 2 | Response |
| 6 | Traffic |
| 99 | Other |

#### DHCP Activity (class_uid 4004)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Discover |
| 2 | Offer |
| 3 | Request |
| 4 | Decline |
| 5 | Ack |
| 6 | Nak |
| 7 | Release |
| 8 | Inform |
| 9 | Expire |
| 99 | Other |

#### SSH Activity (class_uid 4007)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Open |
| 2 | Close |
| 3 | Reset |
| 4 | Fail |
| 5 | Refuse |
| 6 | Traffic |
| 7 | Listen |
| 99 | Other |

#### FTP Activity (class_uid 4008)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Put |
| 2 | Get |
| 3 | Poll |
| 4 | Delete |
| 5 | Rename |
| 6 | List |
| 99 | Other |

#### Email Activity (class_uid 4009)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Send |
| 2 | Receive |
| 3 | Scan |
| 4 | Trace |
| 5 | MTA Relay |
| 99 | Other |

### Application Activity (category_uid 6)

#### API Activity (class_uid 6003)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Create |
| 2 | Read |
| 3 | Update |
| 4 | Delete |
| 99 | Other |

#### Datastore Activity (class_uid 6005)

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Read |
| 2 | Update |
| 3 | Connect |
| 4 | Query |
| 5 | Write |
| 6 | Create |
| 7 | Delete |
| 8 | List |
| 9 | Encrypt |
| 10 | Decrypt |
| 99 | Other |

#### File Hosting Activity (class_uid 6006)

> OCSF names this class `file_hosting` (the repo slug is `file_hosting_activity`). The gold
> table name must match the OCSF class — see the naming note in `5-gold-tables.md`.

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | Upload |
| 2 | Download |
| 3 | Update |
| 4 | Delete |
| 5 | Rename |
| 6 | Copy |
| 7 | Move |
| 8 | Restore |
| 9 | Preview |
| 10 | Lock |
| 11 | Unlock |
| 12 | Share |
| 13 | Unshare |
| 14 | Open |
| 15 | Sync |
| 16 | Unsync |
| 17 | Access Check |
| 99 | Other |

---

## DNS-specific

### rcode_id (DNS response code)

| ID | Name |
|----|------|
| 0 | NoError (success) |
| 1 | FormErr |
| 2 | ServFail |
| 3 | NXDomain (domain not found) |
| 4 | NotImp |
| 5 | Refused |
| 99 | Other |

---

## Authentication-specific

### auth_protocol_id

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | NTLM |
| 2 | Kerberos |
| 3 | Digest |
| 4 | OpenID |
| 5 | SAML |
| 6 | OAuth |
| 7 | SSO |
| 8 | CHAP |
| 9 | PAP |
| 10 | RADIUS |
| 11 | LDAP |
| 99 | Other |

### logon_type_id (Windows)

| ID | Name |
|----|------|
| 0 | Unknown |
| 2 | Interactive |
| 3 | Network |
| 4 | Batch |
| 5 | Service |
| 7 | Unlock |
| 8 | NetworkCleartext |
| 9 | NewCredentials |
| 10 | RemoteInteractive |
| 11 | CachedInteractive |
| 99 | Other |

---

## Process Activity–specific

### injection_type_id

| ID | Name |
|----|------|
| 0 | Unknown |
| 1 | CreateRemoteThread |
| 2 | QueueUserAPC |
| 3 | SetWindowsHookEx |
| 4 | Process Hollowing |
| 5 | AppInit DLLs |
| 99 | Other |

---

## OCSF category_uid (high-level)

| UID | Category |
|-----|----------|
| 1 | System Activity |
| 2 | Findings |
| 3 | Identity & Access Management |
| 4 | Network Activity |
| 5 | Discovery |
| 6 | Application Activity |
| 7 | Remediation |

## OCSF class_uid (the 25 tables in this repo)

| UID | Class | Category |
|-----|-------|----------|
| 1001 | File System Activity | System |
| 1002 | Kernel Extension Activity | System |
| 1006 | Scheduled Job Activity | System |
| 1007 | Process Activity | System |
| 1009 | Script Activity | System |
| 2002 | Vulnerability Finding | Findings |
| 2004 | Detection Finding | Findings |
| 2005 | Incident Finding | Findings |
| 2006 | Data Security Finding | Findings |
| 3001 | Account Change | IAM |
| 3002 | Authentication | IAM |
| 3003 | Authorize Session | IAM |
| 3004 | Entity Management | IAM |
| 3005 | User Access Management | IAM |
| 3006 | Group Management | IAM |
| 4001 | Network Activity | Network |
| 4002 | HTTP Activity | Network |
| 4003 | DNS Activity | Network |
| 4004 | DHCP Activity | Network |
| 4007 | SSH Activity | Network |
| 4008 | FTP Activity | Network |
| 4009 | Email Activity | Network |
| 6003 | API Activity | Application |
| 6005 | Datastore Activity | Application |
| 6006 | File Hosting Activity | Application |
