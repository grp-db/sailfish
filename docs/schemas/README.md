# OCSF Gold Table Schemas

Single source of truth for all **26** OCSF 1.7.0 gold table schemas. The [OCSF DDL](../../notebooks/ddl/create_ocsf_tables.py) is kept in sync from these files via `vault/schema_lib.py`.

## System Activity

| Table | Class UID | Columns |
|-------|-----------|---------|
| [File System Activity](file_activity.md) | `1001` | 35 |
| [Kernel Extension Activity](kernel_extension_activity.md) | `1002` | 31 |
| [Process Activity](process_activity.md) | `1007` | 37 |
| [Scheduled Job Activity](scheduled_job_activity.md) | `1006` | 37 |
| [Script Activity](script_activity.md) | `1009` | 32 |

## Findings

| Table | Class UID | Columns |
|-------|-----------|---------|
| [Data Security Finding](data_security_finding.md) | `2006` | 51 |
| [Detection Finding](detection_finding.md) | `2004` | 50 |
| [Incident Finding](incident_finding.md) | `2005` | 58 |
| [Vulnerability Finding](vulnerability_finding.md) | `2002` | 35 |

## Identity & Access Management

| Table | Class UID | Columns |
|-------|-----------|---------|
| [Account Change](account_change.md) | `3001` | 36 |
| [Authentication](authentication.md) | `3002` | 43 |
| [Authorize Session](authorize_session.md) | `3003` | 40 |
| [Entity Management](entity_management.md) | `3004` | 38 |
| [Group Management](group_management.md) | `3006` | 37 |
| [User Access Management](user_access.md) | `3005` | 36 |

## Network Activity

| Table | Class UID | Columns |
|-------|-----------|---------|
| [DHCP Activity](dhcp_activity.md) | `4004` | 38 |
| [DNS Activity](dns_activity.md) | `4003` | 39 |
| [Email Activity](email_activity.md) | `4009` | 36 |
| [FTP Activity](ftp_activity.md) | `4008` | 41 |
| [HTTP Activity](http_activity.md) | `4002` | 40 |
| [Network Activity](network_activity.md) | `4001` | 39 |
| [SSH Activity](ssh_activity.md) | `4007` | 39 |

## Application Activity

| Table | Class UID | Columns |
|-------|-----------|---------|
| [API Activity](api_activity.md) | `6003` | 37 |
| [Datastore Activity](datastore_activity.md) | `6005` | 41 |
| [File Hosting Activity](file_hosting_activity.md) | `6006` | 33 |

## Uncategorized

| Table | Class UID | Columns |
|-------|-----------|---------|
| [Base Event](base_event.md) | `0` | 33 |
