# Genie Starter Prompts

Copy-paste questions to ask **Databricks Genie** about your OCSF gold tables. They're the fastest
way to get value out of a Sailfish deployment — you ask in plain English, Genie writes and runs the
SQL against your normalized security data.

**Prerequisite:** a Genie Agent scoped to your OCSF gold tables (the `ocsf` schema, e.g.
`sailfish.ocsf.*`). Attach the tables you care about (or all 26), then paste any prompt below.

**Notes**
- These are **source-agnostic** — they work against the OCSF schema regardless of which vendor logs
  you ingested (Okta, CrowdStrike, CloudTrail, Zscaler, …), because every source normalizes to the
  same gold tables.
- Adjust the **time windows** ("last 24 hours", "last 7 days") to your needs.
- Genie answers best when the Agent is scoped to the specific tables a question is about — start
  broad for orientation, then narrow for hunting.

---

## 1 · Orientation — what do I have?

- List the OCSF gold tables available and describe what security events each one captures.
- How many events landed in each table over the last 24 hours, and which sources produced them?
- Which log sources are feeding the lakehouse, and when did each one last send an event?
- Show the daily event volume per OCSF category over the last 30 days.

## 2 · Authentication & identity

_Tables: `authentication`, `authorize_session`, `account_change`, `user_access`, `group_management`, `entity_management`_

- Show failed authentication attempts by user over the last 7 days, most failures first.
- Which source IPs had the most failed logins in the last 24 hours?
- Find users who failed authentication several times and then succeeded within a short window.
- List account changes involving password resets, MFA changes, or privilege grants in the last 14 days.
- Show authentications coming from new or unusual geographic locations.

## 3 · Network activity

_Tables: `network_activity`, `dns_activity`, `http_activity`, `ssh_activity`, `ftp_activity`, `dhcp_activity`, `email_activity`_

- Top 20 DNS domains queried in the last 24 hours by query volume.
- Show HTTP requests that returned 4xx or 5xx responses, grouped by URL and status.
- Which internal hosts made the most outbound network connections over the last day?
- List SSH sessions and the source IPs that initiated them in the last 7 days.
- Show DNS queries to newly seen or rarely queried domains.

## 4 · Endpoint & system activity

_Tables: `process_activity`, `file_activity`, `script_activity`, `scheduled_job_activity`, `kernel_extension_activity`_

- Show processes that were seen for the first time in the last 24 hours.
- List scheduled job creations or modifications in the last 7 days, and who made them.
- Which files were created or modified in sensitive paths recently?
- Show script executions and the users and hosts that ran them.

## 5 · Findings & vulnerabilities

_Tables: `detection_finding`, `vulnerability_finding`, `incident_finding`, `data_security_finding`_

- Show open detection findings with High or Critical severity, newest first.
- How many vulnerabilities are there by severity, and which assets have the most?
- List incident findings opened in the last 30 days and their current status.
- Show data security findings involving sensitive data classifications.

## 6 · Threat hunting & correlation

- Find source IPs that appear in both failed authentications and denied network connections in the last 7 days.
- Show users with authentication failures followed by a privilege or group change on the same day.
- Which hosts have both a high-severity detection finding and unusual outbound network traffic?
- Surface activity from any IP that appears in our detection findings, across the authentication and network tables.

## 7 · Compliance & reporting

- Summarize authentication success vs. failure counts per source for the last month.
- Show all privileged-account activity (logins, account changes, group changes) in the last 30 days for an access review.
- Produce a daily count of security events by OCSF category for the last 90 days.
- List every source currently normalized into OCSF and the event classes each one maps to.

## 8 · Data quality & OCSF coverage

- For each table, what percentage of events have a null `time` or `severity_id`?
- Show the distribution of `activity_id` values in the authentication table alongside their names.
- Which events carry data in `raw_data` but little in the typed columns (high `unmapped` usage)?
- Are there events whose `type_uid` does not equal `class_uid * 100 + activity_id`? (OCSF integrity check)

---

_Ship a curated subset of these as a Genie Agent's `sample_questions` (see
[`preset_genie_builder.py`](preset_genie_builder.py)) so a customer's Agent opens with
ready-to-run prompts._
