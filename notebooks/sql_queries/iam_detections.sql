-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Identity & Access Management Detections
-- MAGIC
-- MAGIC Threat hunting queries across IAM OCSF gold tables. These events cover account lifecycle,
-- MAGIC group membership, privilege assignment, and entity-level changes.
-- MAGIC
-- MAGIC **Tables covered:**
-- MAGIC - `account_change` (class_uid: 3001) — user account create/modify/delete/enable/disable
-- MAGIC - `group_management` (class_uid: 3006) — group create/delete/add member/remove member
-- MAGIC - `entity_management` (class_uid: 3004) — application, org, policy entity changes
-- MAGIC - `authorize_session` (class_uid: 3003) — authorization decisions and token grants
-- MAGIC - `user_access` (class_uid: 3005) — access control changes and permission assignments
-- MAGIC
-- MAGIC **Key fields:**
-- MAGIC - `user.name` — the target user being acted upon
-- MAGIC - `actor.user.name` — the admin/service performing the action
-- MAGIC - `src_endpoint.ip` — origin of the management action
-- MAGIC - `activity_id` — account_change: 1=Create, 2=Enable, 3=Disable, 4=Delete, 5=Rename, 8=Set Password, 9=Reset Password

-- COMMAND ----------

-- ── Configuration ── update these values then run this cell ──────────────
SET catalog_name   = 'dsl_lite';  -- catalog containing your OCSF gold tables
SET gold_database  = 'ocsf';  -- schema / database name
SET lookback_hours = '24';  -- lookback window in hours

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. New Privileged Account Created
-- MAGIC
-- MAGIC Detects account creation events where the new account is immediately added to a privileged
-- MAGIC group or has an elevated `user.type`. New admin-level accounts created outside change
-- MAGIC windows are a high-priority alert.

-- COMMAND ----------

SELECT
  time,
  user.name                       AS new_account,
  user.type                       AS account_type,
  actor.user.name                 AS created_by,
  src_endpoint.ip                  AS src_ip,
  activity_name,
  message,
  metadata.log_name               AS log_source,
  metadata.log_provider           AS log_provider
FROM ${catalog_name}.${gold_database}.account_change
WHERE time        >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND activity_id  = 1  -- Create
  AND (
    LOWER(user.type) LIKE '%admin%'
    OR LOWER(user.type) LIKE '%service%'
    OR LOWER(user.name) LIKE '%admin%'
    OR LOWER(user.name) LIKE '%svc%'
  )
ORDER BY time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Account Enable After Long Dormancy
-- MAGIC
-- MAGIC Re-enabling a previously disabled account is a known persistence technique.
-- MAGIC This query finds enable events and joins against recent authentication activity
-- MAGIC to confirm whether the reactivated account was immediately used.

-- COMMAND ----------

WITH reactivated AS (
  SELECT
    time                           AS reactivation_time,
    user.name                      AS username,
    actor.user.name                AS reactivated_by,
    src_endpoint.ip                 AS src_ip,
    metadata.log_name              AS log_source
  FROM ${catalog_name}.${gold_database}.account_change
  WHERE time        >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND activity_id  = 2  -- Enable
),
subsequent_auth AS (
  SELECT
    user.name      AS username,
    MIN(time)      AS first_login_after,
    COUNT(*)       AS login_count
  FROM ${catalog_name}.${gold_database}.authentication
  WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
    AND status_id  = 1
  GROUP BY user.name
)
SELECT
  r.username,
  r.reactivation_time,
  r.reactivated_by,
  r.src_ip,
  r.log_source,
  a.first_login_after,
  a.login_count                   AS logins_after_reactivation,
  ROUND((UNIX_TIMESTAMP(a.first_login_after) - UNIX_TIMESTAMP(r.reactivation_time)) / 60, 1) AS mins_to_first_login
FROM reactivated r
LEFT JOIN subsequent_auth a
       ON r.username = a.username
      AND a.first_login_after > r.reactivation_time
ORDER BY mins_to_first_login ASC NULLS LAST

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Bulk Account Changes by Single Actor
-- MAGIC
-- MAGIC A single admin making a high volume of account changes in a short window may indicate
-- MAGIC a compromised privileged account being used for mass account manipulation, or an
-- MAGIC automated attack script running under stolen credentials.

-- COMMAND ----------

SELECT
  window(time, '30 minutes').start       AS window_start,
  actor.user.name                         AS actor,
  src_endpoint.ip                          AS src_ip,
  activity_id,
  activity_name,
  COUNT(*)                                AS change_count,
  COUNT(DISTINCT user.name)               AS distinct_targets,
  COLLECT_SET(user.name)                  AS target_accounts,
  metadata.log_name                       AS log_source
FROM ${catalog_name}.${gold_database}.account_change
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND actor.user.name IS NOT NULL
GROUP BY window(time, '30 minutes'), actor.user.name, src_endpoint.ip,
         activity_id, activity_name, metadata.log_name
HAVING COUNT(*) >= 10
ORDER BY change_count DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Group Membership Changes — Privileged Groups
-- MAGIC
-- MAGIC Adding users to privileged, admin, or sensitive groups is a primary privilege escalation
-- MAGIC technique. This query filters for group names that suggest elevated access.
-- MAGIC `activity_id` for group_management: 2=Add Member, 3=Remove Member.

-- COMMAND ----------

SELECT
  time,
  group.name                       AS group_name,
  user.name                        AS member_affected,
  actor.user.name                  AS changed_by,
  activity_id,
  activity_name,
  src_endpoint.ip                   AS src_ip,
  metadata.log_name                AS log_source,
  metadata.log_provider            AS log_provider
FROM ${catalog_name}.${gold_database}.group_management
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND activity_id = 2  -- Add Member
  AND (
    LOWER(group.name) LIKE '%admin%'
    OR LOWER(group.name) LIKE '%domain admin%'
    OR LOWER(group.name) LIKE '%global admin%'
    OR LOWER(group.name) LIKE '%privilege%'
    OR LOWER(group.name) LIKE '%root%'
    OR LOWER(group.name) LIKE '%sudo%'
    OR LOWER(group.name) LIKE '%security%'
  )
ORDER BY time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Off-Hours IAM Changes
-- MAGIC
-- MAGIC Legitimate IAM changes typically follow change management windows.
-- MAGIC This query surfaces account and group changes made outside business hours
-- MAGIC (before 07:00 or after 19:00 UTC, and on weekends).

-- COMMAND ----------

SELECT
  time,
  HOUR(time)                       AS hour_utc,
  DAYOFWEEK(time)                  AS day_of_week,  -- 1=Sun, 7=Sat
  'account_change'                 AS event_table,
  user.name                        AS target_user,
  actor.user.name                  AS actor,
  activity_name,
  src_endpoint.ip                   AS src_ip,
  metadata.log_name                AS log_source
FROM ${catalog_name}.${gold_database}.account_change
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND (HOUR(time) < 7 OR HOUR(time) >= 19 OR DAYOFWEEK(time) IN (1, 7))

UNION ALL

SELECT
  time,
  HOUR(time),
  DAYOFWEEK(time),
  'group_management',
  user.name,
  actor.user.name,
  activity_name,
  src_endpoint.ip,
  metadata.log_name
FROM ${catalog_name}.${gold_database}.group_management
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND (HOUR(time) < 7 OR HOUR(time) >= 19 OR DAYOFWEEK(time) IN (1, 7))

ORDER BY time DESC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. API Activity — Sensitive Operations by User
-- MAGIC
-- MAGIC Surfaces high-risk API calls (delete, disable, update policy, assume role, etc.)
-- MAGIC attributed to a user identity. Covers cloud control-plane operations mapped to
-- MAGIC `api_activity` (class_uid: 6003).
-- MAGIC
-- MAGIC **Note:** `api_activity` does NOT have `api.service` — use `api.operation` only.

-- COMMAND ----------

SELECT
  time,
  actor.user.name                  AS actor,
  api.operation                    AS operation,
  src_endpoint.ip                   AS src_ip,
  src_endpoint.location.country     AS country,
  http_response.code               AS response_code,
  status_id,
  status,
  cloud.provider                   AS cloud_provider,
  cloud.region                     AS cloud_region,
  metadata.log_name                AS log_source,
  metadata.log_provider            AS log_provider
FROM ${catalog_name}.${gold_database}.api_activity
WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
  AND (
    LOWER(api.operation) LIKE '%delete%'
    OR LOWER(api.operation) LIKE '%disable%'
    OR LOWER(api.operation) LIKE '%remove%'
    OR LOWER(api.operation) LIKE '%detach%'
    OR LOWER(api.operation) LIKE '%put%policy%'
    OR LOWER(api.operation) LIKE '%assumerole%'
    OR LOWER(api.operation) LIKE '%createuser%'
    OR LOWER(api.operation) LIKE '%createaccesskey%'
  )
ORDER BY time DESC
