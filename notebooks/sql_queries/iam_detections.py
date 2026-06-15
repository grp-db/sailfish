# Databricks notebook source
# MAGIC %md
# MAGIC # Identity & Access Management Detections
# MAGIC
# MAGIC Threat hunting queries across IAM OCSF gold tables. These events cover account lifecycle,
# MAGIC group membership, privilege assignment, and entity-level changes.
# MAGIC
# MAGIC **Tables covered:**
# MAGIC - `account_change` (class_uid: 3001) — user account create/modify/delete/enable/disable
# MAGIC - `group_management` (class_uid: 3006) — group create/delete/add member/remove member
# MAGIC - `entity_management` (class_uid: 3004) — application, org, policy entity changes
# MAGIC - `authorize_session` (class_uid: 3003) — authorization decisions and token grants
# MAGIC - `user_access` (class_uid: 3005) — access control changes and permission assignments
# MAGIC
# MAGIC **Key fields:**
# MAGIC - `user.name` — the target user being acted upon
# MAGIC - `actor.user.name` — the admin/service performing the action
# MAGIC - `src_endpoint.ip` — origin of the management action
# MAGIC - `activity_id` — account_change: 1=Create, 2=Enable, 3=Disable, 4=Delete, 5=Rename, 8=Set Password, 9=Reset Password

# COMMAND ----------

dbutils.widgets.text("catalog_name",   "dsl_lite", "Catalog")
dbutils.widgets.text("gold_database",  "ocsf",     "Gold Database")
dbutils.widgets.text("lookback_hours", "24",       "Lookback Window (hours)")

# SQL Warehouse compatibility — bridge widget values into Spark conf
# so ${widget_name} substitution works in %sql cells on both clusters
# and SQL warehouses.
try:
    spark.conf.set("catalog_name", dbutils.widgets.get("catalog_name"))
    spark.conf.set("gold_database", dbutils.widgets.get("gold_database"))
    spark.conf.set("lookback_hours", dbutils.widgets.get("lookback_hours"))
except Exception:
    spark.conf.set("catalog_name", "dsl_lite")
    spark.conf.set("gold_database", "ocsf")
    spark.conf.set("lookback_hours", "24")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. New Privileged Account Created
# MAGIC
# MAGIC Detects account creation events where the new account is immediately added to a privileged
# MAGIC group or has an elevated `user.type`. New admin-level accounts created outside change
# MAGIC windows are a high-priority alert.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   user.name                       AS new_account,
# MAGIC   user.type                       AS account_type,
# MAGIC   actor.user.name                 AS created_by,
# MAGIC   src_endpoint.ip                  AS src_ip,
# MAGIC   activity_name,
# MAGIC   message,
# MAGIC   metadata.log_name               AS log_source,
# MAGIC   metadata.log_provider           AS log_provider
# MAGIC FROM ${catalog_name}.${gold_database}.account_change
# MAGIC WHERE time        >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND activity_id  = 1  -- Create
# MAGIC   AND (
# MAGIC     LOWER(user.type) LIKE '%admin%'
# MAGIC     OR LOWER(user.type) LIKE '%service%'
# MAGIC     OR LOWER(user.name) LIKE '%admin%'
# MAGIC     OR LOWER(user.name) LIKE '%svc%'
# MAGIC   )
# MAGIC ORDER BY time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Account Enable After Long Dormancy
# MAGIC
# MAGIC Re-enabling a previously disabled account is a known persistence technique.
# MAGIC This query finds enable events and joins against recent authentication activity
# MAGIC to confirm whether the reactivated account was immediately used.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH reactivated AS (
# MAGIC   SELECT
# MAGIC     time                           AS reactivation_time,
# MAGIC     user.name                      AS username,
# MAGIC     actor.user.name                AS reactivated_by,
# MAGIC     src_endpoint.ip                 AS src_ip,
# MAGIC     metadata.log_name              AS log_source
# MAGIC   FROM ${catalog_name}.${gold_database}.account_change
# MAGIC   WHERE time        >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND activity_id  = 2  -- Enable
# MAGIC ),
# MAGIC subsequent_auth AS (
# MAGIC   SELECT
# MAGIC     user.name      AS username,
# MAGIC     MIN(time)      AS first_login_after,
# MAGIC     COUNT(*)       AS login_count
# MAGIC   FROM ${catalog_name}.${gold_database}.authentication
# MAGIC   WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC     AND status_id  = 1
# MAGIC   GROUP BY user.name
# MAGIC )
# MAGIC SELECT
# MAGIC   r.username,
# MAGIC   r.reactivation_time,
# MAGIC   r.reactivated_by,
# MAGIC   r.src_ip,
# MAGIC   r.log_source,
# MAGIC   a.first_login_after,
# MAGIC   a.login_count                   AS logins_after_reactivation,
# MAGIC   ROUND((UNIX_TIMESTAMP(a.first_login_after) - UNIX_TIMESTAMP(r.reactivation_time)) / 60, 1) AS mins_to_first_login
# MAGIC FROM reactivated r
# MAGIC LEFT JOIN subsequent_auth a
# MAGIC        ON r.username = a.username
# MAGIC       AND a.first_login_after > r.reactivation_time
# MAGIC ORDER BY mins_to_first_login ASC NULLS LAST

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Bulk Account Changes by Single Actor
# MAGIC
# MAGIC A single admin making a high volume of account changes in a short window may indicate
# MAGIC a compromised privileged account being used for mass account manipulation, or an
# MAGIC automated attack script running under stolen credentials.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   window(time, '30 minutes').start       AS window_start,
# MAGIC   actor.user.name                         AS actor,
# MAGIC   src_endpoint.ip                          AS src_ip,
# MAGIC   activity_id,
# MAGIC   activity_name,
# MAGIC   COUNT(*)                                AS change_count,
# MAGIC   COUNT(DISTINCT user.name)               AS distinct_targets,
# MAGIC   COLLECT_SET(user.name)                  AS target_accounts,
# MAGIC   metadata.log_name                       AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.account_change
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND actor.user.name IS NOT NULL
# MAGIC GROUP BY window(time, '30 minutes'), actor.user.name, src_endpoint.ip,
# MAGIC          activity_id, activity_name, metadata.log_name
# MAGIC HAVING COUNT(*) >= 10
# MAGIC ORDER BY change_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Group Membership Changes — Privileged Groups
# MAGIC
# MAGIC Adding users to privileged, admin, or sensitive groups is a primary privilege escalation
# MAGIC technique. This query filters for group names that suggest elevated access.
# MAGIC `activity_id` for group_management: 2=Add Member, 3=Remove Member.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   group.name                       AS group_name,
# MAGIC   user.name                        AS member_affected,
# MAGIC   actor.user.name                  AS changed_by,
# MAGIC   activity_id,
# MAGIC   activity_name,
# MAGIC   src_endpoint.ip                   AS src_ip,
# MAGIC   metadata.log_name                AS log_source,
# MAGIC   metadata.log_provider            AS log_provider
# MAGIC FROM ${catalog_name}.${gold_database}.group_management
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND activity_id = 2  -- Add Member
# MAGIC   AND (
# MAGIC     LOWER(group.name) LIKE '%admin%'
# MAGIC     OR LOWER(group.name) LIKE '%domain admin%'
# MAGIC     OR LOWER(group.name) LIKE '%global admin%'
# MAGIC     OR LOWER(group.name) LIKE '%privilege%'
# MAGIC     OR LOWER(group.name) LIKE '%root%'
# MAGIC     OR LOWER(group.name) LIKE '%sudo%'
# MAGIC     OR LOWER(group.name) LIKE '%security%'
# MAGIC   )
# MAGIC ORDER BY time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Off-Hours IAM Changes
# MAGIC
# MAGIC Legitimate IAM changes typically follow change management windows.
# MAGIC This query surfaces account and group changes made outside business hours
# MAGIC (before 07:00 or after 19:00 UTC, and on weekends).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   HOUR(time)                       AS hour_utc,
# MAGIC   DAYOFWEEK(time)                  AS day_of_week,  -- 1=Sun, 7=Sat
# MAGIC   'account_change'                 AS event_table,
# MAGIC   user.name                        AS target_user,
# MAGIC   actor.user.name                  AS actor,
# MAGIC   activity_name,
# MAGIC   src_endpoint.ip                   AS src_ip,
# MAGIC   metadata.log_name                AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.account_change
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND (HOUR(time) < 7 OR HOUR(time) >= 19 OR DAYOFWEEK(time) IN (1, 7))
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC   time,
# MAGIC   HOUR(time),
# MAGIC   DAYOFWEEK(time),
# MAGIC   'group_management',
# MAGIC   user.name,
# MAGIC   actor.user.name,
# MAGIC   activity_name,
# MAGIC   src_endpoint.ip,
# MAGIC   metadata.log_name
# MAGIC FROM ${catalog_name}.${gold_database}.group_management
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND (HOUR(time) < 7 OR HOUR(time) >= 19 OR DAYOFWEEK(time) IN (1, 7))
# MAGIC
# MAGIC ORDER BY time DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. API Activity — Sensitive Operations by User
# MAGIC
# MAGIC Surfaces high-risk API calls (delete, disable, update policy, assume role, etc.)
# MAGIC attributed to a user identity. Covers cloud control-plane operations mapped to
# MAGIC `api_activity` (class_uid: 6003).
# MAGIC
# MAGIC **Note:** `api_activity` does NOT have `api.service` — use `api.operation` only.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   time,
# MAGIC   actor.user.name                  AS actor,
# MAGIC   api.operation                    AS operation,
# MAGIC   src_endpoint.ip                   AS src_ip,
# MAGIC   src_endpoint.location.country     AS country,
# MAGIC   http_response.code               AS response_code,
# MAGIC   status_id,
# MAGIC   status,
# MAGIC   cloud.provider                   AS cloud_provider,
# MAGIC   cloud.region                     AS cloud_region,
# MAGIC   metadata.log_name                AS log_source,
# MAGIC   metadata.log_provider            AS log_provider
# MAGIC FROM ${catalog_name}.${gold_database}.api_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND (
# MAGIC     LOWER(api.operation) LIKE '%delete%'
# MAGIC     OR LOWER(api.operation) LIKE '%disable%'
# MAGIC     OR LOWER(api.operation) LIKE '%remove%'
# MAGIC     OR LOWER(api.operation) LIKE '%detach%'
# MAGIC     OR LOWER(api.operation) LIKE '%put%policy%'
# MAGIC     OR LOWER(api.operation) LIKE '%assumerole%'
# MAGIC     OR LOWER(api.operation) LIKE '%createuser%'
# MAGIC     OR LOWER(api.operation) LIKE '%createaccesskey%'
# MAGIC   )
# MAGIC ORDER BY time DESC
