# Databricks notebook source
# MAGIC %md
# MAGIC # Network Detections
# MAGIC
# MAGIC Threat hunting and detection queries across the network activity OCSF gold tables.
# MAGIC
# MAGIC **Tables covered:**
# MAGIC - `dns_activity` (class_uid: 4003) — DNS queries and responses
# MAGIC - `http_activity` (class_uid: 4002) — HTTP/S web traffic
# MAGIC - `network_activity` (class_uid: 4001) — raw network flows
# MAGIC
# MAGIC **Key fields:**
# MAGIC - `src_endpoint.ip` / `dst_endpoint.ip` / `dst_endpoint.hostname`
# MAGIC - `query.hostname` (dns_activity) — the queried domain
# MAGIC - `rcode_id` (dns_activity) — 0=NoError, 3=NXDomain, 5=Refused
# MAGIC - `http_request.url` / `http_request.user_agent` / `http_response.code` (http_activity)
# MAGIC - `traffic.bytes_out` / `traffic.bytes_in` (network_activity)
# MAGIC - `connection_info.direction_id` — 1=Inbound, 2=Outbound, 3=Lateral
# MAGIC - `action_id` — 1=Allowed, 2=Denied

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
# MAGIC ## 1. DNS Tunneling Detection
# MAGIC
# MAGIC DNS tunneling encodes data in subdomain labels to exfiltrate data or establish C2 over DNS.
# MAGIC Signatures: high query volume per apex domain, abnormally long subdomain labels,
# MAGIC high cardinality of unique subdomains for a single domain.
# MAGIC
# MAGIC **Note:** Requires `query.hostname` to be populated. Long label threshold (50 chars)
# MAGIC can be tuned down for stricter detection.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   src_endpoint.ip                                              AS src_ip,
# MAGIC   REVERSE(SPLIT(REVERSE(query.hostname), '\\.', 3)[2])        AS apex_domain,
# MAGIC   COUNT(*)                                                     AS query_count,
# MAGIC   COUNT(DISTINCT query.hostname)                               AS unique_subdomains,
# MAGIC   MAX(LENGTH(query.hostname))                                  AS max_hostname_length,
# MAGIC   AVG(LENGTH(query.hostname))                                  AS avg_hostname_length,
# MAGIC   SUM(CASE WHEN LENGTH(query.hostname) > 50 THEN 1 ELSE 0 END) AS long_label_count,
# MAGIC   MIN(time)                                                    AS first_seen,
# MAGIC   MAX(time)                                                    AS last_seen,
# MAGIC   metadata.log_name                                            AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.dns_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND query.hostname IS NOT NULL
# MAGIC GROUP BY src_endpoint.ip, REVERSE(SPLIT(REVERSE(query.hostname), '\\.', 3)[2]), metadata.log_name
# MAGIC HAVING COUNT(DISTINCT query.hostname) >= 20
# MAGIC    OR  MAX(LENGTH(query.hostname)) > 80
# MAGIC ORDER BY unique_subdomains DESC, query_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. DNS NXDomain Storm (DGA / Beaconing Recon)
# MAGIC
# MAGIC High volumes of NXDOMAIN (Non-Existent Domain) responses from a single source indicate
# MAGIC Domain Generation Algorithm (DGA) malware scanning for its active C2, or a misconfigured
# MAGIC host. `rcode_id = 3` is the OCSF enum for NXDOMAIN.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   src_endpoint.ip                         AS src_ip,
# MAGIC   COUNT(*)                                AS nxdomain_count,
# MAGIC   COUNT(DISTINCT query.hostname)          AS unique_domains_queried,
# MAGIC   COLLECT_LIST(query.hostname)[0]         AS example_domain_1,
# MAGIC   COLLECT_LIST(query.hostname)[1]         AS example_domain_2,
# MAGIC   COLLECT_LIST(query.hostname)[2]         AS example_domain_3,
# MAGIC   MIN(time)                               AS first_seen,
# MAGIC   MAX(time)                               AS last_seen,
# MAGIC   metadata.log_name                       AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.dns_activity
# MAGIC WHERE time    >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND rcode_id = 3
# MAGIC GROUP BY src_endpoint.ip, metadata.log_name
# MAGIC HAVING COUNT(*) >= 50
# MAGIC ORDER BY nxdomain_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. HTTP Error Spike (Scanning / Exploitation Attempts)
# MAGIC
# MAGIC Unusual volume of 4xx/5xx responses from a single source can indicate web scanning,
# MAGIC path traversal attempts, or exploitation probing. Breaks down by response code to
# MAGIC distinguish 403 (forbidden/WAF block), 404 (path enumeration), 500 (server errors).
# MAGIC
# MAGIC **Note:** http_activity does NOT have actor.* — user identity is not available here.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   src_endpoint.ip                                            AS src_ip,
# MAGIC   dst_endpoint.ip                                            AS dst_ip,
# MAGIC   dst_endpoint.hostname                                      AS dst_hostname,
# MAGIC   http_response.code                                         AS response_code,
# MAGIC   COUNT(*)                                                   AS request_count,
# MAGIC   COUNT(DISTINCT http_request.url)                           AS unique_urls,
# MAGIC   COLLECT_LIST(http_request.url)[0]                         AS example_url,
# MAGIC   MIN(time)                                                  AS first_seen,
# MAGIC   MAX(time)                                                  AS last_seen,
# MAGIC   metadata.log_name                                          AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.http_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND http_response.code >= 400
# MAGIC GROUP BY src_endpoint.ip, dst_endpoint.ip, dst_endpoint.hostname,
# MAGIC          http_response.code, metadata.log_name
# MAGIC HAVING COUNT(*) >= 20
# MAGIC ORDER BY request_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Suspicious User-Agent Strings
# MAGIC
# MAGIC Known malicious or anomalous User-Agent patterns associated with C2 frameworks
# MAGIC (Cobalt Strike, Metasploit, curl/wget toolkits), scanners (sqlmap, nikto), or
# MAGIC headless automation tools. Extend the filter list to match your threat model.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   http_request.user_agent                   AS user_agent,
# MAGIC   src_endpoint.ip                            AS src_ip,
# MAGIC   dst_endpoint.hostname                      AS dst_hostname,
# MAGIC   COUNT(*)                                   AS request_count,
# MAGIC   COUNT(DISTINCT dst_endpoint.hostname)      AS distinct_destinations,
# MAGIC   MIN(time)                                  AS first_seen,
# MAGIC   MAX(time)                                  AS last_seen,
# MAGIC   metadata.log_name                          AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.http_activity
# MAGIC WHERE time >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND (
# MAGIC     LOWER(http_request.user_agent) LIKE '%sqlmap%'
# MAGIC     OR LOWER(http_request.user_agent) LIKE '%nikto%'
# MAGIC     OR LOWER(http_request.user_agent) LIKE '%nmap%'
# MAGIC     OR LOWER(http_request.user_agent) LIKE '%masscan%'
# MAGIC     OR LOWER(http_request.user_agent) LIKE '%zgrab%'
# MAGIC     OR LOWER(http_request.user_agent) LIKE '%python-requests%'
# MAGIC     OR LOWER(http_request.user_agent) LIKE '%go-http-client%'
# MAGIC     OR LOWER(http_request.user_agent) LIKE '%curl%'
# MAGIC     OR http_request.user_agent IS NULL
# MAGIC     OR TRIM(http_request.user_agent) = ''
# MAGIC   )
# MAGIC GROUP BY http_request.user_agent, src_endpoint.ip, dst_endpoint.hostname, metadata.log_name
# MAGIC ORDER BY request_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Large Outbound Data Transfer (Potential Exfiltration)
# MAGIC
# MAGIC Identifies source IPs with abnormally high outbound byte volumes over the lookback window.
# MAGIC Exfiltration typically manifests as sustained high-volume outbound traffic to external
# MAGIC or unusual destinations.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   src_endpoint.ip                                              AS src_ip,
# MAGIC   dst_endpoint.ip                                              AS dst_ip,
# MAGIC   dst_endpoint.hostname                                        AS dst_hostname,
# MAGIC   COUNT(*)                                                     AS connection_count,
# MAGIC   ROUND(SUM(traffic.bytes_out) / 1024 / 1024 / 1024, 3)      AS total_gb_out,
# MAGIC   ROUND(SUM(traffic.bytes_in)  / 1024 / 1024 / 1024, 3)      AS total_gb_in,
# MAGIC   ROUND(SUM(traffic.bytes_out) / NULLIF(SUM(traffic.bytes_in), 0), 2) AS out_in_ratio,
# MAGIC   MIN(time)                                                    AS first_seen,
# MAGIC   MAX(time)                                                    AS last_seen,
# MAGIC   metadata.log_name                                            AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.network_activity
# MAGIC WHERE time                        >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND connection_info.direction_id  = 2  -- Outbound
# MAGIC   AND traffic.bytes_out IS NOT NULL
# MAGIC GROUP BY src_endpoint.ip, dst_endpoint.ip, dst_endpoint.hostname, metadata.log_name
# MAGIC HAVING SUM(traffic.bytes_out) > 107374182400  -- 100 GB threshold
# MAGIC ORDER BY total_gb_out DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Denied / Blocked Connections by Source
# MAGIC
# MAGIC Aggregates blocked outbound connections by source IP to surface policy violations,
# MAGIC malware C2 attempts being blocked, or hosts probing restricted segments.
# MAGIC `action_id = 2` is Denied in OCSF.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   src_endpoint.ip                          AS src_ip,
# MAGIC   dst_endpoint.ip                          AS dst_ip,
# MAGIC   dst_endpoint.port                        AS dst_port,
# MAGIC   connection_info.protocol_name            AS protocol,
# MAGIC   COUNT(*)                                 AS denied_count,
# MAGIC   MIN(time)                                AS first_seen,
# MAGIC   MAX(time)                                AS last_seen,
# MAGIC   metadata.log_name                        AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.network_activity
# MAGIC WHERE time      >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND action_id  = 2
# MAGIC GROUP BY src_endpoint.ip, dst_endpoint.ip, dst_endpoint.port,
# MAGIC          connection_info.protocol_name, metadata.log_name
# MAGIC HAVING COUNT(*) >= 10
# MAGIC ORDER BY denied_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Internal Lateral Movement (East-West Traffic)
# MAGIC
# MAGIC Flags lateral connections (direction_id = 3) between internal endpoints.
# MAGIC A single source connecting to many internal destinations is a key lateral movement indicator
# MAGIC — common in ransomware spread and adversary island-hopping.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   src_endpoint.ip                          AS src_ip,
# MAGIC   COUNT(DISTINCT dst_endpoint.ip)          AS distinct_dst_ips,
# MAGIC   COUNT(DISTINCT dst_endpoint.port)        AS distinct_dst_ports,
# MAGIC   COUNT(*)                                 AS total_connections,
# MAGIC   COLLECT_SET(dst_endpoint.port)           AS ports_contacted,
# MAGIC   MIN(time)                                AS first_seen,
# MAGIC   MAX(time)                                AS last_seen,
# MAGIC   metadata.log_name                        AS log_source
# MAGIC FROM ${catalog_name}.${gold_database}.network_activity
# MAGIC WHERE time                        >= CURRENT_TIMESTAMP() - INTERVAL ${lookback_hours} HOURS
# MAGIC   AND connection_info.direction_id  = 3  -- Lateral
# MAGIC GROUP BY src_endpoint.ip, metadata.log_name
# MAGIC HAVING COUNT(DISTINCT dst_endpoint.ip) >= 5
# MAGIC ORDER BY distinct_dst_ips DESC
