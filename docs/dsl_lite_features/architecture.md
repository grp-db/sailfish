# DSL Lite — Architecture Reference

DSL Lite implements a three-layer medallion architecture optimized for cybersecurity data pipelines. Each layer serves a specific purpose in the data transformation journey from raw logs to OCSF-compliant analytics-ready tables.

---

## Common Input Formats

- **JSON / JSON Lines**: Semi-structured events with nested fields
- **CSV**: With headers (Auto Loader CSV format) or without headers (text format with `from_csv` in Silver)
- **Syslog**: RFC 3164/5424 text-based log messages

---

## Layer-by-Layer Architecture

| Layer | Step | Description | Schema Example | Output | Performance |
|-------|------|-------------|----------------|--------|-------------|
| **Bronze** | **Ingest & Amend** | Raw data ingestion with minimal transformation. Preserves original data in `data` (VARIANT for JSON, STRUCT for CSV with headers) or `value` (STRING for syslog/text/CSV without headers). The DSL engine auto-injects standard metadata columns — preset authors only declare source, sourcetype, time, and the payload column. | `data VARIANT/STRUCT` **OR** `value STRING`<br/><br/>**Preset declares (4 cols):**<br/>`source STRING`<br/>`sourcetype STRING`<br/>`time TIMESTAMP` *(required)*<br/><br/>**Engine auto-injects (4 cols):**<br/>`date DATE`<br/>`_metadata STRUCT` *(file_name, file_path, file_size, file_modification_time)*<br/>`processed_time TIMESTAMP`<br/>`dsl_id STRING` *(lineage + dedup key)* | **Delta Table (Streaming)**<br/>- Auto Loader for incremental ingestion<br/>- Supports schema evolution<br/>- Raw data preservation | `CLUSTER BY (time)`<br/><br/>Optimizes time-based queries and improves compression |
| **Silver** | **Parse & Curate** | Flattens nested JSON from `data` field, extracts structured fields from `value` using regex patterns, or parses CSV with `from_csv()`. Converts unstructured logs into typed, queryable columns. Applies business logic, filters, and temporary fields. | **JSON:** Extracted from `data` VARIANT<br/>`source_ip STRING`<br/>`dest_ip STRING`<br/>`port INT`<br/>`protocol STRING`<br/>`action STRING`<br/>`bytes_in BIGINT`<br/>`bytes_out BIGINT`<br/>`duration DOUBLE`<br/>`user STRING`<br/><br/>**Syslog:** Extracted from `value` STRING<br/>`severity STRING`<br/>`facility STRING`<br/>`process STRING`<br/>`pid INT`<br/>`message STRING`<br/><br/>**+ all 10 bronze columns carried forward automatically**<br/>**+ DSL Lite ID:** `dsl_id STRING` | **Delta Table (Streaming)**<br/>- Typed columns for efficient queries<br/>- Filtered and cleansed data<br/>- Vendor-specific schema | `CLUSTER BY (time)`<br/><br/>Maintains time-based optimization for log analytics |
| **Gold** | **Map & Normalize** | Maps silver tables to OCSF-compliant schemas. Standardizes field names, data types, and structures across vendors. Includes OCSF `metadata` STRUCT with versioning and lineage tracking. Creates analytics-ready tables for security operations, threat hunting, and compliance reporting. | `activity_id INT`<br/>`activity_name STRING`<br/>`time TIMESTAMP`<br/>`src_endpoint STRUCT<...>`<br/>`dst_endpoint STRUCT<...>`<br/>`connection_info STRUCT<...>`<br/>`metadata STRUCT<...>`<br/>`observables ARRAY<STRUCT<...>>`<br/>`enrichments ARRAY<STRUCT<...>>`<br/>`severity STRING`<br/>`severity_id INT`<br/>`dsl_id STRING` | **Delta Table (Sink)**<br/>- OCSF-compliant schema<br/>- Cross-vendor normalization<br/>- Analytics-ready<br/>- Metadata tracking | `CLUSTER BY (time)`<br/><br/>Enables fast time-range queries for security investigations |

> **Note on Gold Layer Delta Sinks**: In Spark Declarative Pipeline (SDP) mode, gold tables must be Delta Sinks (not streaming tables) because multiple streams from different pipelines write to the same OCSF-compliant gold tables. Since SDP streaming tables are linked to each individual pipeline, Delta Sinks are required to support concurrent writes from multiple pipeline streams, enabling cross-vendor data aggregation in unified OCSF tables.

---

## Example Pipeline Graph

The following screenshot shows an example pipeline graph (bronze → silver → gold) as rendered in Databricks when using DSL Lite with a preset such as GitHub Audit Logs:

![Example pipeline graph (bronze, silver, gold)](../../images/sdp_pipeline_graph.png)

*Figure: Example DSL Lite pipeline graph showing Auto Loader (bronze), silver transform, and multiple OCSF gold table sinks.*

---

## Example Pipeline Outputs

| Pipeline | Bronze (Ingest/Amend) | Silver (Parse/Structure) | Gold (Map/Normalize → OCSF) |
|----------|------------------------|--------------------------|----------------------------|
| **Cisco IOS** | `cisco_ios_bronze` | `cisco_ios_silver` | `authentication`, `authorize_session`, `network_activity`, `process_activity` |
| **Cloudflare Gateway DNS** | `cloudflare_gateway_dns_bronze` | `cloudflare_gateway_dns_silver` | `dns_activity` |
| **GitHub Audit Logs** | `github_audit_logs_bronze` | `github_audit_logs_silver` | `account_change`, `authentication`, `authorize_session`, `user_access`, `group_management`, `entity_management`, `api_activity` |
| **Zeek Conn** | `zeek_conn_bronze` | `zeek_conn_silver` | `network_activity` |
| **AWS VPC Flow Logs** | `aws_vpc_flowlogs_bronze` | `aws_vpc_flowlogs_silver` | `network_activity` |

---

## Bronze preTransform Standard (8-Column Schema)

Every bronze table follows an 8-column standard. The `preTransform` block declares exactly **4 columns** — the DSL engine auto-injects the remaining 4.

### JSON Example (Cloudflare Gateway DNS)

```yaml
bronze:
  name: cloudflare_gateway_dns_bronze
  loadAsSingleVariant: true
  preTransform:
    -
      - CAST('cloudflare' AS STRING) as source
      - CAST('gateway_dns' AS STRING) as sourcetype
      - CAST(try_variant_get(data, '$.Datetime', 'STRING') AS TIMESTAMP) as time
      - "data"
```

### Text / Syslog Example (Cisco IOS)

```yaml
bronze:
  name: cisco_ios_bronze
  preTransform:
    -
      - CAST('cisco' AS STRING) as source
      - CAST('ios' AS STRING) as sourcetype
      - TO_TIMESTAMP(REGEXP_EXTRACT(value, '(\\w+\\s+\\d+\\s+\\d+\\s+\\d+:\\d+:\\d+)', 1), 'MMM d yyyy HH:mm:ss') as time
      - "value"
```

### Standard Column Reference

| # | Column | Type | Declared by |
|---|--------|------|-------------|
| 1 | `dsl_id` | STRING | **Engine** — `hex(unix_micros(time))` + 11-char suffix; lexicographically sortable by event time. Set `bronze.eventId` to a source event UID expression for a deterministic, rerun-stable suffix. |
| 2 | `time` | TIMESTAMP | **Preset** — extracted from payload |
| 3 | `date` | DATE | **Engine** — `CAST(time AS DATE)` |
| 4 | `source` | STRING | **Preset** — vendor name literal |
| 5 | `sourcetype` | STRING | **Preset** — log type literal |
| 6 | `data` / `value` | VARIANT / STRING | **Preset** — `"data"` (JSON) or `"value"` (text) |
| 7 | `_metadata` | STRUCT | **Engine** — contains `file_name`, `file_path`, `file_size`, `file_modification_time` |
| 8 | `processed_time` | TIMESTAMP | **Engine** — `CURRENT_TIMESTAMP()` |
| 9 | `data_policy` | STRUCT | **Preset** — optional; declared in `bronze.postTransform` for gov/enterprise deployments requiring org context, data classification, and PII/PCII tracking. See [data-policy skill](../../.agents/skills/data-policy/SKILL.md). |

**Do NOT declare `date`, `_metadata`, `processed_time`, or `dsl_id` in `preTransform`** — the engine injects them automatically. Duplicates cause pipeline failures.

> **Silver note:** `utils.unreferencedColumns.preserve: true` carries all 8 standard bronze columns (plus optional `data_policy`) forward automatically. Do not re-declare them in silver `fields:` — doing so creates duplicate columns.

---

## Data Flow Examples by Format

### JSON / JSON Lines
```
Bronze (data VARIANT) → Silver (flatten data.field.nested) → Gold (map to OCSF)
```
- **Bronze**: `data` field stores entire JSON object + 4 preset columns + 4 engine-injected columns (8 columns total)
- **Silver**: Extract with `data.user.name`, `data.network.src_ip` — all 8 bronze columns carried forward automatically
- **Gold**: Map to OCSF `src_endpoint.user.name`, `src_endpoint.ip` + populate OCSF `metadata` STRUCT

### Syslog / Text
```
Bronze (value STRING) → Silver (REGEXP_EXTRACT from value) → Gold (map to OCSF)
```
- **Bronze**: `value` field stores full log line + 4 preset columns + 5 engine-injected columns (9 columns total)
- **Silver**: Extract fields using regex: `REGEXP_EXTRACT(value, 'src=(\\S+)', 1) as source_ip` — all 10 bronze columns carried forward automatically
- **Gold**: Map extracted fields to OCSF schema + populate OCSF `metadata` STRUCT

### CSV with Header
```
Bronze (data STRUCT w/ named fields) → Silver (cast & clean) → Gold (map to OCSF)
```
- **Bronze**: Auto Loader CSV format with `inferSchema=true`, stores as `data.column1`, `data.column2`, etc. + 4 preset columns + 5 engine-injected columns (9 columns total)
- **Silver**: Cast and rename: `CAST(data.timestamp AS TIMESTAMP) as event_time`, clean/filter if needed — all 10 bronze columns carried forward automatically
- **Gold**: Map renamed fields to OCSF schema + populate OCSF `metadata` STRUCT

### CSV without Header
```
Bronze (value STRING) → Silver (from_csv to parse) → Gold (map to OCSF)
```
- **Bronze**: Load as text, `value` field stores full CSV line + 4 preset columns + 5 engine-injected columns (9 columns total)
- **Silver**: Parse with `from_csv(value, schema)` to extract typed columns — all 10 bronze columns carried forward automatically
- **Gold**: Map extracted fields to OCSF schema + populate OCSF `metadata` STRUCT

---

## OCSF Metadata Field Mapping

Gold layer tables include an OCSF `metadata` STRUCT that provides critical context about the event's origin, processing, and schema versioning. DSL Lite automatically populates these fields during the Gold transformation to ensure [OCSF 1.7.0 compliance](https://schema.ocsf.io/1.7.0/objects/metadata).

### Metadata Field Mappings

| DSL Lite Field | OCSF Metadata Field | OCSF Requirement | Description | Example Value |
|----------------|---------------------|------------------|-------------|---------------|
| `source` | `metadata.log_provider` | Optional | The logging provider or service that logged the event | `"zeek"`, `"cisco"`, `"cloudflare"`, `"github"`, `"aws"` |
| `sourcetype` | `metadata.log_name` | Recommended | The event log name, typically for the consumer of the event | `"conn"`, `"ios"`, `"gateway_dns"`, `"audit_logs"`, `"vpc_flowlogs"` |
| `processed_time` | `metadata.processed_time` | Optional | Timestamp when the event was processed by DSL Lite | `2026-02-03T14:30:00Z` |
| OCSF version | `metadata.version` | **Required** | The version of the OCSF schema used | `"1.7.0"` |
| Schema version | `metadata.log_version` | Optional | Custom schema version tracking for change management | `"zeek@conn:version@1.0"`, `"cisco@ios:version@1.0"` |
| Log format | `metadata.log_format` | Optional | The original format of the data | `"JSON"`, `"syslog"`, `"CSV"`, `"TEXT"` |

### Schema Version Tracking

The `metadata.log_version` field uses a custom format to track schema changes over time:

```
<source>@<sourcetype>:version@<version>
```

**Examples:**
- `"zeek@conn:version@1.0"` — Zeek connection logs, schema version 1.0
- `"cisco@ios:version@1.1"` — Cisco IOS logs, schema version 1.1
- `"cloudflare@gateway_dns:version@1.2"` — Cloudflare Gateway DNS logs, schema version 1.2
- `"github@audit_logs:version@1.0"` — GitHub audit logs, schema version 1.0
- `"aws@vpc_flowlogs:version@1.0"` — AWS VPC Flow Logs, schema version 1.0

**Use Case:** When you update your OCSF mapping (e.g., add new enrichments or change field mappings), increment the schema version. This enables selective record deletion or reprocessing. See [Advanced Configuration — Checkpoint Resets](advanced-configuration.md#checkpoint-resets-in-sdp-spark-declarative-pipeline) for the full workflow.

### Example OCSF Metadata Structure

```json
{
  "metadata": {
    "version": "1.7.0",
    "log_provider": "zeek",
    "log_name": "conn",
    "log_format": "JSON",
    "log_version": "zeek@conn:version@1.0",
    "processed_time": "2026-02-03T14:30:00.000Z",
    "product": {
      "name": "DSL Lite",
      "vendor_name": "Databricks"
    }
  }
}
```

---

## Performance Optimization Guidelines

1. **Use `CLUSTER BY (time)` for all layers**: Cybersecurity queries are overwhelmingly time-based
2. **Partition by date sparingly**: Only for very large datasets (TB+ per day) to avoid small file problems
3. **Liquid Clustering**: For multi-dimensional queries, use `CLUSTER BY (time, src_endpoint.ip)` in Gold
4. **Filter pushdown**: Apply `preFilter` and `filter` in YAML to reduce data volume early
