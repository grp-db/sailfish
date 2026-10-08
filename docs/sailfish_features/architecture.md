# Sailfish — Architecture Reference

Sailfish implements a three-layer medallion architecture optimized for cybersecurity data pipelines. Each layer serves a specific purpose in the data transformation journey from raw logs to OCSF-compliant analytics-ready tables.

> For landing-zone file layout, log-delivery-method identification, and Unity Catalog naming conventions, see [Cybersecurity Data Engineering Best Practices](../best-practices.md).

## Contents

- [Common Input Formats](#common-input-formats)
- [Layer-by-Layer Architecture](#layer-by-layer-architecture)
- [Example Pipeline Graph](#example-pipeline-graph)
- [Example Pipeline Outputs](#example-pipeline-outputs)
- [Bronze preTransform Standard (8-Column Schema)](#bronze-pretransform-standard-8-column-schema)
  - [JSON Example (Cloudflare Gateway DNS)](#json-example-cloudflare-gateway-dns)
  - [Text / Syslog Example (Cisco IOS)](#text--syslog-example-cisco-ios)
  - [Standard Column Reference](#standard-column-reference)
- [Data Flow Examples by Format](#data-flow-examples-by-format)
  - [JSON / JSON Lines](#json--json-lines)
  - [Syslog / Text](#syslog--text)
  - [CSV with Header — variable / optional columns (e.g. VPC Flow Logs)](#csv-with-header--variable--optional-columns-eg-vpc-flow-logs)
  - [CSV with Header — fixed known columns](#csv-with-header--fixed-known-columns)
  - [CSV without Header](#csv-without-header)
- [OCSF Metadata Field Mapping](#ocsf-metadata-field-mapping)
  - [Metadata Field Mappings](#metadata-field-mappings)
  - [Schema Version Tracking](#schema-version-tracking)
  - [Example OCSF Metadata Structure](#example-ocsf-metadata-structure)
- [Performance Optimization Guidelines](#performance-optimization-guidelines)

---

## Common Input Formats

- **JSON / JSON Lines**: Semi-structured events with nested fields
- **CSV**: With headers (Auto Loader CSV format) or without headers (text format with `from_csv` in Silver)
- **Syslog**: RFC 3164/5424 text-based log messages

---

## Layer-by-Layer Architecture

| Layer | Step | Description | Schema Example | Output | Performance |
|-------|------|-------------|----------------|--------|-------------|
| **Bronze** | **Ingest & Amend** | Raw data ingestion with minimal transformation. Preserves original data in `data` (VARIANT for JSON and CSV-with-header) or `value` (STRING for syslog/text/CSV without headers). The DSL engine auto-injects standard metadata columns — preset authors only declare source, sourcetype, time, and the payload column. | `data VARIANT/STRUCT` **OR** `value STRING`<br/><br/>**Preset declares (4 cols):**<br/>`source STRING`<br/>`sourcetype STRING`<br/>`time TIMESTAMP` *(required)*<br/><br/>**Engine auto-injects (4 cols):**<br/>`date DATE`<br/>`_metadata STRUCT` *(file_name, file_path, file_size, file_modification_time)*<br/>`processed_time TIMESTAMP`<br/>`dsl_id STRING` *(lineage + dedup key)* | **Delta Table (Streaming)**<br/>- Auto Loader for incremental ingestion<br/>- Supports schema evolution<br/>- Raw data preservation | `CLUSTER BY (time)`<br/><br/>Optimizes time-based queries and improves compression |
| **Silver** | **Parse & Curate** | Flattens nested JSON from `data` field, extracts structured fields from `value` using regex patterns, or parses CSV with `from_csv()`. Converts unstructured logs into typed, queryable columns. Applies business logic, filters, and temporary fields. | **JSON:** Extracted from `data` VARIANT<br/>`source_ip STRING`<br/>`dest_ip STRING`<br/>`port INT`<br/>`protocol STRING`<br/>`action STRING`<br/>`bytes_in BIGINT`<br/>`bytes_out BIGINT`<br/>`duration DOUBLE`<br/>`user STRING`<br/><br/>**Syslog:** Extracted from `value` STRING<br/>`severity STRING`<br/>`facility STRING`<br/>`process STRING`<br/>`pid INT`<br/>`message STRING`<br/><br/>**+ all 8 bronze columns carried forward automatically** | **Delta Table (Streaming)**<br/>- Typed columns for efficient queries<br/>- Filtered and cleansed data<br/>- Vendor-specific schema | `CLUSTER BY (time)`<br/><br/>Maintains time-based optimization for log analytics |
| **Gold** | **Map & Normalize** | Maps silver tables to OCSF-compliant schemas. Standardizes field names, data types, and structures across vendors. Includes OCSF `metadata` STRUCT with versioning and lineage tracking. Creates analytics-ready tables for security operations, threat hunting, and compliance reporting. | `activity_id INT`<br/>`activity_name STRING`<br/>`time TIMESTAMP`<br/>`src_endpoint STRUCT<...>`<br/>`dst_endpoint STRUCT<...>`<br/>`connection_info STRUCT<...>`<br/>`metadata STRUCT<...>`<br/>`observables ARRAY<STRUCT<...>>`<br/>`enrichments ARRAY<STRUCT<...>>`<br/>`severity STRING`<br/>`severity_id INT`<br/>`dsl_id STRING` | **Delta Table (Sink)**<br/>- OCSF-compliant schema<br/>- Cross-vendor normalization<br/>- Analytics-ready<br/>- Metadata tracking | `CLUSTER BY (time)`<br/><br/>Enables fast time-range queries for security investigations |

> **Note on Gold Layer Delta Sinks**: In Spark Declarative Pipeline (SDP) mode, gold tables must be Delta Sinks (not streaming tables) because multiple streams from different pipelines write to the same OCSF-compliant gold tables. Since SDP streaming tables are linked to each individual pipeline, Delta Sinks are required to support concurrent writes from multiple pipeline streams, enabling cross-vendor data aggregation in unified OCSF tables.

---

## Example Pipeline Graph

The following screenshot shows an example pipeline graph (bronze → silver → gold) as rendered in Databricks when using Sailfish with a preset such as GitHub Audit Logs:

![Example pipeline graph (bronze, silver, gold)](../sdp_pipeline_graph.png)

*Figure: Example Sailfish pipeline graph showing Auto Loader (bronze), silver transform, and multiple OCSF gold table sinks.*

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
| 2 | `source` | STRING | **Preset** — vendor name literal |
| 3 | `sourcetype` | STRING | **Preset** — log type literal |
| 4 | `time` | TIMESTAMP | **Preset** — extracted from payload |
| 5 | `date` | DATE | **Engine** — `CAST(time AS DATE)` |
| 6 | `data` / `value` | VARIANT / STRING | **Preset** — `"data"` (JSON) or `"value"` (text) |
| 7 | `_metadata` | STRUCT | **Engine** — contains `file_name`, `file_path`, `file_size`, `file_modification_time` |
| 8 | `processed_time` | TIMESTAMP | **Engine** — `CURRENT_TIMESTAMP()` |
| 9 | `data_policy` | STRUCT | **Preset** — optional; declared in `bronze.postTransform` for enterprise deployments requiring org context, data classification, and PII tracking. See [references/9-data-policy.md](../../.agents/skills/sailfish/references/9-data-policy.md). |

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
- **Bronze**: `value` field stores full log line + 4 preset columns + 4 engine-injected columns (8 columns total)
- **Silver**: Extract fields using regex: `REGEXP_EXTRACT(value, 'src=(\\S+)', 1) as source_ip` — all 8 bronze columns carried forward automatically
- **Gold**: Map extracted fields to OCSF schema + populate OCSF `metadata` STRUCT

### CSV with Header — variable / optional columns (e.g. VPC Flow Logs)
```
Bronze (data VARIANT w/ named keys) → Silver (try_variant_get extractions) → Gold (map to OCSF)
```
- **Bronze**: `loadAsSingleVariant: true` — header is consumed by the reader; each row becomes a VARIANT keyed by column name stored in `data` + 4 preset columns + 4 engine-injected columns (8 columns total)
- **Silver**: Extract with `try_variant_get(data, '$.column-name', 'type')` — absent optional columns return `NULL` without schema errors — all 8 bronze columns carried forward automatically
- **Gold**: Map extracted fields to OCSF schema + populate OCSF `metadata` STRUCT

### CSV with Header — fixed known columns
```
Bronze (named columns) → Silver (cast & clean) → Gold (map to OCSF)
```
- **Bronze**: Native Auto Loader CSV reader (`cloudFiles.header: true`), columns land directly by name + 4 preset columns + 4 engine-injected columns (8 columns total)
- **Silver**: Cast and clean: `CAST(timestamp AS TIMESTAMP) as event_time` — all 8 bronze columns carried forward automatically
- **Gold**: Map renamed fields to OCSF schema + populate OCSF `metadata` STRUCT

### CSV without Header
```
Bronze (value STRING) → Silver (from_csv to parse) → Gold (map to OCSF)
```
- **Bronze**: Load as text, `value` field stores full CSV line + 4 preset columns + 4 engine-injected columns (8 columns total)
- **Silver**: Parse with `from_csv(value, schema)` to extract typed columns — all 8 bronze columns carried forward automatically
- **Gold**: Map extracted fields to OCSF schema + populate OCSF `metadata` STRUCT

---

## OCSF Metadata Field Mapping

Gold layer tables include an OCSF `metadata` STRUCT that provides critical context about the event's origin, processing, and schema versioning. All 9 required metadata fields must be explicitly declared by the preset author in the gold `fields:` block — the engine does not auto-populate them. See [ref 4](../../.agents/skills/sailfish/references/4-gold-ocsf-mapping.md) for the required field list and [OCSF 1.7.0 compliance](https://schema.ocsf.io/1.7.0/objects/metadata).

### Metadata Field Mappings

| OCSF Metadata Field | How to Set | Description | Example Value |
|---------------------|-----------|-------------|---------------|
| `metadata.version` | `literal: "1.7.0"` | OCSF schema version — always `"1.7.0"` | `"1.7.0"` |
| `metadata.product.name` | `literal: <Product Name>` | Product that generated the event | `"Zeek"`, `"Cisco IOS"`, `"Cloudflare Gateway"` |
| `metadata.product.vendor_name` | `literal: <Vendor Name>` | Vendor of the product | `"Zeek Community"`, `"Cisco"`, `"Cloudflare"` |
| `metadata.log_provider` | `literal: <source>` — **must be a literal**, never `from: source` | The log source identifier | `"zeek"`, `"cisco"`, `"cloudflare"`, `"aws"` |
| `metadata.log_name` | `literal: <source_type>` — must match the preset's `sourcetype` value exactly | Log type name | `"conn"`, `"ios"`, `"gateway_dns"`, `"vpc_flowlogs"` |
| `metadata.log_format` | `literal: JSON` (or `syslog`, `CSV`) | Original format of the source data | `"JSON"`, `"syslog"`, `"CSV"` |
| `metadata.log_version` | `literal: "<source>@<source_type>:version@1.0"` | Schema version for change tracking | `"zeek@conn:version@1.0"` |
| `metadata.processed_time` | `expr: CURRENT_TIMESTAMP()` | When Sailfish processed the event | `2026-02-03T14:30:00Z` |
| `metadata.logged_time` | `from: time` | Original event timestamp | `2026-02-03T14:29:45Z` |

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

**Use Case:** When you update your OCSF mapping (e.g., add new enrichments or change field mappings), increment the schema version. This enables selective record deletion or reprocessing. See [Checkpoint Management — Checkpoint Resets](checkpoint-management.md#checkpoint-resets-in-sdp-spark-declarative-pipeline) for the full workflow.

### Example OCSF Metadata Structure

```json
{
  "metadata": {
    "version": "1.7.0",
    "product": {
      "name": "Zeek",
      "vendor_name": "Zeek Community"
    },
    "log_provider": "zeek",
    "log_name": "conn",
    "log_format": "JSON",
    "log_version": "zeek@conn:version@1.0",
    "processed_time": "2026-02-03T14:30:00.000Z",
    "logged_time": "2026-02-03T14:29:45.000Z"
  }
}
```

---

## Performance Optimization Guidelines

1. **Use `CLUSTER BY (time)` for all layers**: Cybersecurity queries are overwhelmingly time-based
2. **Partition by date sparingly**: Only for very large datasets (TB+ per day) to avoid small file problems
3. **Liquid Clustering**: For multi-dimensional queries, use `CLUSTER BY (time, src_endpoint.ip)` in Gold
4. **Filter pushdown**: Apply `preFilter` and `filter` in YAML to reduce data volume early
