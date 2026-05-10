# OCSF Metadata Struct Reference

The **metadata** top-level field appears on all OCSF event tables. It holds event provenance: product info, timestamps, correlation IDs, log context, data classification, and reporter identity. Use this reference when mapping pipeline or vendor fields into `metadata` in YAML or Spark.

## Struct shape

| Field | Type | Description |
|-------|------|-------------|
| `correlation_uid` | STRING | Correlation ID to link related events (e.g. same session or request). |
| `event_code` | STRING | Vendor or product event code. |
| `log_format` | STRING | Format of the original log (e.g. JSON, CEF, LEEF, syslog). |
| `log_level` | STRING | Log level (e.g. INFO, WARN, ERROR). |
| `log_name` | STRING | Name of the log or channel. Always use `literal:` in presets — never `from: sourcetype`. |
| `log_provider` | STRING | Provider of the log (e.g. vendor or system name). Always use `literal:` — never `from: source`. |
| `log_source` | STRING | Optional: specific component or path where the log originated (e.g. `Security`, `/var/log/auth.log`). |
| `log_version` | STRING | Version of the log format or schema (e.g. `okta@system_log:version@1.0`). |
| `logged_time` | TIMESTAMP | When the event was written to the log. Always `from: time` in presets. |
| `modified_time` | TIMESTAMP | When the record was last modified. |
| `original_time` | STRING | Original event time as reported by the source (often string); preserve for audit. |
| `processed_time` | TIMESTAMP | When the pipeline or normalizer handled the event. Always `expr: CURRENT_TIMESTAMP()`. |
| **`product`** | STRUCT | Product/vendor info (see below). |
| `profiles` | ARRAY\<STRING\> | Optional: OCSF profiles applied to the event. Use `CAST(NULL AS ARRAY<STRING>)` if unused. |
| `sequence` | INT | Optional: event sequence number within a session or stream. |
| **`data_classifications`** | ARRAY\<STRUCT\> | Array of data classification and handling records (see below). |
| **`reporter`** | STRUCT | Identity of the system or process that reported the event (see below). |
| `tags` | VARIANT | Arbitrary tags or labels (array or map). |
| `tenant_uid` | STRING | Tenant or organization identifier (multi-tenant). |
| `uid` | STRING | Unique identifier for this event record. |
| `version` | STRING | OCSF schema version (e.g. `1.7.0`). |

---

## Nested: `product`

| Field | Type | Description |
|-------|------|-------------|
| `name` | STRING | Product name (e.g. `Cisco IOS`, `Zeek`, `Cloudflare`). |
| `vendor_name` | STRING | Vendor or vendor product family. |
| `version` | STRING | Product or agent version. |

---

## Nested: `data_classifications`

`data_classifications` is **`ARRAY<STRUCT>`** — multiple classification records can be attached to one event. Because it is an array, ALTER TABLE cannot add sub-fields inside it via dot-notation (e.g. `metadata.data_classifications.custom_field` will fail). Extend via `labels` (`ARRAY<VARIANT>`) or add a top-level column instead.

| Field | Type | Description |
|-------|------|-------------|
| `confidentiality` | STRING | Confidentiality label (e.g. `Public`, `Internal`, `Confidential`, `Restricted`). |
| `confidentiality_id` | INT | Confidentiality enum ID. |
| `category` | STRING | Data category label (e.g. `PII`, `PHI`, `Financial`). |
| `category_id` | INT | Data category enum ID. |
| `status` | STRING | Classification status (e.g. `Active`, `Pending`, `Expired`). |
| `status_id` | INT | Classification status enum ID. |
| `uid` | STRING | Unique ID for this classification record. |
| `labels` | ARRAY\<VARIANT\> | Extensible labels for custom classification metadata. |

---

## Nested: `reporter`

Identifies the system or process that reported or forwarded the event.

| Field | Type | Description |
|-------|------|-------------|
| `name` | STRING | Reporter name (e.g. service name, pipeline identifier). |
| `uid` | STRING | Reporter unique identifier. |
| **`org`** | STRUCT | Organizational context of the reporter (see below). |

### `reporter.org`

| Field | Type | Description |
|-------|------|-------------|
| `name` | STRING | Organization name. |
| `uid` | STRING | Organization unique identifier. |
| `ou_name` | STRING | Organizational unit name. |
| `ou_uid` | STRING | Organizational unit unique identifier. |
| `type` | STRING | Organization type. |

---

## Spark DDL

```sql
STRUCT<
  correlation_uid: STRING,
  event_code: STRING,
  log_format: STRING,
  log_level: STRING,
  log_name: STRING,
  log_provider: STRING,
  log_source: STRING,
  log_version: STRING,
  logged_time: TIMESTAMP,
  modified_time: TIMESTAMP,
  original_time: STRING,
  processed_time: TIMESTAMP,
  product: STRUCT<name: STRING, vendor_name: STRING, version: STRING>,
  profiles: ARRAY<STRING>,
  sequence: INT,
  data_classifications: ARRAY<STRUCT<
    confidentiality: STRING,
    confidentiality_id: INT,
    category: STRING,
    category_id: INT,
    status: STRING,
    status_id: INT,
    uid: STRING,
    labels: ARRAY<VARIANT>
  >>,
  reporter: STRUCT<
    name: STRING,
    uid: STRING,
    org: STRUCT<name: STRING, uid: STRING, ou_name: STRING, ou_uid: STRING, type: STRING>
  >,
  tags: VARIANT,
  tenant_uid: STRING,
  uid: STRING,
  version: STRING
>
```

---

## Timestamp usage

| Field | Typical use |
|-------|-------------|
| `time` (top-level) | Canonical event occurrence time; use for querying and analytics. |
| `original_time` | Raw timestamp from source (string); preserve for audit. |
| `logged_time` | When the event was written to the log. |
| `processed_time` | When the pipeline or normalizer handled the event. |
| `modified_time` | Last update to the record (e.g. enrichment). |

---

## Preset mapping notes

- `metadata.log_provider` and `metadata.log_name` must always use `literal:` — never `from: source` or `from: sourcetype`. Hardcoding makes the intent explicit and avoids column dependency.
- `metadata.processed_time` — always `expr: CURRENT_TIMESTAMP()`.
- `metadata.logged_time` — always `from: time`.
- `metadata.log_source`, `metadata.profiles`, `metadata.sequence` — optional; use `CAST(NULL AS ...)` if not populated.
- `metadata.data_classifications` — `ARRAY<STRUCT>`. Cannot be extended via dot-notation ALTER TABLE. Populate via the inline `data_policy` postTransform block or a lookup table join (see `references/9-data-policy.md`), or leave NULL.
- `metadata.reporter` — optional; populate via `data_policy` or leave NULL.

---

## Where it's used

Every OCSF table in this repo has a `metadata` column with this shape. The `ocsf/` directory has a ready-made `metadata.*` field block for every event class.
