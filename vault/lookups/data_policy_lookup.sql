-- Data Policy Lookup Table
-- Stores per-feed data handling policy: org identity, classification, and reporter context.
-- Join key: feed_id extracted from the S3/volume path prefix (e.g. 'feed-abc123').
--
-- Preset join pattern (bronze lookups block):
--   join:
--     type: left
--     "on":
--       - REGEXP_EXTRACT(main._metadata.file_path, '(feed-[A-Za-z0-9_-]+)', 1) = lookup.feed_id
--   select:
--     - data_policy
--
-- Gold mapping: try_variant_get(data_policy, '$.org_name', 'STRING')

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.data_policy (
  feed_id     STRING  NOT NULL COMMENT 'Feed ID from volume path prefix (e.g. feed-abc123)',
  data_policy VARIANT          COMMENT 'Policy metadata — org, classification, reporter context'
) USING DELTA;

-- ── Insert a feed record ────────────────────────────────────────────────────
INSERT INTO <catalog>.<schema>.data_policy VALUES (
  'feed-abc123',
  CAST('{"service":"zeek_conn","org_name":"Acme Corp","org_id":"ACME-001","org_type":"enterprise","ou_name":null,"ou_uid":null,"confidentiality":"Internal","confidentiality_id":2,"category":"Security","category_id":6}' AS VARIANT)
);
