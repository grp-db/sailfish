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
--   prefix: "dp_"
--
-- Gold mapping: try_variant_get(dp_data_policy, '$.org_name', 'STRING')

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.data_policy (
  feed_id     STRING  NOT NULL COMMENT 'Feed ID from volume path prefix (e.g. feed-abc123)',
  data_policy VARIANT          COMMENT 'Policy metadata — org, classification, reporter context'
) USING DELTA;
