-- Data Policy Lookup Table
-- Stores per-feed data handling policy: org identity, classification, and reporter context.
-- Join key: feed_id extracted from the S3/volume path prefix (e.g. '<feed-id>').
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
  feed_id     STRING  NOT NULL COMMENT 'Feed ID from volume path prefix (e.g. <feed-id>)',
  data_policy VARIANT          COMMENT 'Policy metadata — org, classification, reporter context'
) USING DELTA;

-- ── Insert a feed record ────────────────────────────────────────────────────
INSERT INTO <catalog>.<schema>.data_policy VALUES (
  '<feed-id>',
  CAST('{"service":"<source>_<source_type>","org_name":"<Org Name>","org_id":"<ORG-ID>","org_type":"<internal|external|partner|vendor>","ou_name":null,"ou_uid":null,"confidentiality":"<confidentiality>","confidentiality_id":<1|2|3|4|5|6|99>,"category":"<category>","category_id":<1|2|3|4|5|6|99>}' AS VARIANT)
);
