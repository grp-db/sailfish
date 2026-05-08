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
  CAST('{"service":"<Service>","org_name":"<Org Name>","org_unit":"<Org Unit>","org_abbr":"<Org-Unit Abbreviation>","org_id":"<Org ID>","org_type":"<internal|external|partner|vendor>"}' AS VARIANT)
);

-- ── Upsert multiple feed records (idempotent) ───────────────────────────────
MERGE INTO <catalog>.<schema>.data_policy AS target
USING (
  SELECT feed_id, data_policy FROM VALUES
    ('<feed-id-1>', CAST('{"service":"<Service>","org_name":"<Org Name>","org_unit":"<Org Unit>","org_abbr":"<Org-Unit Abbreviation>","org_id":"<Org ID>","org_type":"<internal|external|partner|vendor>"}' AS VARIANT)),
    ('<feed-id-2>', CAST('{"service":"<Service>","org_name":"<Org Name>","org_unit":"<Org Unit>","org_abbr":"<Org-Unit Abbreviation>","org_id":"<Org ID>","org_type":"<internal|external|partner|vendor>"}' AS VARIANT))
  AS t(feed_id, data_policy)
) AS source
ON target.feed_id = source.feed_id
WHEN MATCHED THEN UPDATE SET data_policy = source.data_policy
WHEN NOT MATCHED THEN INSERT (feed_id, data_policy) VALUES (source.feed_id, source.data_policy);
