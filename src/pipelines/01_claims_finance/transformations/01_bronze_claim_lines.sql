-- =============================================================================
-- BRONZE: raw claim lines, exactly as delivered (every column is a STRING).
--
-- STREAMING TABLE = incremental. Each update reads only rows that arrived since
-- the last update (the source is a Delta table, so SDP tracks the offset for you:
-- no watermark tables, no "WHERE load_date > (SELECT max(...))" bookkeeping).
--
-- ${claims_source_table} is a pipeline *configuration* value (see the
-- pipeline YAML), so the same code runs against the public sample or your own
-- claims feed.
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE claim_lines_bronze
COMMENT 'Raw claim lines streamed from the source table, untouched (all STRING), plus ingest metadata.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT
  *,
  current_timestamp() AS _ingested_at
FROM STREAM(${claims_source_table});
