-- =============================================================================
-- BRONZE: Epic registration (ADT) + research-preference events.
--
-- Two interface feeds (main campus, community clinics) land JSON in separate
-- folders, plus a one-time historical extract. Instead of UNION-ing streams
-- (fragile: adding a feed resets state), each source is its own FLOW into one table:
--   * epic_history_backfill : INSERT INTO ONCE -> runs one time (again only on full refresh)
--   * epic_<site>_feed      : continuous Auto Loader flows, each with its own checkpoint
-- Add a third hospital = add one CREATE FLOW. Existing flows are untouched.
--
-- The JSON schema is declared once in pipeline configuration (${epic_event_schema}).
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE epic_events_raw
COMMENT 'Raw Epic ADT^A04 / ADT^A08 / RESEARCH^PREF events from all feeds (SYNTHETIC).'
TBLPROPERTIES ('quality' = 'bronze');

CREATE FLOW epic_history_backfill
COMMENT 'One-time load of the historical extract.'
AS INSERT INTO ONCE epic_events_raw BY NAME
SELECT *, 'BACKFILL' AS feed, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files('${landing_path}/epic_events/backfill/', format => 'json', schema => '${epic_event_schema}');

CREATE FLOW epic_main_campus_feed
AS INSERT INTO epic_events_raw BY NAME
SELECT *, 'MAIN_CAMPUS' AS feed, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('${landing_path}/epic_events/main_campus/', format => 'json', schema => '${epic_event_schema}');

CREATE FLOW epic_community_clinics_feed
AS INSERT INTO epic_events_raw BY NAME
SELECT *, 'COMMUNITY_CLINICS' AS feed, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('${landing_path}/epic_events/community_clinics/', format => 'json', schema => '${epic_event_schema}');
