-- =============================================================================
-- SCD TYPE 2 FROM MONTHLY FULL SNAPSHOTS  (the "hard thing made easy")
--
-- Credentialing sends a COMPLETE provider roster every month. We want history:
-- which department / affiliation was each provider in on any given date?
--
-- The hand-written version is a few hundred lines of MERGE logic: diff each snapshot
-- against the last, detect inserts/updates/deletes, close old rows, open new ones,
-- handle reruns and out-of-order loads. Here it is one statement:
--   * WITH VERSION picks the next unprocessed snapshot folder (ordered by date)
--   * SDP diffs it against the previous snapshot and maintains __START_AT/__END_AT
--   * providers missing from a snapshot are treated as deletes (row gets closed)
--   * re-running is safe: processed versions are remembered
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE provider_history
COMMENT 'SCD Type 2 provider roster built from monthly full snapshots. Current rows: __END_AT IS NULL.'
TBLPROPERTIES ('quality' = 'silver');

CREATE FLOW provider_history_from_snapshots
AS AUTO CDC INTO provider_history
FROM SNAPSHOT (
  SELECT npi, provider_name, specialty, department, affiliation, employment_type
  FROM read_files(
    '${landing_path}/provider_roster/',
    format => 'csv',
    header => true,
    schema => 'npi STRING, provider_name STRING, specialty STRING, department STRING, affiliation STRING, employment_type STRING, snapshot_date DATE'
  )
  WHERE snapshot_date = (SELECT version FROM current_snapshot_version())
)
WITH VERSION (
  -- next snapshot folder (snapshot_date=YYYY-MM-DD) newer than the last one processed
  SELECT min(snapshot_date) AS version
  FROM read_files(
    '${landing_path}/provider_roster/',
    format => 'csv',
    header => true,
    schema => 'npi STRING, snapshot_date DATE'
  )
  WHERE NOT EXISTS (SELECT 1 FROM last_snapshot_version())
     OR snapshot_date > (SELECT version FROM last_snapshot_version())
  HAVING min(snapshot_date) IS NOT NULL
)
KEYS (npi)
STORED AS SCD TYPE 2
TRACK HISTORY ON department, affiliation, employment_type, specialty;
