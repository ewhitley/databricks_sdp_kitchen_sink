-- =============================================================================
-- Clinical notes land as JSON files (think: an HL7/FHIR DocumentReference export).
-- Auto Loader (STREAM read_files) picks up only NEW files on each update.
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE clinical_notes_raw (
  CONSTRAINT has_note_id EXPECT (note_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT has_text    EXPECT (length(text) > 50)  ON VIOLATION DROP ROW
)
COMMENT 'SYNTHETIC progress notes (contain PHI by design, to demo de-identification). Restrict access.'
AS SELECT
  note_id, mrn, to_timestamp(note_ts) AS note_ts, department, note_type, author, text,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '${landing_path}/clinical_notes/',
  format => 'json',
  schema => 'note_id STRING, mrn STRING, note_ts STRING, department STRING, note_type STRING, author STRING, text STRING'
);
