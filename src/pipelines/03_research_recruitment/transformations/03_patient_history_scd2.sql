-- =============================================================================
-- SCD TYPE 2 from a CHANGE STREAM: full demographic history per patient.
--
-- Every A04/A08 carries the patient's demographics as of that event. AUTO CDC:
--   * orders events per MRN by (event_ts, event_id) - late/out-of-order events are fine
--   * opens a new version ONLY when a tracked column actually changes
--     (an A04 for a routine visit with the same address does not create history noise)
--   * maintains __START_AT / __END_AT
-- Hand-written equivalent: MERGE + window functions + late-data handling + reruns.
-- =============================================================================
CREATE TEMPORARY VIEW demographic_changes AS
SELECT mrn, event_ts, event_id, given_name, family_name, birth_date, sex, phone, email,
       address_line, city, state, zip, preferred_language, is_restricted, is_deceased, source_system
FROM STREAM(epic_events)
WHERE event_type IN ('ADT^A04', 'ADT^A08');

CREATE OR REFRESH STREAMING TABLE patient_demographics_history
COMMENT 'SCD Type 2 patient demographics from Epic ADT events. Current row: __END_AT IS NULL. Contains PHI.'
TBLPROPERTIES ('quality' = 'silver');

CREATE FLOW patient_demographics_cdc AS AUTO CDC INTO patient_demographics_history
FROM STREAM(demographic_changes)
KEYS (mrn)
SEQUENCE BY STRUCT(event_ts, event_id)
COLUMNS * EXCEPT (event_id)
STORED AS SCD TYPE 2
TRACK HISTORY ON given_name, family_name, phone, email, address_line, city, state, zip, is_restricted, is_deceased;
