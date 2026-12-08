-- =============================================================================
-- SCD TYPE 1: the patient's CURRENT research-contact preference (latest event wins,
-- even if events arrive out of order). This is the consent gate for outreach.
-- =============================================================================
CREATE TEMPORARY VIEW preference_changes AS
SELECT mrn, event_ts, event_id, research_preference, preference_channel, event_ts AS preference_recorded_at
FROM STREAM(epic_events)
WHERE event_type = 'RESEARCH^PREF';

CREATE OR REFRESH STREAMING TABLE research_preferences
COMMENT 'Current research-contact preference per patient (SCD Type 1, latest event wins).';

CREATE FLOW research_preferences_cdc AS AUTO CDC INTO research_preferences
FROM STREAM(preference_changes)
KEYS (mrn)
SEQUENCE BY STRUCT(event_ts, event_id)
COLUMNS * EXCEPT (event_ts, event_id)
STORED AS SCD TYPE 1;
