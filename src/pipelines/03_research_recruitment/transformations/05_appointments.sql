-- =============================================================================
-- Appointments: every registration (A04) is an encounter on the schedule.
-- Latest version of each appointment (CSN) via SCD Type 1; the "upcoming" window is a
-- materialized view because it depends on the current time.
-- =============================================================================
CREATE TEMPORARY VIEW appointment_events AS
SELECT csn, mrn, appointment_ts, department, visit_type, visit_reason, facility, feed, event_ts, event_id
FROM STREAM(epic_events)
WHERE event_type = 'ADT^A04';

CREATE OR REFRESH STREAMING TABLE appointments
COMMENT 'One row per scheduled encounter (CSN), latest registration wins.';

CREATE FLOW appointments_cdc AS AUTO CDC INTO appointments
FROM STREAM(appointment_events)
KEYS (csn)
SEQUENCE BY STRUCT(event_ts, event_id)
COLUMNS * EXCEPT (event_id)
STORED AS SCD TYPE 1;

CREATE OR REFRESH MATERIALIZED VIEW upcoming_appointments
COMMENT 'Appointments in the next ${outreach_window_days} days (the in-person recruitment opportunity).'
AS SELECT *
FROM appointments
WHERE appointment_ts BETWEEN current_timestamp() AND current_timestamp() + make_interval(0, 0, 0, ${outreach_window_days});
