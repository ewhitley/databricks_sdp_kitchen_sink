-- =============================================================================
-- Trust, but verify: clinical plausibility checks on what the model returned.
-- Implausible values are dropped from the fact table (and counted), never silently used.
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE note_facts (
  CONSTRAINT plausible_hba1c   EXPECT (hba1c_pct IS NULL OR hba1c_pct BETWEEN 3 AND 20)     ON VIOLATION DROP ROW,
  CONSTRAINT plausible_bmi     EXPECT (bmi IS NULL OR bmi BETWEEN 10 AND 90)                ON VIOLATION DROP ROW,
  CONSTRAINT plausible_bp      EXPECT (bp_systolic IS NULL OR (bp_systolic BETWEEN 60 AND 260 AND bp_diastolic BETWEEN 30 AND 160 AND bp_systolic > bp_diastolic)) ON VIOLATION DROP ROW,
  CONSTRAINT plausible_lvef    EXPECT (lvef_pct IS NULL OR lvef_pct BETWEEN 5 AND 85)       ON VIOLATION DROP ROW,
  CONSTRAINT valid_smoking     EXPECT (smoking_status IN ('current', 'former', 'never', 'unknown'))
)
COMMENT 'Typed clinical facts per note (LLM-extracted, plausibility-checked).'
AS SELECT note_id, mrn, note_ts, department, facts.*, model_endpoint, extracted_at
FROM STREAM(note_facts_extracted)
WHERE facts IS NOT NULL;

CREATE OR REFRESH MATERIALIZED VIEW patient_latest_clinical_facts
COMMENT 'Most recent documented value of each fact per patient (consumed by the research pipeline).'
AS SELECT
  mrn,
  max_by(smoking_status, note_ts) FILTER (WHERE smoking_status <> 'unknown') AS smoking_status,
  max_by(hba1c_pct, note_ts)    FILTER (WHERE hba1c_pct IS NOT NULL)  AS latest_hba1c_pct,
  max_by(bmi, note_ts)          FILTER (WHERE bmi IS NOT NULL)        AS latest_bmi,
  max_by(bp_systolic, note_ts)  FILTER (WHERE bp_systolic IS NOT NULL) AS latest_bp_systolic,
  max_by(lvef_pct, note_ts)     FILTER (WHERE lvef_pct IS NOT NULL)   AS latest_lvef_pct,
  bool_or(is_pregnant AND note_ts >= current_timestamp() - INTERVAL 270 DAYS) AS possibly_pregnant,
  bool_or(research_interest)                                        AS expressed_research_interest,
  array_distinct(flatten(collect_list(medications)))                AS medications_ever_documented,
  count(*)                                                          AS notes_abstracted,
  max(note_ts)                                                      AS last_note_ts
FROM note_facts
GROUP BY mrn;
