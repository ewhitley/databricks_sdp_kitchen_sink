-- =============================================================================
-- LLM EXTRACTION: free-text note -> discrete, typed clinical facts.
--
-- Why a STREAMING TABLE (not a materialized view)? Each note is sent to the model
-- exactly ONCE, when it first arrives. Re-running the pipeline does not re-bill
-- 10,000 old notes. (An MV with ai_query would recompute on refresh.)
--
-- responseFormat forces JSON matching our schema (structured output), and
-- failOnError => false keeps one bad call from failing the whole batch: errors
-- land in ai_error and are counted by an expectation.
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE note_facts_extracted (
  CONSTRAINT ai_call_succeeded EXPECT (ai_error IS NULL),
  CONSTRAINT parsed_json       EXPECT (facts IS NOT NULL)
)
COMMENT 'Facts extracted from each clinical note by an LLM (ai_query with structured output). One model call per note, ever.'
AS
WITH calls AS (
  SELECT
    note_id, mrn, note_ts, department,
    ai_query(
      '${llm_endpoint}',
      concat(
        'You are a clinical data abstractor. Extract facts from the progress note below. ',
        'Rules: use null when a fact is not documented; do not guess. ',
        'smoking_status is one of current|former|never|unknown. ',
        'hba1c_pct is the CURRENT measured HbA1c (ignore goals/targets). ',
        'If only weight (kg) and height (cm) are given, compute BMI = kg / (m^2), rounded to 1 decimal. ',
        'medications: generic names of CURRENT medications only, lowercase (ignore stopped meds). ',
        'research_interest is true only if the patient asks about or agrees to research/clinical trials; false if they decline or it is not mentioned.\n\n',
        'NOTE:\n', text
      ),
      responseFormat => '{
        "type": "json_schema",
        "json_schema": {
          "name": "note_facts",
          "strict": true,
          "schema": {
            "type": "object",
            "properties": {
              "smoking_status": {"type": "string", "enum": ["current", "former", "never", "unknown"]},
              "hba1c_pct":      {"type": ["number", "null"]},
              "bmi":            {"type": ["number", "null"]},
              "bp_systolic":    {"type": ["integer", "null"]},
              "bp_diastolic":   {"type": ["integer", "null"]},
              "lvef_pct":       {"type": ["integer", "null"]},
              "medications":    {"type": "array", "items": {"type": "string"}},
              "is_pregnant":    {"type": "boolean"},
              "research_interest": {"type": "boolean"}
            },
            "required": ["smoking_status", "hba1c_pct", "bmi", "bp_systolic", "bp_diastolic", "lvef_pct", "medications", "is_pregnant", "research_interest"],
            "additionalProperties": false
          }
        }
      }',
      failOnError => false
    ) AS resp
  FROM STREAM(clinical_notes_raw)
)
SELECT
  note_id, mrn, note_ts, department,
  from_json(
    resp.result,
    'smoking_status STRING, hba1c_pct DOUBLE, bmi DOUBLE, bp_systolic INT, bp_diastolic INT, lvef_pct INT, medications ARRAY<STRING>, is_pregnant BOOLEAN, research_interest BOOLEAN'
  ) AS facts,
  resp.errorMessage AS ai_error,
  '${llm_endpoint}' AS model_endpoint,
  current_timestamp() AS extracted_at
FROM calls;
