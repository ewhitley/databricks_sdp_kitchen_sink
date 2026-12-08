-- =============================================================================
-- Eligibility criteria are free text written for humans. An LLM turns them into
-- computable fields we can match on, plus a plain-language summary a coordinator
-- can start from (IRB-approved language is still required before outreach).
-- ~15 trials per cohort -> a few dozen small calls per refresh.
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW trial_criteria (
  CONSTRAINT ai_call_succeeded EXPECT (ai_error IS NULL),
  CONSTRAINT criteria_parsed   EXPECT (criteria IS NOT NULL)
)
COMMENT 'Structured eligibility criteria extracted by an LLM from each trial''s free-text criteria.'
AS
WITH calls AS (
  SELECT
    t.cohort, nct_id, brief_title, phases, lead_sponsor, sex, minimum_age_years, maximum_age_years, us_site_states,
    ai_query(
      '${llm_endpoint}',
      concat(
        'Extract machine-checkable eligibility criteria from this clinical trial. Use null when not stated. ',
        'hba1c_min/hba1c_max and bmi_min/bmi_max are numeric inclusion bounds. ',
        'excludes_pregnancy / excludes_current_smokers are true only if explicitly excluded. ',
        'key_exclusions: up to 5 short phrases. plain_language_summary: 2 sentences at an 8th-grade reading level, ',
        'describing what the study is testing and who it is for. ',
        'relevant_to_cohort: true only if patients whose main condition is "', d.title, '" (identified from claims) ',
        'are a plausible target population; false for a different disease that merely shares a word ',
        '(e.g. pulmonary arterial hypertension vs essential hypertension) or for healthy-volunteer-only studies.',
        '\n\nTITLE: ', brief_title, '\nCONDITIONS: ', array_join(conditions, ', '),
        '\n\nCRITERIA:\n', left(eligibility_criteria, 12000)
      ),
      responseFormat => '{"type":"json_schema","json_schema":{"name":"criteria","strict":true,"schema":{"type":"object","properties":{
        "hba1c_min":{"type":["number","null"]},"hba1c_max":{"type":["number","null"]},
        "bmi_min":{"type":["number","null"]},"bmi_max":{"type":["number","null"]},
        "excludes_pregnancy":{"type":"boolean"},"excludes_current_smokers":{"type":"boolean"},
        "key_exclusions":{"type":"array","items":{"type":"string"}},
        "plain_language_summary":{"type":"string"},
        "relevant_to_cohort":{"type":"boolean"},"relevance_reason":{"type":"string"}},
        "required":["hba1c_min","hba1c_max","bmi_min","bmi_max","excludes_pregnancy","excludes_current_smokers","key_exclusions","plain_language_summary","relevant_to_cohort","relevance_reason"],
        "additionalProperties":false}}}',
      failOnError => false
    ) AS resp
  FROM clinical_trials t
  JOIN ${cohorts_schema_fqn}.cohort_definitions d ON t.cohort = d.cohort
  WHERE eligibility_criteria IS NOT NULL
)
SELECT
  * EXCEPT (resp),
  from_json(resp.result, 'hba1c_min DOUBLE, hba1c_max DOUBLE, bmi_min DOUBLE, bmi_max DOUBLE, excludes_pregnancy BOOLEAN, excludes_current_smokers BOOLEAN, key_exclusions ARRAY<STRING>, plain_language_summary STRING, relevant_to_cohort BOOLEAN, relevance_reason STRING') AS criteria,
  resp.errorMessage AS ai_error
FROM calls;
