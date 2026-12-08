-- =============================================================================
-- Segment profiles + an LLM-written persona name for each segment.
-- Only k rows (one per segment) go to the model, so this is cheap even as an MV.
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW segment_profiles
COMMENT 'One row per patient segment: size, utilization, spend, condition prevalence, and an AI-generated persona.'
AS
WITH s AS (
  SELECT
    segment_id,
    count(*)                                   AS patients,
    round(avg(age), 1)                         AS mean_age,
    round(avg(claims), 1)                      AS mean_claims,
    round(avg(er_visit_days), 2)               AS mean_er_visit_days,
    round(avg(institutional_claims), 2)        AS mean_institutional_claims,
    round(avg(telehealth_days), 2)             AS mean_telehealth_days,
    round(avg(total_allowed), 0)               AS mean_allowed_usd,
    round(avg(has_diabetes) * 100, 0)          AS pct_diabetes,
    round(avg(has_hypertension) * 100, 0)      AS pct_hypertension,
    round(avg(has_copd) * 100, 0)              AS pct_copd,
    round(avg(has_depression) * 100, 0)        AS pct_depression,
    round(avg(has_anxiety) * 100, 0)           AS pct_anxiety,
    round(avg(has_obesity) * 100, 0)           AS pct_obesity,
    round(avg(has_back_pain) * 100, 0)         AS pct_back_pain,
    max(model_version)                         AS model_version
  FROM patient_segments
  GROUP BY segment_id
),
named AS (
  SELECT s.*,
    from_json(ai_query(
      '${llm_endpoint}',
      concat('You label patient segments for a health system analytics team. Given these segment statistics ',
             '(means and % with condition), return a short persona name (2-4 words, no patient-identifying text) ',
             'and a one-sentence description an analyst would find useful. Stats: ', to_json(struct(s.*))),
      responseFormat => '{"type":"json_schema","json_schema":{"name":"persona","strict":true,"schema":{"type":"object","properties":{"persona":{"type":"string"},"description":{"type":"string"}},"required":["persona","description"],"additionalProperties":false}}}'
    ), 'persona STRING, description STRING') AS ai
  FROM s
)
SELECT * EXCEPT (ai), ai.persona AS persona, ai.description AS persona_description FROM named;
