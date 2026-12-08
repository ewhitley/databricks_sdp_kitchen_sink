-- =============================================================================
-- EVALUATE THE MODEL, IN THE PIPELINE. Synthetic notes were generated from known
-- facts, so we can score extraction accuracy per field on every run. Swap the
-- llm_endpoint config to compare models; the history of this table is your eval log.
-- (With real notes you would use a chart-reviewed sample as ground truth.)
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW extraction_accuracy (
  CONSTRAINT accuracy_floor EXPECT (accuracy >= 0.80)  -- warn: shows up in the DQ dashboard if a model regresses
)
COMMENT 'Per-field accuracy of LLM fact extraction vs. the ground truth the synthetic notes were generated from.'
AS
WITH j AS (
  SELECT f.*, t.smoking_status AS t_smoking, t.hba1c_pct AS t_hba1c, t.bmi AS t_bmi,
         t.bp_systolic AS t_sys, t.bp_diastolic AS t_dia, t.lvef_pct AS t_lvef,
         t.medications AS t_meds, t.is_pregnant AS t_preg, t.research_interest AS t_interest
  FROM note_facts f JOIN ${raw_schema_fqn}.notes_ground_truth t USING (note_id)
),
scored AS (
  SELECT model_endpoint, 'smoking_status' AS field, (smoking_status <=> t_smoking) AS correct FROM j
  UNION ALL SELECT model_endpoint, 'hba1c_pct',   coalesce(abs(hba1c_pct - t_hba1c) <= 0.05, hba1c_pct IS NULL AND t_hba1c IS NULL) FROM j
  UNION ALL SELECT model_endpoint, 'bmi',         coalesce(abs(bmi - t_bmi) <= 0.25, bmi IS NULL AND t_bmi IS NULL) FROM j
  UNION ALL SELECT model_endpoint, 'blood_pressure', (bp_systolic <=> t_sys) AND (bp_diastolic <=> t_dia) FROM j
  UNION ALL SELECT model_endpoint, 'lvef_pct',    (lvef_pct <=> t_lvef) FROM j
  UNION ALL SELECT model_endpoint, 'medications', array_sort(transform(medications, m -> lower(trim(m)))) <=> array_sort(t_meds) FROM j
  UNION ALL SELECT model_endpoint, 'is_pregnant', (is_pregnant <=> t_preg) FROM j
  UNION ALL SELECT model_endpoint, 'research_interest', (research_interest <=> t_interest) FROM j
)
SELECT model_endpoint, field, count(*) AS notes_scored, count_if(correct) AS correct,
       round(count_if(correct) / count(*), 4) AS accuracy
FROM scored
GROUP BY model_endpoint, field;
