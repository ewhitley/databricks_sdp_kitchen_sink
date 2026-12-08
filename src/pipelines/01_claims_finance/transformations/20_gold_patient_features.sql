-- =============================================================================
-- Patient-level utilization features. Consumed by:
--   * the ML training job (patient clustering, registered in Unity Catalog)
--   * the clinical AI pipeline (scores clusters) and research pipeline (evidence)
-- One definition, many consumers, lineage tracked automatically in Unity Catalog.
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW patient_utilization_features (
  CONSTRAINT one_row_per_patient EXPECT (hvid IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'One row per patient: utilization, spend, care-setting mix and chronic-condition flags.'
AS SELECT
  hvid,
  max(patient_gender)                                         AS sex,
  max(year(current_date()) - patient_year_of_birth)           AS age,
  max_by(payer_type, date_service)                            AS latest_payer_type,
  count(DISTINCT claim_id)                                    AS claims,
  count(DISTINCT date_service)                                AS service_days,
  count(DISTINCT diagnosis_code)                              AS distinct_diagnoses,
  count(DISTINCT prov_rendering_npi)                          AS distinct_providers,
  count(DISTINCT department)                                  AS distinct_departments,
  count(DISTINCT CASE WHEN claim_type = 'I' THEN claim_id END)              AS institutional_claims,
  count(DISTINCT CASE WHEN place_of_service_code = '23' THEN date_service END) AS er_visit_days,
  count(DISTINCT CASE WHEN place_of_service_code IN ('02', '10') THEN date_service END) AS telehealth_days,
  coalesce(sum(line_allowed), 0)                              AS total_allowed,
  coalesce(sum(line_charge), 0)                               AS total_charge,
  max(CASE WHEN diagnosis_code LIKE 'E11%' THEN 1 ELSE 0 END) AS has_diabetes,
  max(CASE WHEN diagnosis_code LIKE 'I10%' THEN 1 ELSE 0 END) AS has_hypertension,
  max(CASE WHEN diagnosis_code LIKE 'J44%' THEN 1 ELSE 0 END) AS has_copd,
  max(CASE WHEN diagnosis_code RLIKE '^F3[23]' THEN 1 ELSE 0 END) AS has_depression,
  max(CASE WHEN diagnosis_code LIKE 'F41%' THEN 1 ELSE 0 END) AS has_anxiety,
  max(CASE WHEN diagnosis_code LIKE 'E66%' THEN 1 ELSE 0 END) AS has_obesity,
  max(CASE WHEN diagnosis_code LIKE 'E78%' THEN 1 ELSE 0 END) AS has_hyperlipidemia,
  max(CASE WHEN diagnosis_code LIKE 'M54%' THEN 1 ELSE 0 END) AS has_back_pain,
  min(date_service)                                           AS first_service_date,
  max(date_service)                                           AS last_service_date
FROM claim_lines_enriched
GROUP BY hvid;
