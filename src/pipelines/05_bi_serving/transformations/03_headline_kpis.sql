-- One-row headline KPIs for the dashboard counters (a pipeline needs at least one table;
-- this one earns its keep). Recomputed on each refresh of the serving pipeline.
CREATE OR REFRESH MATERIALIZED VIEW headline_kpis
COMMENT 'Headline numbers across all demos (one row).'
AS SELECT
  (SELECT sum(total_allowed) FROM ${claims_fqn}.fin_monthly_payer_department
     WHERE service_month >= add_months(date_trunc('MONTH', current_date()), -12))         AS allowed_last_12_months,
  (SELECT sum(variance) FROM ${claims_fqn}.fin_contract_variance
     WHERE year(service_month) = year(current_date()))                                     AS net_contract_variance_ytd,
  (SELECT count(DISTINCT hvid) FROM ${cohorts_fqn}.cohort_membership)                      AS patients_in_cohorts,
  (SELECT count(DISTINCT nct_id) FROM ${research_fqn}.trial_criteria WHERE criteria.relevant_to_cohort) AS relevant_recruiting_trials,
  (SELECT count(*) FROM ${research_fqn}.research_candidates WHERE status = 'ELIGIBLE')      AS eligible_patient_trial_pairs,
  (SELECT count(DISTINCT mrn) FROM ${research_fqn}.research_candidates
     WHERE status = 'ELIGIBLE' AND has_upcoming_appointment)                               AS eligible_patients_with_upcoming_visit,
  (SELECT avg(accuracy) FROM ${clinical_ai_fqn}.extraction_accuracy)                       AS mean_ai_extraction_accuracy,
  (SELECT count(*) FROM ${clinical_ai_fqn}.clinical_notes_deidentified)                    AS notes_deidentified,
  current_timestamp()                                                                      AS computed_at;
