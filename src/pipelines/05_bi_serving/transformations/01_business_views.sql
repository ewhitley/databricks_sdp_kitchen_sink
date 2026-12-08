-- =============================================================================
-- SERVING LAYER: persistent Unity Catalog VIEWS defined in a pipeline.
-- One schema for BI tools / Genie, sourced from four pipelines' schemas.
-- Views store nothing (always current); masks and row filters on the
-- underlying tables still apply to whoever queries the view.
-- =============================================================================
CREATE VIEW finance_monthly
COMMENT 'Monthly charges / allowed amounts by payer type, claim type, department and affiliation.'
AS SELECT * FROM ${claims_fqn}.fin_monthly_payer_department;

CREATE VIEW contract_variance
COMMENT 'Actual vs contract-expected allowed amounts by month, payer, claim type and department. Negative variance = potential underpayment.'
AS SELECT * FROM ${claims_fqn}.fin_contract_variance;

CREATE VIEW condition_cost_drivers
COMMENT 'Allowed amounts and patients per 3-character ICD-10 category and payer type.'
AS SELECT * FROM ${claims_fqn}.fin_condition_cost_drivers;

CREATE VIEW cohort_summary
COMMENT 'Research cohort feasibility: size and demographics per YAML-defined cohort.'
AS SELECT * FROM ${cohorts_fqn}.cohort_summary;

CREATE VIEW recruitment_funnel
COMMENT 'Patients per recruitment stage by cohort and ClinicalTrials.gov study.'
AS SELECT * FROM ${research_fqn}.recruitment_funnel;

CREATE VIEW exclusion_reasons
COMMENT 'Why cohort members were excluded from trials (cohort x reason).'
AS SELECT * FROM ${research_fqn}.exclusion_reasons_summary;

CREATE VIEW outreach_queue
COMMENT 'Ranked research outreach queue. PHI columns masked and restricted patients filtered for non-PHI readers.'
AS SELECT * FROM ${research_fqn}.research_outreach_queue;

CREATE VIEW recruiting_trials
COMMENT 'Recruiting studies per cohort with AI-parsed criteria and plain-language summary.'
AS SELECT cohort, nct_id, brief_title, phases, lead_sponsor, minimum_age_years, maximum_age_years,
          size(us_site_states) AS us_states_with_sites,
          criteria.relevant_to_cohort, criteria.relevance_reason, criteria.plain_language_summary,
          criteria.hba1c_min, criteria.hba1c_max, criteria.bmi_min, criteria.bmi_max,
          criteria.excludes_pregnancy, criteria.excludes_current_smokers
   FROM ${research_fqn}.trial_criteria;

CREATE VIEW ai_extraction_accuracy
COMMENT 'Accuracy of LLM fact extraction from clinical notes vs ground truth, per field and model.'
AS SELECT * FROM ${clinical_ai_fqn}.extraction_accuracy;

CREATE VIEW patient_segments
COMMENT 'Patient segments (UC-registered KMeans model) with AI-generated persona names.'
AS SELECT * FROM ${clinical_ai_fqn}.segment_profiles;
