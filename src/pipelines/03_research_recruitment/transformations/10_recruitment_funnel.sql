-- =============================================================================
-- The recruitment funnel: from phenotype to queued outreach, per cohort and trial.
-- Feeds the dashboard and answers the investigator's first question:
-- "how many patients could we realistically enroll?"
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW recruitment_funnel
COMMENT 'Patients per stage of the recruitment funnel, by cohort and trial.'
AS SELECT
  c.cohort,
  c.nct_id,
  c.brief_title,
  count(DISTINCT c.mrn)                                                        AS cohort_members_matched,
  count(DISTINCT CASE WHEN c.status = 'ELIGIBLE' THEN c.mrn END)               AS eligible,
  count(DISTINCT CASE WHEN c.status = 'ELIGIBLE' AND c.research_preference = 'OPT_IN' THEN c.mrn END) AS eligible_opted_in,
  count(DISTINCT CASE WHEN c.status = 'ELIGIBLE' AND c.has_upcoming_appointment THEN c.mrn END)        AS eligible_with_upcoming_visit,
  count(DISTINCT q.mrn)                                                        AS queued_for_outreach,
  count(DISTINCT CASE WHEN array_contains(c.exclusion_reasons, 'opted_out_of_research') THEN c.mrn END) AS excluded_opted_out
FROM research_candidates c
LEFT JOIN outreach_candidates_ranked q ON c.nct_id = q.nct_id AND c.mrn = q.mrn AND c.cohort = q.cohort
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW exclusion_reasons_summary
COMMENT 'Why candidates were excluded (one row per cohort x reason).'
AS SELECT cohort, reason, count(DISTINCT mrn) AS patients
FROM research_candidates
LATERAL VIEW explode(exclusion_reasons) r AS reason
GROUP BY ALL;
