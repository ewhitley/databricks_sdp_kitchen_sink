-- =============================================================================
-- GOLD: financial analytics, as declarative MVs. Keep the business dimensions
-- (month, payer, claim type, department, specialty) so dashboards and Genie can
-- slice without coming back to engineering.
-- =============================================================================

CREATE OR REFRESH MATERIALIZED VIEW fin_monthly_payer_department
COMMENT 'Monthly charges, allowed amounts and volumes by payer type, claim type and department.'
AS SELECT
  service_month,
  payer_type,
  CASE claim_type WHEN 'P' THEN 'Professional' WHEN 'I' THEN 'Institutional' END AS claim_type,
  department,
  affiliation,
  count(*)                                   AS claim_lines,
  count(DISTINCT claim_id)                   AS claims,
  count(DISTINCT hvid)                       AS patients,
  sum(line_charge)                           AS total_charge,
  sum(line_allowed)                          AS total_allowed,
  try_divide(sum(line_allowed), sum(line_charge)) AS allowed_to_charge_ratio
FROM claim_lines_enriched
GROUP BY ALL;

-- Contract variance: are we being paid what the contract says?
CREATE OR REFRESH MATERIALIZED VIEW fin_contract_variance (
  CONSTRAINT every_line_has_contract EXPECT (contract_id IS NOT NULL)
)
COMMENT 'Actual vs contractually expected allowed amounts. Negative variance = potential underpayment to investigate.'
AS SELECT
  c.service_month,
  c.payer_type,
  c.claim_type,
  c.department,
  k.contract_id,
  k.expected_allowed_pct,
  count(*)                                              AS priced_lines,
  sum(c.line_charge)                                    AS total_charge,
  sum(c.line_allowed)                                   AS actual_allowed,
  sum(c.line_charge * k.expected_allowed_pct)           AS expected_allowed,
  sum(c.line_allowed) - sum(c.line_charge * k.expected_allowed_pct) AS variance,
  try_divide(sum(c.line_allowed) - sum(c.line_charge * k.expected_allowed_pct),
             sum(c.line_charge * k.expected_allowed_pct)) AS variance_pct
FROM claim_lines_enriched c
LEFT JOIN payer_contracts k
  ON  c.payer_type = k.payer_type
  AND c.claim_type = k.claim_type
  AND c.date_service BETWEEN k.effective_from AND k.effective_to
WHERE c.line_charge IS NOT NULL AND c.line_allowed IS NOT NULL
GROUP BY ALL;

-- Which conditions drive spend? (3-character ICD-10 category)
-- In this source, diagnosis codes and dollar amounts sit on DIFFERENT lines of a claim, so a line-level
-- sum would be empty. Instead: total allowed per claim, split evenly across the claim's distinct
-- diagnosis categories (so category totals still add up to real dollars, with no double counting).
CREATE OR REFRESH MATERIALIZED VIEW fin_condition_cost_drivers
COMMENT 'Allowed amounts and patients by 3-character ICD-10 category and payer type. Each claim''s allowed amount is split evenly across its distinct diagnosis categories.'
AS WITH claim_allowed AS (          -- dollars per claim and payer (a claim's lines can carry different payers)
  SELECT claim_id, payer_type, sum(line_allowed) AS claim_allowed
  FROM claim_lines_enriched
  WHERE line_allowed IS NOT NULL
  GROUP BY claim_id, payer_type
),
claim_dx AS (                       -- distinct diagnosis categories per claim, and how many
  SELECT claim_id, hvid, icd10_category, count(*) OVER (PARTITION BY claim_id) AS n_categories
  FROM (SELECT DISTINCT claim_id, hvid, substr(diagnosis_code, 1, 3) AS icd10_category
        FROM claim_lines_enriched WHERE diagnosis_code IS NOT NULL)
),
claim_dx_weighted AS (
  SELECT d.icd10_category, d.hvid, d.claim_id, a.payer_type, a.claim_allowed / d.n_categories AS allocated_allowed
  FROM claim_dx d
  JOIN claim_allowed a USING (claim_id)
)
SELECT
  icd10_category,
  payer_type,
  count(DISTINCT hvid)                                       AS patients,
  count(DISTINCT claim_id)                                   AS claims,
  sum(allocated_allowed)                                     AS total_allowed,
  try_divide(sum(allocated_allowed), count(DISTINCT hvid))   AS allowed_per_patient
FROM claim_dx_weighted
GROUP BY ALL;

-- A published (persistent) UC VIEW: no storage, always current, governed like a table.
CREATE VIEW v_department_scorecard
COMMENT 'Department scorecard for the current calendar year (a persistent UC view defined in the pipeline).'
AS SELECT
  department,
  sum(claims)                                        AS claims,
  sum(patients)                                      AS patient_months,
  sum(total_charge)                                  AS total_charge,
  sum(total_allowed)                                 AS total_allowed,
  try_divide(sum(total_allowed), sum(total_charge))  AS allowed_to_charge_ratio
FROM fin_monthly_payer_department
WHERE year(service_month) = year(current_date())
GROUP BY department;
