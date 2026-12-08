-- =============================================================================
-- SILVER: typed, cleaned claim lines + data quality expectations + quarantine.
--
-- 1) A TEMPORARY VIEW does the typing once (pipeline-private, not published).
-- 2) claim_lines keeps good rows; DROP ROW expectations remove bad ones and the
--    event log records pass/fail counts per rule (no extra code).
-- 3) claim_lines_quarantine receives exactly the rows that were dropped, with
--    the names of the rules they broke, so nothing disappears silently.
--
-- Dates are shifted forward ${date_shift_years} years so the 2020-2021 public
-- sample lines up with "today's" synthetic EHR events.
-- =============================================================================
CREATE TEMPORARY VIEW claim_lines_typed
COMMENT 'Typing + light standardization of bronze claim lines.'
AS SELECT
  nullif(trim(hvid), '')                                                       AS hvid,
  nullif(trim(claim_id), '')                                                   AS claim_id,
  sha2(concat_ws('||', claim_id, service_line_number, diagnosis_code,
                 procedure_code, date_service, line_charge), 256)              AS claim_line_key,
  claim_type,
  add_months(try_to_date(date_service, 'yyyy-MM-dd'), 12 * ${date_shift_years}) AS date_service,
  nullif(upper(replace(trim(diagnosis_code), '.', '')), '')                    AS diagnosis_code,
  nullif(trim(procedure_code), '')                                             AS procedure_code,
  nullif(patient_gender, '')                                                   AS patient_gender,
  try_cast(nullif(patient_year_of_birth, '') AS INT)                           AS patient_year_of_birth,
  nullif(patient_zip3, '')                                                     AS patient_zip3,
  nullif(patient_state, '')                                                    AS patient_state,
  nullif(place_of_service_std_id, '')                                          AS place_of_service_code,
  nullif(inst_drg_std_id, '')                                                  AS drg_code,
  nullif(revenue_code, '')                                                     AS revenue_code,
  try_cast(nullif(procedure_units_billed, '') AS DOUBLE)                       AS units_billed,
  nullif(line_charge, '')                                                      AS line_charge_raw,
  try_cast(nullif(line_charge, '') AS DECIMAL(12, 2))                          AS line_charge,
  try_cast(nullif(line_allowed, '') AS DECIMAL(12, 2))                         AS line_allowed,
  nullif(payer_type, '')                                                       AS payer_type,
  nullif(prov_rendering_npi, '')                                               AS prov_rendering_npi,
  nullif(prov_billing_npi, '')                                                 AS prov_billing_npi,
  nullif(prov_rendering_std_taxonomy, '')                                      AS prov_rendering_taxonomy,
  _ingested_at
FROM STREAM(claim_lines_bronze);

CREATE OR REFRESH STREAMING TABLE claim_lines (
  -- DROP ROW: bad rows are removed (and counted in the event log)
  CONSTRAINT has_patient         EXPECT (hvid IS NOT NULL)                               ON VIOLATION DROP ROW,
  CONSTRAINT has_claim_id        EXPECT (claim_id IS NOT NULL)                           ON VIOLATION DROP ROW,
  CONSTRAINT valid_service_date  EXPECT (date_service IS NOT NULL)                       ON VIOLATION DROP ROW,
  CONSTRAINT parseable_charge    EXPECT (line_charge_raw IS NULL OR line_charge IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_charge EXPECT (line_charge IS NULL OR line_charge >= 0)        ON VIOLATION DROP ROW,
  -- WARN (default): keep the row, just measure it
  CONSTRAINT has_diagnosis       EXPECT (diagnosis_code IS NOT NULL),
  CONSTRAINT has_payer           EXPECT (payer_type IS NOT NULL AND payer_type <> 'UNSPECIFIED'),
  -- FAIL UPDATE: a structural surprise (new claim type) should stop the line, not flow into finance reports
  CONSTRAINT known_claim_type    EXPECT (claim_type IN ('P', 'I'))                       ON VIOLATION FAIL UPDATE
)
COMMENT 'Typed claim lines that passed quality rules. P = professional, I = institutional.'
CLUSTER BY (hvid, date_service)
TBLPROPERTIES ('quality' = 'silver')
AS SELECT * FROM STREAM(claim_lines_typed);  -- expectations see output columns, so line_charge_raw stays (handy lineage too)

CREATE OR REFRESH STREAMING TABLE claim_lines_quarantine
COMMENT 'Claim lines rejected by claim_lines DROP ROW rules, with the rule names they failed. Review, fix upstream, reprocess.'
TBLPROPERTIES ('quality' = 'quarantine')
AS SELECT
  *,
  filter(array(
    CASE WHEN hvid IS NULL THEN 'has_patient' END,
    CASE WHEN claim_id IS NULL THEN 'has_claim_id' END,
    CASE WHEN date_service IS NULL THEN 'valid_service_date' END,
    CASE WHEN line_charge_raw IS NOT NULL AND line_charge IS NULL THEN 'parseable_charge' END,
    CASE WHEN line_charge < 0 THEN 'non_negative_charge' END
  ), r -> r IS NOT NULL) AS failed_rules
FROM STREAM(claim_lines_typed)
WHERE hvid IS NULL OR claim_id IS NULL OR date_service IS NULL
   OR (line_charge_raw IS NOT NULL AND line_charge IS NULL)
   OR line_charge < 0;
