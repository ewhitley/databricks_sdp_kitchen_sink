-- Reference data that "arrives" as a CSV drop in a volume. A batch read_files in a
-- MATERIALIZED VIEW is the simplest correct choice: small, replaced wholesale.
CREATE OR REFRESH MATERIALIZED VIEW payer_contracts (
  CONSTRAINT valid_period   EXPECT (effective_from <= effective_to) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_rate     EXPECT (expected_allowed_pct BETWEEN 0 AND 1) ON VIOLATION FAIL UPDATE
)
COMMENT 'Expected allowed-to-charge ratio by payer type, claim type and contract period.'
AS SELECT *
FROM read_files(
  '${landing_path}/reference/payer_contracts/',
  format => 'csv',
  header => true,
  schema => 'contract_id STRING, payer_type STRING, claim_type STRING, effective_from DATE, effective_to DATE, expected_allowed_pct DECIMAL(5,4)'
);
