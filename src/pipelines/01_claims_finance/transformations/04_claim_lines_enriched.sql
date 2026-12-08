-- =============================================================================
-- POINT-IN-TIME JOIN: attribute each claim line to the department the rendering
-- provider belonged to ON THE DATE OF SERVICE (not today's department).
-- This is why we keep SCD2 history: finance and research both need "as-of" truth.
--
-- MATERIALIZED VIEW: SDP decides whether to refresh incrementally or recompute;
-- serverless + row tracking lets it process only what changed.
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW claim_lines_enriched
COMMENT 'Claim lines + provider attributes as of the date of service (point-in-time SCD2 join).'
CLUSTER BY AUTO
AS SELECT
  c.*,
  date_trunc('MONTH', c.date_service)              AS service_month,
  p.provider_name                                  AS rendering_provider_name,
  coalesce(p.specialty, 'Unknown')                 AS rendering_specialty,
  coalesce(p.department, 'Unattributed')           AS department,
  coalesce(p.affiliation, 'Unknown')               AS affiliation
FROM claim_lines c
LEFT JOIN provider_history p
  ON  c.prov_rendering_npi = p.npi
  AND c.date_service >= p.__START_AT
  AND (p.__END_AT IS NULL OR c.date_service < p.__END_AT);
