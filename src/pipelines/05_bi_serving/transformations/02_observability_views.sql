-- =============================================================================
-- OBSERVABILITY from the published pipeline EVENT LOGS (a UC table per pipeline).
-- Data quality, run history and freshness are just SQL - no extra tooling.
-- =============================================================================
CREATE VIEW pipeline_events
COMMENT 'Union of all demo pipeline event logs.'
AS
          SELECT '01 claims & finance'      AS pipeline, * FROM ${ops_fqn}.event_log_claims_finance
UNION ALL SELECT '02 config-driven cohorts' AS pipeline, * FROM ${ops_fqn}.event_log_config_driven
UNION ALL SELECT '03 research recruitment'  AS pipeline, * FROM ${ops_fqn}.event_log_research_recruitment
UNION ALL SELECT '04 clinical AI'           AS pipeline, * FROM ${ops_fqn}.event_log_clinical_ai;

CREATE VIEW data_quality_results
COMMENT 'Expectation pass/fail counts per pipeline update, dataset and rule (from event logs).'
AS SELECT
  pipeline,
  origin.update_id                         AS update_id,
  date_trunc('MINUTE', timestamp)          AS event_time,
  element_at(split(e.dataset, '\\.'), -1)  AS dataset,
  e.name                                   AS expectation,
  e.passed_records,
  e.failed_records,
  try_divide(e.failed_records, e.passed_records + e.failed_records) AS failure_rate
FROM pipeline_events
LATERAL VIEW explode(from_json(details:flow_progress.data_quality.expectations::string,
  'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) x AS e
WHERE event_type = 'flow_progress';

CREATE VIEW pipeline_runs
COMMENT 'One row per pipeline update: start, end, duration and final state.'
AS SELECT
  pipeline,
  origin.update_id                                             AS update_id,
  min(timestamp)                                               AS started_at,
  max(timestamp)                                               AS ended_at,
  timestampdiff(SECOND, min(timestamp), max(timestamp))        AS duration_seconds,
  max_by(details:update_progress.state::string, timestamp)     AS final_state
FROM pipeline_events
WHERE event_type = 'update_progress'
GROUP BY pipeline, origin.update_id;
