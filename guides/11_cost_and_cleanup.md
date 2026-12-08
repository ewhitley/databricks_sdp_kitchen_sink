# 11 — Cost awareness and cleanup

## Cost design in this repo

| Lever | Where |
|-------|-------|
| Serverless, **triggered** pipelines (not continuous) | every `*.pipeline.yml` |
| Development mode pauses triggers | `mode: development` in `databricks.yml` |
| LLM calls in **streaming tables**, so each note is processed once | `04_clinical_ai/02_note_facts_ai.sql`, `05_notes_deidentified.sql` |
| Bounded LLM inputs (trials per cohort, k segments) | `config/recruitment.yml`, `07_segment_profiles.sql` |
| Small, cheap default model | `llm_endpoint` variable |
| Tags on every resource (`demo`, `module`) for billing attribution | `presets.tags` and `tags:` |

## What it actually cost

These figures come from the billing system tables for the day this repo was built. That day included several
full rebuilds, failed attempts while debugging, and the final ~13-minute end-to-end run, so one clean rebuild
costs less. The prices are **list prices**; your contract rates may differ.

| Product | DBUs | List cost (USD) | What it is |
|---|---|---|---|
| Model serving / AI Functions | ~71 | ~$6.90 | `ai_query` on Claude Haiku (note facts, trial criteria, personas) and `ai_mask` |
| Pipelines (serverless) | ~12 | ~$5.20 | All five pipelines, every update that day |
| Jobs (serverless) | ~1 | ~$0.40 | Synthetic data setup, model training, simulator |
| **Total** | | **~$12.50** | Excludes the SQL warehouse used by the dashboard and Genie |

Takeaways:
- **The LLM was more than half the bill**, even with a small model and once-per-note processing. LLM cost scales with *new* rows and prompt size, not with how often the pipeline runs. Test on a sample before pointing it at a full corpus.
- **Pipeline compute was small** because everything is triggered and incremental. A full refresh reprocesses everything, which is why the rebuild job is a deliberate, occasional action.

## Measuring cost

Pipelines and jobs carry their own IDs in billing records. That includes LLM calls made from inside a pipeline,
which carry the pipeline's ID. Join to the Lakeflow system tables to get names:

```sql
-- DBUs and list cost per demo pipeline/job and product, last 7 days
WITH latest AS (   -- these tables keep a row per change; use each resource's latest name
  SELECT * FROM (
    SELECT pipeline_id AS id, name, change_time FROM system.lakeflow.pipelines
    UNION ALL
    SELECT job_id, name, change_time FROM system.lakeflow.jobs
  )
  QUALIFY row_number() OVER (PARTITION BY id ORDER BY change_time DESC) = 1
),
demo AS (SELECT id, name FROM latest WHERE name LIKE '%SDP Kitchen Sink%')
SELECT d.name, u.billing_origin_product,
       round(sum(u.usage_quantity), 2)                      AS dbus,
       round(sum(u.usage_quantity * p.pricing.default), 2)  AS list_usd
FROM system.billing.usage u
JOIN demo d
  ON d.id = coalesce(u.usage_metadata.dlt_pipeline_id, u.usage_metadata.job_id)
LEFT JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name AND u.cloud = p.cloud AND u.usage_unit = p.usage_unit
 AND u.usage_end_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
WHERE u.usage_date >= current_date() - 7
GROUP BY ALL
ORDER BY list_usd DESC;
```

Notes:
- Billing data usually lags by a few hours.
- `custom_tags['demo'] = 'sdp_kitchen_sink'` also works for most usage (every resource is tagged), but matching on IDs is more complete.
- Some AI usage, such as `ai_mask`, may be attributed to the identity that ran it rather than to a pipeline. Filter `identity_metadata.run_as` and `usage_metadata.endpoint_name` to catch it.
- The dashboard and Genie run on your SQL warehouse, which is billed per warehouse. Filter `usage_metadata.warehouse_id`.

## Cleanup

```bash
# 1. A registered model can't be deleted while it has versions, so delete them first
#    (use the model's full name as shown in Catalog Explorer)
databricks model-versions delete <catalog>.<schema>.<model_name> 1 --profile <p>   # repeat for each version
# 2. Remove everything the bundle created
databricks bundle destroy --profile <p>     # pipelines, jobs, schemas (and their tables), dashboard, Genie space, model
```

If you skip step 1, `destroy` stops with `... is not empty. The function has N model versions(s)`. Delete the
versions and run `destroy` again; it picks up where it stopped.

Dropping schemas deletes the tables and the landing volume's files. Destroy is irreversible, so check the target first.
