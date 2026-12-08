# 05 — Serving layer, AI/BI dashboard, Genie space

**Pipeline:** `resources/05_bi_serving.pipeline.yml` · **Dashboard:** `src/dashboards/sdp_kitchen_sink.lvdash.json` → (generated) `resources/80_dashboard.yml`
**Genie:** `resources/81_genie_space.yml`

![AI/BI dashboard: AI & data quality page](../images/dashboard.png)

## Why

BI tools and natural-language Q&A work best on **one well-described schema**. Our gold tables live in four
pipeline schemas. A small pipeline of **persistent UC views** gives consumers a stable contract without
copying data.

## How

- `01_business_views.sql`: `CREATE VIEW` statements over each pipeline's gold tables, with column-level meaning in the comments. Views store nothing and are always current.
- `02_observability_views.sql`: views over the **published event logs**: `data_quality_results`, `pipeline_runs`.
- `03_headline_kpis.sql`: a one-row KPI MV for dashboard counters. A pipeline needs at least one table, and this one earns its keep.
- **Dashboard**: three pages (Finance, Research recruitment, AI & data quality). Queries use **bare view names**, and the bundle sets `dataset_catalog` / `dataset_schema`, so the same JSON deploys to any workspace.
- **Genie space**: defined **inline in YAML** (`serialized_space`) instead of a `.geniespace.json` file, so table identifiers can use bundle variables. It includes table descriptions, instructions (units, value domains, "pairs not patients"), sample questions and a verified example SQL. **The PHI outreach queue is deliberately not exposed.**

Good live questions:
- "Which payer types were paid below contract this year, and by how much?"
- "Show monthly allowed amount by payer type for the last 12 months."
- "Which trials did the AI judge as not relevant to their cohort, and why?"
- "Which patient segment has the highest mean allowed amount?"

## Benefits

- One governed surface: masks and row filters on the underlying tables still apply through the views.
- Dashboards and Genie are **code in the bundle**, reviewed and deployed with the pipelines.
- Event-log views turn "is the data OK?" into a dashboard page instead of a support ticket.

## Costs and trade-offs

- Views add a hop. For heavy dashboards, point at MVs (pre-aggregated) instead.
- A SQL warehouse runs dashboard and Genie queries. Serverless warehouses auto-stop, but cost scales with usage.
- **Genie quality depends on curation**: descriptions, instructions, example SQL and benchmarks. Plan to iterate.
- The dashboard is **inlined into `resources/80_dashboard.yml`** by `src/dashboards/build_dashboard_resource.py`, so its "Ask Genie" button can reference this deployment's Genie space (`${resources.genie_spaces.sdp_kitchen_sink_genie.id}`). Edit `src/dashboards/sdp_kitchen_sink.lvdash.json`, then rerun the script. Don't hand-edit the YAML.
- To edit the dashboard in the UI and bring the changes back: `databricks bundle generate dashboard --existing-id <id>` (it writes the JSON), then rerun the script.

## Compared with other approaches

| | Extracts to an external BI tool | Analyst-written SQL per request | AI/BI dashboard + Genie on pipeline views |
|---|---|---|---|
| Data copies | Extract or import per report | None | None |
| Masks and row filters | Re-implemented in the BI tool | Applied | Applied (same Unity Catalog tables) |
| Freshness | Extract schedule | On demand | Always current views; MVs refreshed by the pipeline |
| Deployed with the pipelines | Separate | — | Yes, same bundle |
| Self-serve questions | Within the report's design | Queue for an analyst | Genie, within the curated tables |

**Where SDP is easier but you still have to know what you're doing:**
- **Naming and comments are the semantic layer.** Genie and dashboard authors rely on them. Write them for a reader who's never seen the pipeline.
- **Views vs materialized views.** Views are always current but re-run their query each time. Pre-aggregate in MVs where dashboards are heavy.

**Where SDP is *not* the best fit:**
- **Pixel-perfect or regulatory reports**, and rich enterprise semantic models. Power BI, Tableau and similar tools are stronger there. They can read the same governed tables, so you can use both.
- **Shared metric definitions across many tools.** Consider Unity Catalog [metric views](https://docs.databricks.com/aws/en/metric-views/) on top of these tables.

Docs: [Dashboards in bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/resources#dashboards) ·
[Genie](https://docs.databricks.com/aws/en/genie/) ·
[Event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs)
