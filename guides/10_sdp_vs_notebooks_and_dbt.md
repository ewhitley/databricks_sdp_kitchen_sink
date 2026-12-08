# 10 — SDP vs notebook tasks vs dbt: an honest comparison

Most research and finance analytics teams today run **SQL or Python notebooks as job tasks** (imperative:
"run these statements in this order"). Some use **dbt** (declarative SQL models compiled to statements).
**SDP** is declarative *and* owns the runtime: state, incrementality, CDC, streaming and quality.

| Concern | Notebooks as tasks | dbt (on Databricks) | SDP |
|---------|-------------------|---------------------|-----|
| Dependency order | You maintain the task DAG | Inferred from `ref()` | Inferred from the queries |
| Incremental loads | Hand-written watermarks, MERGE | `is_incremental()` macros, you own the logic | Streaming tables (exactly-once), automatic MV incremental refresh |
| SCD Type 2 | Hand-written MERGE | Snapshots (batch, timestamp/check strategy) | `AUTO CDC` from change streams **or** full snapshots, with out-of-order handling |
| Streaming / events | Separate Structured Streaming code | Not a streaming tool | Same language and graph as batch |
| Data quality | Separate checks | Tests (run after build) | Expectations inline: warn, drop or **fail before publish**; metrics in the event log |
| AI / ML | Anything goes, ungoverned | SQL AI functions in models | SQL AI functions, Python UDFs, UC models; streaming tables bound LLM cost |
| Python | Yes | Limited (Python models) | First-class, mixed with SQL in one pipeline |
| Config-driven generation | Copy-paste or custom frameworks | Jinja macros | Plain Python loops over YAML |
| Governance | Per-notebook | UC (via Databricks) | UC lineage, masks and row filters declared on the table |
| Deployment | Jobs + repos | dbt project + job | Bundles: pipelines, jobs, dashboards and Genie together |
| Portability | Databricks notebooks | **Many warehouses** | Databricks (Apache Spark Declarative Pipelines is open source in Spark 4.1+, but the managed features are Databricks) |
| Ecosystem | — | **Large package ecosystem**, wide familiarity | Growing |

**When SDP is the clear win:** event and CDC data (ADT feeds, registries), history (SCD2), data that arrives
continuously, quality gates that must block publishing, and AI enrichment that should run once per record.

**When to keep notebooks:** exploration, one-off analyses, and imperative workflows with side effects
(sending emails, calling external systems in a specific order). Orchestrate those as tasks *around* pipelines,
as `90_end_to_end.job.yml` does.

**When dbt still makes sense:** multi-warehouse portability, a team already fluent in dbt with large investments
in packages and tests, and pure batch SQL transformations. dbt and SDP can coexist: dbt for batch marts,
SDP for ingestion, CDC, streaming and AI. Both can run in the same Lakeflow job.

**Migration path from notebooks** (lowest risk first):
1. Wrap an existing notebook's final `CREATE OR REPLACE TABLE ... AS SELECT` as a materialized view. Same SQL, now with lineage and incremental refresh.
2. Replace the hand-built watermark and MERGE loads with streaming tables and `AUTO CDC`.
3. Move the checks notebook into expectations.
4. Put the lot in a bundle next to the jobs and dashboards that use it.
