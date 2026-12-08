# 03 — From an Epic registration event to a research outreach queue

**Pipeline:** `resources/03_research_recruitment.pipeline.yml` · **Code:** `src/pipelines/03_research_recruitment/transformations/`
**Simulator:** `resources/11_simulator.job.yml` · **Event-driven trigger:** `resources/31_research_on_arrival.job.yml`

![Pipeline 03 graph](../images/pipeline_03_graph.png)

## Why

The best moment to approach a patient about a study is **right before a visit they already scheduled**. In
practice that means joining four things that live in different systems and move at different speeds:

- **Who qualifies clinically**: claims-based phenotypes (demo 02) plus facts from notes (demo 04).
- **What studies are recruiting**, and their eligibility criteria, which are written as free text.
- **Who has an appointment soon**: registration (ADT) events from the EHR.
- **Who said "yes" or "no" to research contact**: consent, which must *always* win.

This is very hard to do correctly with nightly notebooks. Late and duplicate events, demographic changes,
consent changes and history all compound. Here it is one pipeline graph.

## How (walk the graph left to right)

| Step | File | SDP feature | Notes |
|------|------|-------------|-------|
| Ingest 2 interface feeds + history | `01_epic_events_bronze.sql` | **Append flows** into one streaming table; `INSERT INTO ONCE` backfill | Adding a hospital = adding a `CREATE FLOW`. No UNION, no state reset. The JSON schema is declared once in pipeline config. |
| Validate + de-duplicate | `02_epic_events_silver.py` | `expect_all_or_drop`, `dropDuplicatesWithinWatermark` | One rule dict drives both the expectations and `epic_events_quarantine` (missing MRN, unknown type, future timestamps). |
| Demographic history | `03_patient_history_scd2.sql` | `AUTO CDC ... STORED AS SCD TYPE 2 TRACK HISTORY ON ...` | A routine visit with unchanged demographics adds no history noise. Out-of-order events are handled by `SEQUENCE BY STRUCT(event_ts, event_id)`. |
| Consent | `04_research_preferences_scd1.sql` | `AUTO CDC ... SCD TYPE 1` | Latest preference wins, even if events arrive out of order. |
| Appointments | `05_appointments.sql` | SCD1 by CSN + "upcoming" MV | The window comes from the `outreach_window_days` variable. |
| Recruiting trials | `06_clinical_trials.py` | **Custom PySpark data source** (`spark.read.format("clinicaltrials")`) | Search terms come from `cohorts.yml`. One Spark partition per condition. |
| Computable criteria | `07_trial_criteria_ai.sql` | `ai_query` with **structured output** | Pulls out HbA1c/BMI bounds, pregnancy/smoker exclusions, a plain-language summary, and **"is this trial really for this cohort?"** |
| Match + score | `08_research_candidates.py` | Python MV; scoring SQL generated from `recruitment.yml` | Every pair is kept with `status`, `exclusion_reasons` and `needs_chart_review`, so the funnel is explainable. |
| Outreach queue | `09_research_outreach_queue.py` | **`expect_or_fail`**, **column masks**, **row filter** | See "Guarantees" below. |
| Funnel | `10_recruitment_funnel.sql` | MVs | For the dashboard. |

### The LLM catches what keyword search can't

Searching ClinicalTrials.gov for "type 2 diabetes" returns prevention studies that **exclude** people with
diabetes. Searching "hypertension" returns *pulmonary arterial* hypertension. In our run the model flagged
**5 of 15** diabetes trials and **10 of 15** hypertension trials as not relevant, each with a one-sentence reason:

```sql
SELECT cohort, brief_title, criteria.relevance_reason
FROM <catalog>.<prefix>_research.trial_criteria
WHERE NOT criteria.relevant_to_cohort;
```

### Guarantees, declared rather than reviewed

1. `@dp.expect_or_fail("never_contact_opted_out", ...)` and `never_contact_deceased`. If a bug ever lets one of
   these patients into the queue, **the update fails and nothing is published.**
2. **Column masks**: `patient_name`, `phone` and `email` use the UC function `mask_phi`. Members of `phi_reader_group` see values; everyone else sees `[REDACTED]`.
3. **Row filter**: patients flagged restricted (VIP or employee, `confidentiality = "R"` on the ADT message) are invisible unless you're in the PHI reader group.
4. The **funnel is computed from an unmasked private view**, so counts don't depend on who ran the pipeline.

### Live: make events arrive

```bash
databricks bundle run epic_event_simulator --params appointments=150   # drops new A04/A08/RESEARCH^PREF files
databricks bundle run research_recruitment                             # or unpause job 31 and wait ~2 min
```

Some simulated patients change their preference to `OPT_OUT`. Show them disappearing from the queue on the next refresh.

## Benefits

- **Correctness by construction** for the classic event-processing traps: duplicates, late data, out-of-order updates, history and consent precedence.
- **Explainability.** Every queued patient has a `score_explanation`, and every excluded pair has reasons. Investigators and IRBs can audit the logic.
- **Mixed languages where each fits best.** SQL for CDC and SQL AI functions. Python for dedup, the API data source and generated scoring.
- **Governance travels with the table**, to the dashboard, Genie and any notebook.

## Costs and trade-offs

- **Claims ≠ the EHR problem list.** Claims phenotypes lag and miss things. Real deployments add EHR problem lists and labs. The pattern is the same.
- **LLM criteria parsing is assistive.** Treat `relevant_to_cohort` and the criteria bounds as a coordinator's first pass, not a determination. The `needs_chart_review` flags exist for this reason.
- **External API dependency.** If ClinicalTrials.gov is unreachable, the trials MV update fails. The previously published table remains and downstream reads stay consistent. For production, land API results to files on a schedule and ingest them with Auto Loader (pattern 3 in the [API ingestion docs](https://docs.databricks.com/aws/en/ldp/api-ingestion)).
- **The trials and criteria MVs recompute on refresh.** That's about 90 small LLM calls each time. At larger scale, ingest trials as an append-only stream and parse criteria in a streaming table so each trial is parsed once (see demo 04).
- **Masks and row filters on MVs/STs are Public Preview.** The reader also needs access to the UC functions.
- **This is not an IRB-approved process.** Outreach language, contact policy and minimum-necessary access need your institution's review.

## Compared with other approaches

| Problem in this demo | Notebook + scheduled task | Hand-written Structured Streaming | dbt | SDP |
|---|---|---|---|---|
| Two feeds plus a history backfill into one table | `UNION`, re-read everything, or manage watermark tables | One query per feed or a union, with a checkpoint per query to manage | Batch only; an incremental model with a manual filter | Append flows plus a `ONCE` backfill flow; add a feed by adding a flow |
| Duplicates re-sent by the interface engine | Window/`ROW_NUMBER` over all history every run | `dropDuplicatesWithinWatermark` (same API), but you manage state and checkpoints | Dedup in SQL over the full table or an incremental window | Same API; the runtime manages state and checkpoints |
| Out-of-order demographic updates (SCD2) | Custom `MERGE` with sequencing logic | `foreachBatch` + `MERGE`, plus your own ordering logic | Snapshots capture current state only; out-of-order events need custom logic | `AUTO CDC ... SEQUENCE BY` |
| Latest consent wins (SCD1) | `MERGE` with "only if newer" guards | Same, inside `foreachBatch` | Incremental model with careful `unique_key` and ordering | `AUTO CDC ... SCD TYPE 1` |
| "Never contact an opted-out patient" | A separate check, if anyone writes one | Same | A test that runs after the table is built | `expect_or_fail`: the table doesn't publish |

**Where SDP is easier but you still have to know what you're doing:**
- **Event semantics.** `SEQUENCE BY` needs a field that really orders events. Wall-clock arrival time usually isn't one. Here it's `STRUCT(event_ts, event_id)`.
- **Watermarks are a trade-off.** A longer dedup window catches later duplicates but holds more state.
- **SCD1 vs SCD2 is a business decision.** Consent is SCD1 (only the latest matters for contact). An auditor may also want consent *history*. That's a second flow, not a flag.
- **A governance guarantee is only as good as its predicate.** `never_contact_opted_out` checks the joined status. If consent can arrive through another channel, model it.

**Where SDP is *not* the best fit:**
- **Sub-second, per-event actions** (for example paging a coordinator the moment a patient checks in). That's an operational system or Real-Time Mode, not a minutes-latency analytics pipeline.
- **Writing back to the EHR or a CTMS** (OnCore, REDCap). Use the vendor's APIs from a job or app. The pipeline produces the governed queue they read from.
- **Arbitrary custom stateful logic**, such as complex sessionization with custom timers. Raw Structured Streaming gives you more control, at the cost of managing it yourself.

Docs: [Append flows](https://docs.databricks.com/aws/en/ldp/flows) ·
[AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc) ·
[Custom data sources](https://docs.databricks.com/aws/en/pyspark/datasources) ·
[Row filters and column masks](https://docs.databricks.com/aws/en/tables/row-and-column-filters) ·
[ClinicalTrials.gov API](https://clinicaltrials.gov/data-api/api)
