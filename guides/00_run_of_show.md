# Run of show — 60 minutes

**Audience:** research and finance analytics staff. They write a lot of SQL and run notebooks as scheduled
tasks; some use dbt. **Goal:** show that SDP makes the hard parts (incrementality, history, quality, AI,
governance) *declarative*, so their time goes to the analytics.

**Before the session (the day before):**
1. `databricks bundle run end_to_end`, then `databricks bundle run bi_serving`.
2. Open these in browser tabs:
   - the dashboard (all 3 pages)
   - pipeline **03** graph in the Lakeflow Pipelines Editor
   - pipeline **01** graph
   - the Genie space
   - `config/cohorts.yml` in the workspace file browser
3. Optional: unpause job **31 refresh research on Epic file arrival**. Pause it again afterwards.
4. Have one teammate who **is** in the PHI reader group, and one who isn't, ready to show the masks.

| Time | Segment | Show | Say |
|------|---------|------|-----|
| 0:00–0:05 | **The problem** | One slide or whiteboard: notebook chains → tasks → hand-built MERGEs, watermark tables, "did yesterday's job double-load?" | "Today you write the *how*. SDP lets you write the *what*." |
| 0:05–0:15 | **Demo 01: SQL you already know** | Pipelines Editor: `02_silver_claim_lines.sql`. Point at `CONSTRAINT ... EXPECT`. Open the graph, click `claim_lines`, show the **Expectations** tab (5,821 negative charges caught in a *public* sample) and the quarantine table. Then `03_provider_history_scd2.sql`. | "That is SCD Type 2 from 23 monthly snapshots, deletes included. Count the lines. Now picture the MERGE." Run the point-in-time query from guide 01. |
| 0:15–0:22 | **Demo 02: configuration, not code** | `config/cohorts.yml` → set `heart_failure: enabled: true` → `bundle deploy` → refresh pipeline 02 → a new `cohort_heart_failure` node appears. Show `quality_rules.yml`. | "A research coordinator can propose a cohort in a pull request. The pipeline, tests, and docs follow." |
| 0:22–0:35 | **Demo 03: Epic events → outreach** *(centerpiece)* | Pipeline 03 graph left to right: append flows (2 feeds + backfill), quarantine reasons, SCD2 demographics, SCD1 consent, trials from ClinicalTrials.gov, LLM criteria (**show the "not relevant" reasons**), candidates, queue. Run the **event simulator**, then refresh 03 (or let the file trigger fire). Watch the queue change. | "`expect_or_fail`: if an opted-out patient ever reaches this table, nothing publishes. That's a guarantee, not a code review." Show masked vs unmasked PHI with two users. |
| 0:35–0:45 | **Demo 04: AI in the pipeline** | `02_note_facts_ai.sql` (structured output). Dashboard page 3: **accuracy per field** (the hard cases are where it drops). De-identified note sample. Segment personas. | "Streaming table = each note is sent to the model once. Swap `llm_endpoint` and the accuracy table becomes a model comparison." |
| 0:45–0:50 | **Ask it in English** | Genie: "Which payer types were paid below contract this year?" then "Which trials did the AI judge as not relevant, and why?" | "Same governed tables. The PHI queue is deliberately not exposed to Genie." |
| 0:50–0:55 | **Visual + ops** | Lakeflow Designer (guide 08: open the deployed `payer_contract_explorer` flow, run the 82 job). Dashboard DQ table from event logs. | "Code-first and visual on the same governed data." |
| 0:55–1:00 | **Trade-offs + Q&A** | guide 10 table | Be honest: where notebooks or dbt still fit. |

**If something breaks live:** every pipeline has already run. Show the last successful update in the UI, and
the event log in the dashboard. The ClinicalTrials.gov API is external; if it's down, the existing `clinical_trials`
table stays as it was.

**Leave-behinds:** this repo, plus guides 07 (authoring), 09 (environments), and 10 (comparison).
