# Spark Declarative Pipelines — Kitchen Sink (healthcare research & finance edition)

[![tests](https://github.com/ewhitley/databricks_sdp_kitchen_sink/actions/workflows/tests.yml/badge.svg)](https://github.com/ewhitley/databricks_sdp_kitchen_sink/actions/workflows/tests.yml)

A runnable, end-to-end demo of **Lakeflow Spark Declarative Pipelines (SDP)** on Databricks, built for
analytics teams in academic medicine (clinical research and financial analytics) who mostly work today with
**static SQL in notebooks scheduled as job tasks**, and sometimes dbt.

Everything is deployed with one **Declarative Automation Bundle (DAB)** and runs on **serverless** compute.
**There is no real patient data anywhere in this repo.** All data is synthetic, a public Databricks sample, or
public reference data. See [About the data](#about-the-data).

## The story

> You're the research and finance analytics team at an academic medical center. Leadership wants two things:
> **fill clinical studies faster with the right patients**, and **find out where contract revenue is leaking**.
> You have the data, but you're struggling with:
>
> - **Data at different speeds.** Claims arrive monthly. EHR registration events arrive all day. Clinical facts
>   are buried in free-text notes. Recruiting studies live on an external website.
> - **A pile of scheduled notebooks.** Hundreds of SQL notebooks, copied and tweaked per cohort or department.
>   No tests. The first sign of a failure is an analyst saying the numbers look wrong.
> - **Hard things done by hand.** Provider and patient history (SCD Type 2), late and duplicate events, and
>   consent changes that *must* win: each is a few hundred lines of MERGE logic that only one person understands.
> - **Governance as an afterthought.** PHI is copied into extracts. Restricted (VIP or employee) patients show up
>   where they shouldn't. Nobody can prove an opted-out patient was never contacted.
> - **AI pilots that don't ship.** Someone tried an LLM on notes, eyeballed 20 results, and stopped. There was no
>   accuracy number and no idea what it would cost at scale.

This repo walks that team through one possible answer, built on Databricks and Spark Declarative Pipelines:

| The struggle | What the demo shows | Where |
|---|---|---|
| Data at different speeds | Streaming tables, Auto Loader, append flows and a REST API source in the same graph. Each source is processed incrementally, at its own pace. | 01, 03 |
| A pile of notebooks | Pipelines declare *what* each table is. Order, retries and incremental refresh are handled for you. Repeated variants (cohorts, reference tables, rules) come from YAML. | 01, 02 |
| Hard things by hand | `AUTO CDC` gives SCD1/SCD2 from change events *and* from monthly snapshots, in a few lines each. | 01, 03 |
| Governance as an afterthought | Column masks and row filters on the published tables. An outreach queue that **fails to publish** if it ever contains an opted-out or deceased patient. | 03 |
| AI pilots that don't ship | LLM fact extraction scored for accuracy on every run, billed once per note, and a registered ML model scored by alias. | 04 |
| "Is the data OK?" | Quality rules live in each table's definition. Results land in queryable event-log tables, a dashboard page and a Genie space. | 05, 06 |

## Why pipelines? (the proposed benefits)

These are the benefits we think a team like the one above can expect. The guides also spell out the costs.

1. **Less code for the hard parts.** SCD2, CDC, de-duplication and incremental aggregation become declarations instead of hand-written MERGE logic. Less code means fewer subtle bugs.
2. **Correctness by default.** Incremental processing is exactly-once. Dependency order is inferred from the SQL. A failed update never publishes half its results.
3. **Quality you can't forget to run.** Rules are part of each table. Bad rows are dropped or quarantined, and broken invariants stop the pipeline, *before* anyone downstream sees the data.
4. **One place for SQL, Python and AI.** Analysts keep writing SQL. Python appears only where it earns its keep (config-driven tables, API sources, scoring). LLM and ML calls are just more columns.
5. **Governed and traceable.** Every table lands in Unity Catalog with lineage, permissions, masks and an audit trail. Nothing is extracted to a side copy.
6. **Pay for what's new.** Serverless, triggered pipelines process only new or changed data, so expensive steps such as LLM calls run once per record.
7. **Reviewable like software.** Pipelines, jobs, dashboards and the Genie space are files in Git, deployed with one bundle. (This repo ships only a `dev` target, because it's a demo; a real project adds a production target.)

What it **doesn't** remove: you still need to understand your data, choose keys and grain correctly, and know
which dataset type fits which job. Each guide has a **"Compared with other approaches"** section that is honest
about where SDP helps, where it is neutral, and where something else is a better fit.

> **What you'll see:** SQL and Python in the same pipeline · data quality expectations with quarantine ·
> pipelines generated from YAML · SCD Type 1 and Type 2 in a few lines (from change streams *and* from monthly
> snapshots) · Epic-style registration events driving research-candidate outreach · a public REST API
> (ClinicalTrials.gov) as a Spark data source · LLMs extracting clinical facts **and being scored for accuracy
> inside the pipeline** · de-identification with `ai_mask` · a Unity Catalog ML model scored by alias ·
> column masks and row filters on PHI · an AI/BI dashboard and a Genie space · observability from the event log.

```mermaid
flowchart LR
  subgraph Sources
    S1[(samples.healthverity<br/>claims sample)]
    S2[/Epic ADT + research-pref<br/>JSON events/]
    S3[/Monthly provider<br/>roster snapshots/]
    S4[/Clinical notes/]
    S5{{ClinicalTrials.gov API}}
    Y[[config/*.yml]]
  end
  subgraph P01[01 claims & finance · SQL]
    C1[bronze → silver + quarantine] --> C2[provider SCD2<br/>AUTO CDC FROM SNAPSHOT] --> C3[point-in-time join] --> C4[finance gold + patient features]
  end
  subgraph P02[02 config-driven · Python+YAML]
    R1[reference tables] --> R2[conformed claims<br/>YAML rules] --> R3[cohort_* x N]
  end
  subgraph P04[04 clinical AI]
    A1[notes] --> A2[ai_query facts] --> A3[accuracy vs truth]
    A1 --> A4[ai_mask de-id]
    M[(UC model<br/>@champion)] --> A5[patient segments + LLM personas]
  end
  subgraph P03[03 research recruitment · SQL+Python]
    E1[append flows] --> E2[dedup + DQ] --> E3[SCD2 demographics<br/>SCD1 consent · appointments]
    T1[trials data source] --> T2[LLM-parsed criteria]
    E3 --> X[matching + scoring] --> Q[governed outreach queue]
    T2 --> X
  end
  S1 --> C1
  S3 --> C2
  C4 --> R2
  Y --> R1 & R2 & R3 & X
  S2 --> E1
  S5 --> T1
  S4 --> A1
  C4 --> M
  R3 --> X
  A2 --> X
  P01 & P02 & P03 & P04 --> BI[05 serving views] --> D[AI/BI dashboard] & G[Genie space]
```

## The demos

| # | Module | Language | The "wow" | Guide |
|---|--------|----------|-----------|-------|
| 01 | Claims & finance | SQL | Typed claims + DROP/WARN/FAIL expectations + quarantine; **SCD2 from monthly full snapshots** in one statement; point-in-time attribution; contract variance | [guides/01](guides/01_claims_finance_sql.md) |
| 02 | Config-driven cohorts | Python + YAML | Add a research cohort by editing YAML: the graph grows a table; DQ rules are YAML too | [guides/02](guides/02_config_driven_yaml.md) |
| 03 | Research recruitment | SQL + Python | Epic registration events → SCD1/SCD2 → live trials from ClinicalTrials.gov → LLM-parsed eligibility → scored, **governed** outreach queue that *cannot* contain an opted-out patient | [guides/03](guides/03_research_recruitment.md) |
| 04 | Clinical AI | SQL + Python | LLM fact extraction from notes **with accuracy measured every run**; `ai_mask` de-id; UC-registered segmentation model with LLM-written personas | [guides/04](guides/04_clinical_ai.md) |
| 05 | Serving, dashboard, Genie | SQL | Pipeline-defined UC views; one dashboard; natural-language Q&A | [guides/05](guides/05_bi_dashboard_genie.md) |
| — | Data quality & observability | SQL | Event log published to UC → DQ and run history are just queries | [guides/06](guides/06_data_quality_observability.md) |
| — | Authoring & debugging | — | Pipelines Editor, dry runs, selective refresh, local unit tests | [guides/07](guides/07_authoring_and_debugging.md) |
| — | Lakeflow Designer (visual) | — | No-code visual prep alongside code-first SDP | [guides/08](guides/08_lakeflow_designer.md) |
| — | Environments & wheels | — | Why a shared wheel, how deps are declared, version pinning | [guides/09](guides/09_environments_and_wheels.md) |
| — | SDP vs notebooks vs dbt | — | Honest comparison for teams deciding | [guides/10](guides/10_sdp_vs_notebooks_and_dbt.md) |

**Presenting?** Start with the [1-hour run of show](guides/00_run_of_show.md).

### What it looks like

| | |
|---|---|
| **Pipeline graph** (demo 03: Epic events → SCD1/SCD2 → trials → outreach queue) | **Expectations** on `claim_lines` (demo 01: 5,821 negative charges dropped from a public sample) |
| ![Pipeline 03 graph](images/pipeline_03_graph.png) | ![Expectations tab](images/expectations.png) |
| **AI/BI dashboard**, "AI & data quality" page: LLM accuracy scored every run, de-id, segments, expectations as queries (demo 05) | **Lakeflow Designer** flow: payer underpayment explorer, no code (guide 08) |
| ![Dashboard](images/dashboard.png) | ![Designer flow](images/designer_flow.png) |

## About the data

**No real patient, provider-organization or institutional data is used anywhere.** Every input is one of these:

| Data | Source | Real or synthetic? |
|---|---|---|
| Claims (~410K claim lines, ~1,500 patients) | `samples.healthverity.claims_sample_synthetic`, the sample dataset that ships with Databricks | **Synthetic.** Dates are shifted forward 5 years (configurable) so they line up with the simulated EHR events. |
| Patient demographics (names, birth dates, addresses, phones, MRNs) | Generated with [Faker](https://faker.readthedocs.io/) with a fixed seed, for the synthetic patient IDs in the claims sample | **Synthetic.** Emails use the reserved `example.org` domain. |
| Epic-style registration (ADT) and research-preference events | Generated by `src/lib/kitchen_sink_lib/synthetic/epic.py` | **Synthetic.** It includes deliberately bad and duplicate records so the quality rules have something to catch. |
| Clinical notes, and the "answer key" used to score AI extraction | Generated from templates by `src/lib/kitchen_sink_lib/synthetic/notes.py` | **Synthetic.** |
| Provider roster history (23 monthly snapshots) | Generated by `src/lib/kitchen_sink_lib/synthetic/providers.py` | **Synthetic.** Names come from Faker. Departments and affiliations are invented. |
| Payer contracts | Generated by the setup job | **Synthetic.** The rates are illustrative, not anyone's real contract terms. |
| Recruiting clinical trials | The public [ClinicalTrials.gov API](https://clinicaltrials.gov/data-api/api) | **Real, public** study listings. Patients are matched to studies only inside your workspace. The only things sent to ClinicalTrials.gov are the condition search terms from `config/cohorts.yml` and the recruiting-status and country filters. |
| ICD-10 chapters, place-of-service codes | `config/reference/*.csv` | **Public** standard code lists. |
| Research departments and coordinator queues | `config/reference/research_departments.csv` | **Invented** for the demo. |
| AI outputs (extracted facts, trial criteria, segment names) | Produced by the LLM and the clustering model from the inputs above | Derived from synthetic or public data. |

Two details worth knowing:
- **Provider NPIs** come from the synthetic claims sample and may follow, or coincide with, real NPI formats. NPIs are public registry identifiers, not PHI. Every name or attribute attached to them here is fake.
- **Contact details are fictional by construction.** Phone numbers use the `555-0100`–`555-0199` range reserved for fiction, and emails use `example.org`. Faker names can still coincide with real people's names. The demo never contacts anyone.

The PHI-protection features (masks, row filters, `ai_mask`, salted keys) are demonstrated on this synthetic data
so you can see how they'd behave on real data. Using them on real PHI still needs your institution's privacy,
security and IRB review.

## Preview and recently released features

Everything runs on the default `CURRENT` pipeline channel. A few features are new, so behavior may differ on older workspaces:

| Feature | Used in | If it doesn't work in your workspace |
|---|---|---|
| SQL `AUTO CDC ... FROM SNAPSHOT` | 01 `provider_history` | Set `channel: PREVIEW` on that pipeline, or use the Python API (`dp.create_auto_cdc_from_snapshot_flow`) |
| Row filters and column masks on pipeline tables | 03 `research_outreach_queue` | Check that your workspace supports them (see the [Unity Catalog pipelines docs](https://docs.databricks.com/aws/en/ldp/unity-catalog)). Or move the mask to a view over the table |
| AI Functions (`ai_query` structured output, `ai_mask`) | 03, 04 | Need Foundation Model APIs in your region. Change `llm_endpoint` if the default model isn't available |
| Lakeflow Designer | 82 job, guide 08 | GA, but the file format is still evolving. Open the flow and choose **Regenerate code** if prompted |
| Genie spaces as bundle resources | 81 | Needs a recent Databricks CLI (see Prerequisites). Upgrade the CLI if `genie_spaces` is rejected |

## Prerequisites

- A Databricks workspace with **Unity Catalog**, **serverless** compute for jobs and pipelines, a serverless or pro **SQL warehouse**, and access to the `samples` catalog.
- **Foundation Model APIs** (pay-per-token) enabled. The default model is `databricks-claude-haiku-4-5`; change it with the `llm_endpoint` variable.
- Outbound internet from serverless to `clinicaltrials.gov`, needed only by demo 03's trials source.
- Permission to create schemas in one catalog.
- Databricks CLI **v0.270+** and [`uv`](https://docs.astral.sh/uv/), which builds the wheel.
- Optional: an account group for PHI readers (default name `sdp_ks_phi_readers`). If you're not in it, you'll see masked PHI, which is the point of the demo.

## Configure (nothing workspace-specific is committed)

The bundle has **no defaults** for catalog, schema prefix, or warehouse. Supply them locally:

```bash
mkdir -p .databricks/bundle/dev
cat > .databricks/bundle/dev/variable-overrides.json <<'EOF'
{ "catalog": "<your_catalog>", "schema_prefix": "sdp_ks", "warehouse_name": "<sql_warehouse_display_name>" }
EOF
```

`.databricks/` is gitignored. Alternatives are `BUNDLE_VAR_catalog=...` environment variables or `--var="catalog=..."`.
The bundle looks up the warehouse ID from `warehouse_name` at deploy time, so you never copy an ID.
Select your workspace with `--profile <name>` (or `DATABRICKS_CONFIG_PROFILE`). No host is stored in `databricks.yml`.

Optional variables: `llm_endpoint`, `phi_reader_group`, `outreach_window_days` (default 14), and `deid_salt`.

## Deploy and run

```bash
databricks bundle validate --strict --profile <p>
databricks bundle deploy --profile <p>                    # builds the wheel, creates schemas, pipelines, jobs, dashboard, Genie
databricks bundle run end_to_end --profile <p>            # ~15 min from empty: data -> 01 -> 02 -> model -> 04 -> 03
databricks bundle run bi_serving --profile <p>            # refresh the serving views + KPI table for the dashboard
```

During a demo, simulate new activity from the EHR:

```bash
databricks bundle run epic_event_simulator --profile <p> --params appointments=150,new_notes=20,release_provider_snapshot=true
databricks bundle run research_recruitment --profile <p>  # or unpause the file-arrival job (31) and let it react
```

In `dev`, resource names are prefixed per developer (`[dev you] ...`, `dev_you_sdp_ks_*` schemas), so teammates don't collide.

## Repository layout

```
databricks.yml                 bundle: variables (no defaults), targets, wheel artifact
resources/                     one YAML per resource (schemas, pipelines, jobs, model, dashboard, Genie)
config/                        YAML that DRIVES pipelines: cohorts, quality rules, sources, scoring  + reference CSVs
src/lib/                       kitchen_sink_lib wheel: config parsing, scoring, ClinicalTrials.gov data source, synthetic generators
src/pipelines/01..05/          pipeline source (SQL and Python side by side)
src/setup/, src/jobs/          synthetic data setup, event simulator, model training
src/dashboards/                AI/BI dashboard JSON + script that inlines it into resources/80_dashboard.yml
src/designer/                  Lakeflow Designer visual data prep (parameterized; run by job 82)
tests/                         pytest for the library (runs locally, no cluster)
guides/                        why / how / benefits / trade-offs for each demo
.github/workflows/              free CI: unit tests, wheel build, dashboard drift check
```

Run the unit tests locally:

```bash
uv run --isolated --no-project --python 3.12 --with pytest --with pyyaml --with faker python -m pytest -q tests
```

## Cost notes

Everything is serverless and triggered, so nothing runs unless you start it. The file-arrival job is paused in `dev`.
LLM calls are bounded by design: notes go through a **streaming table**, so each note is billed once; trials are capped per cohort; segment naming makes one call per segment.
See [guides/11_cost_and_cleanup.md](guides/11_cost_and_cleanup.md) for cleanup (`databricks bundle destroy`) and cost queries.

## Disclaimer

This is demo code with synthetic data. Nothing here is medical advice or a validated clinical algorithm.
The cohort definitions, eligibility logic, and scoring weights are illustrative only. Real research recruitment
needs IRB-approved processes and language.

## Contributors

- [Eric Whitley](https://github.com/ewhitley) (author)
- [Rusty Swayne](https://github.com/rustyswayne)

## License

MIT, see [LICENSE](LICENSE).
