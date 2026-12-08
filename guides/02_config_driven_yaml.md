# 02 — Configuration-driven pipelines (Python + YAML)

**Pipeline:** `resources/02_config_driven.pipeline.yml` · **Code:** `src/pipelines/02_config_driven/transformations/*.py`
**Config:** `config/sources.yml`, `config/quality_rules.yml`, `config/cohorts.yml` (+ `config/reference/*.csv`)

## Why

Research analytics is full of tables that are *the same shape with different parameters*: one cohort per
condition, one reference table per code set, one set of rules per feed. Teams usually copy and paste a notebook
per variant. The copies drift, and nobody can say which version is current.

SDP Python definitions are ordinary Python that runs **once, at graph-definition time**. A `for` loop over YAML
declares N tables. The YAML becomes the reviewable, diff-able source of truth.

## How

Three patterns, one per file:

| Pattern | YAML | Code | Result |
|---------|------|------|--------|
| **Source registry** (like `dbt seed`) | `sources.yml` | `reference_tables.py` | One MV per CSV, with generated NOT NULL rules (`expect_all_or_fail`), plus `reference_table_stats` with a fail-if-empty rule. |
| **Rules as config** | `quality_rules.yml` | `claim_lines_conformed.py` | `@dp.expect_all`, `@dp.expect_all_or_drop` and `@dp.expect_all_or_fail` built from the YAML, plus a quarantine table generated **from the same rules**, so the two can't drift. |
| **Cohorts as config** | `cohorts.yml` | `cohorts.py` | `cohort_<name>` per entry, a dynamically unioned `cohort_membership`, a `cohort_summary`, and `cohort_definitions` (the config published as a table). |

The parsing and validation live in the shared wheel (`src/lib/kitchen_sink_lib/config.py`). It is **unit-tested
locally**: bad ICD-10 prefixes, duplicate rule names, invalid actions and min_age > max_age all fail in `pytest`,
before anything is deployed.

**Live demo, about 3 minutes:**
1. In `config/cohorts.yml`, set `heart_failure: enabled: true`.
2. Run `databricks bundle deploy`, then refresh the `config_driven` pipeline.
3. The graph shows a new `cohort_heart_failure` node, and `cohort_summary` gains a row.
4. Optional: refresh pipeline 03. Heart-failure trials are pulled from ClinicalTrials.gov and matched automatically, because the trial search terms come from the same YAML.

## Benefits

- **One change, one place, one review.** A cohort definition change is a YAML diff in a pull request.
- **Self-documenting.** `cohort_definitions` and the table comments are generated from the config.
- **Safe metaprogramming.** Inputs are validated (snake_case names, ICD-10 prefix format) before they reach SQL, and `expect_or_fail` guards each generated table.
- **Same engine, same guarantees.** Generated tables get lineage, expectations metrics and incremental refresh exactly like hand-written ones.

## Costs and trade-offs

- **Indirection.** Readers have to open the YAML *and* the loop to know what exists. Keep loops simple, and publish the config as a table (as here).
- **Closures in loops.** Define tables inside a function, as `define_cohort(c)` does, so each table captures its own parameters. A bare `for` with a nested `def` will bind the last value.
- **YAML is not a programming language.** When the config starts growing `if` branches, put that logic in Python with tests.
- **Removing an entry drops its table** on the next update. That's correct, but surprising if someone deletes a cohort by accident. Keep code review on `config/`.
- **dbt comparison:** dbt Jinja macros solve similar problems at compile time. SDP's advantage is that the same Python can also run streaming, CDC and AI steps, with the runtime managing state. dbt's advantage is a mature package ecosystem and broad familiarity.

## Compared with other approaches

| | Copied notebooks (one per cohort) | Notebook + widgets/parameters, looped by a job | dbt + Jinja macros | SDP Python over YAML |
|---|---|---|---|---|
| Add a cohort | Copy, edit, schedule a new task | Add a job parameter set | Add a model file or macro call | Add a YAML entry |
| Drift between variants | High | Low | Low | Low |
| Unit-testable logic | Rarely | Sometimes | Macros: harder. dbt unit tests cover models. | Plain Python + pytest (this repo) |
| Generated quality rules | Hand-written | Hand-written | Generated tests via macros or YAML | Expectations generated from the same rules as the quarantine |
| Streaming, CDC, AI steps in the same framework | Separate code | Separate code | Mostly batch | Yes |
| See all variants in one graph | No | No | Yes (dbt docs DAG) | Yes (pipeline graph, UC lineage) |

**Where SDP is easier but you still have to know what you're doing:**
- **Definition time vs run time.** The loop runs once while the graph is built, not per row. You can't decide which tables exist from data you read at run time. Put that decision in config.
- **Closures in loops.** Covered in Costs and trade-offs above. It's the classic Python mistake when generating tables.
- **Validate config before it becomes SQL.** This repo does it in the wheel, with tests.

**Where SDP is *not* the best fit:**
- If your team already has a mature dbt project with macros and packages for this, the gain may not justify a rewrite. SDP and dbt can coexist on the same Unity Catalog tables.
- If there are only two or three variants that rarely change, plain hand-written tables are easier to read than a loop.

Docs: [Python dataset definitions in loops](https://docs.databricks.com/aws/en/ldp/developer/python-dev) ·
[Manage expectations with portable rules](https://docs.databricks.com/aws/en/ldp/expectation-patterns)
