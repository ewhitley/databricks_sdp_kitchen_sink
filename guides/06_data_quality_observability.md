# 06 — Data quality and observability

## Why

In a notebook-and-task world, data quality is usually a separate "checks" notebook. Its results land in a log
nobody reads, and failures are discovered by the analyst whose report looks wrong. In SDP, quality rules are part
of each table's definition, and their results are recorded automatically.

## How

**Four ways to express a rule, all used in this repo:**

| Intent | SQL | Python | Example |
|--------|-----|--------|---------|
| Measure only (warn) | `CONSTRAINT c EXPECT (...)` | `@dp.expect` / `@dp.expect_all` | `has_diagnosis`, about 44% of claim lines are procedure-only |
| Remove bad rows | `... ON VIOLATION DROP ROW` | `@dp.expect_or_drop` / `expect_all_or_drop` | `non_negative_charge`, `has_mrn` |
| Stop the line | `... ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail` / `expect_all_or_fail` | `known_claim_type`, `never_contact_opted_out` |
| Keep what you dropped | inverse predicate into a `*_quarantine` table | generated from the same rule dict | `claim_lines_quarantine`, `epic_events_quarantine` |

Rules can be **declared in YAML** (`config/quality_rules.yml`, demo 02) so data stewards can own them.

**Where results go:** every pipeline publishes its event log to `<prefix>_ops.event_log_<pipeline>`, set with `event_log:` in each pipeline YAML. The serving pipeline exposes:
- `data_quality_results`: pass/fail counts per update, dataset and rule.
- `pipeline_runs`: duration and final state per update.

```sql
-- Which rules are failing most, in each pipeline's latest run?
SELECT pipeline, dataset, expectation, failed_records, failure_rate
FROM <catalog>.<prefix>_bi.data_quality_results
QUALIFY update_id = max_by(update_id, event_time) OVER (PARTITION BY pipeline)
ORDER BY failed_records DESC;
```

There are also UI views: each table's **Expectations** tab in the pipeline graph, and lineage in Catalog Explorer.

**Finding a real bug, as it happened while building this repo.** A warn rule `every_line_has_contract` on
`fin_contract_variance` reported 0% passing after one update. That pointed straight at a join that had run
against an empty reference table. Warn rules are cheap tripwires, so put them on joins you expect to always match.

## Benefits

- Quality is **versioned with the code** and **can't be skipped**.
- Metrics accumulate per update automatically, which supports trend, SLA and alert use.
- `FAIL UPDATE` gives transactional safety: nothing publishes if an invariant breaks.

## Costs and trade-offs

- Expectations evaluate per row. Many complex rules on huge tables cost compute. Keep the predicates simple.
- Expectations are **row-level**. Aggregate checks (row counts, uniqueness, freshness) need a small MV with a rule on it, like `reference_table_stats` here.
- Warn-only rules are easy to ignore. Wire `data_quality_results` to a SQL alert for the ones that matter.
- Expectations on temporary views have SQL syntax limits (see the docs). Put the rules on the table instead.

## Compared with other approaches

| | "Checks" notebook | dbt tests | Standalone DQ library (e.g. Great Expectations) | SDP expectations |
|---|---|---|---|---|
| When rules run | After the data is written, if scheduled | After the model is built | Wherever you call it | While the table is written |
| Bad rows | Already published | Already in the table (`store_failures` can save them) | Depends on your wiring | Dropped or quarantined before publish |
| Stop on a broken invariant | Manual | Fails the test; downstream models skip | Manual | `FAIL UPDATE`: nothing publishes |
| Results history | Whatever you log | dbt artifacts | Its own store | Event log tables in Unity Catalog, automatically |
| Built-in rule library (uniqueness, relationships, freshness) | None | **Rich** (plus packages) | **Rich** | Row-level predicates only; write aggregate checks as small MVs |

**Where SDP is easier but you still have to know what you're doing:**
- **Pick the action deliberately.** WARN is a measurement, DROP is a policy and FAIL is a contract. Dropping rows silently changes financial totals, so pair DROP with a quarantine table.
- **Row-level isn't everything.** Uniqueness, referential integrity, row counts and freshness need aggregate checks: an MV with a rule, as `reference_table_stats` does here.

**Where SDP is *not* the best fit:**
- **Anomaly detection and drift** ("this volume is 40% lower than usual"). Use Databricks [data quality monitoring](https://docs.databricks.com/aws/en/data-quality-monitoring/) or SQL alerts on the event-log views.
- **A large existing dbt test suite.** It can keep running against these tables. Move only the checks that should *block* publishing into expectations.

Docs: [Expectations](https://docs.databricks.com/aws/en/ldp/expectations) ·
[Event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs)
