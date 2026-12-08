# 01 — Claims & finance, in SQL

**Pipeline:** `resources/01_claims_finance.pipeline.yml` · **Code:** `src/pipelines/01_claims_finance/transformations/*.sql`
**Source:** `samples.healthverity.claims_sample_synthetic` (410K claim lines, 1,497 patients, every column a STRING).

## Why

Finance analytics on claims always involves the same three hard parts:
1. **Typing and cleaning** messy source data, without silently losing rows.
2. **History**: "which department was this provider in *when the service happened*?"
3. **Keeping aggregates current** without rebuilding everything every night.

In a notebook-and-task world, each of these is hand-written: `try_cast`s, a MERGE with SCD logic, watermark
tables, and a separate "check" notebook. SDP makes each one a declaration.

## How

| File | What it declares | SDP feature |
|------|------------------|-------------|
| `01_bronze_claim_lines.sql` | `STREAMING TABLE ... FROM STREAM(${claims_source_table})` | Incremental read of a Delta source. The source table comes from pipeline **configuration**. |
| `02_silver_claim_lines.sql` | Temp view for typing, then `claim_lines` with 8 `CONSTRAINT`s and a quarantine table | **Expectations** at three levels: `DROP ROW`, warn (default), `FAIL UPDATE`. Quarantine via the inverse predicate. |
| `03_provider_history_scd2.sql` | `AUTO CDC INTO provider_history FROM SNAPSHOT (...) WITH VERSION (...) STORED AS SCD TYPE 2` | **SCD2 from periodic full snapshots**: diffing, deletes, ordering and reruns are handled for you. |
| `04_claim_lines_enriched.sql` | Join on `date_service BETWEEN __START_AT AND __END_AT` | **Point-in-time** attribution from SCD2. |
| `05_payer_contracts.sql` | `read_files` from a volume, with FAIL rules | Reference data as an MV. |
| `10_gold_finance.sql` | Monthly payer/department MV, contract variance, cost drivers, and a persistent `VIEW` | MVs with incremental refresh on serverless; a UC view defined in the pipeline. |
| `20_gold_patient_features.sql` | One row per patient | Feeds ML (demo 04) and research (demo 03). Lineage is automatic in Unity Catalog. |

Things to point at live:
- **The Expectations tab** on `claim_lines`. The public sample really does contain 5,821 negative charges. They're in `claim_lines_quarantine` with `failed_rules = ["non_negative_charge"]`.

![Expectations tab for claim_lines](../images/expectations.png)
- **The FAIL rule** `known_claim_type`. A new claim type stops the update instead of flowing into a finance report. That's a decision you make once, declaratively.
- **The date shift**: `${date_shift_years}` moves the 2020–2021 sample to the present so it lines up with synthetic EHR events. It's configuration, not code.

Point-in-time query to run live:

```sql
-- Which department was each provider in, month by month? (provider history)
SELECT npi, provider_name, department, affiliation, __START_AT, __END_AT
FROM <catalog>.<prefix>_claims.provider_history
WHERE npi IN (SELECT npi FROM <catalog>.<prefix>_claims.provider_history GROUP BY npi HAVING count(*) > 2 LIMIT 3)
ORDER BY npi, __START_AT;
```

To see a new snapshot arrive, run `epic_event_simulator` with `release_provider_snapshot=true`, then refresh this
pipeline. Only the changed providers get new SCD2 rows.

## Benefits

- **Fewer lines, fewer bugs.** The SCD2-from-snapshots logic is ~25 lines, most of them comments. The hand-written equivalent is a few hundred lines and the most common source of subtle history bugs.
- **Quality is part of the table definition**, not a separate job someone forgets to schedule. Metrics land in the event log automatically (guide 06).
- **Incremental by default.** Streaming tables process only new rows. MVs refresh incrementally when they can.
- **Dependency order is inferred** from the SQL. There's no task DAG to maintain.

## Costs and trade-offs

- **Learn the dataset types.** Streaming table vs materialized view vs view is the main decision. Changing an ST to an MV needs a drop or rename.
- **Full refresh is a real operation.** It reprocesses streaming sources from scratch, so treat it like a migration.
- **Quarantine is a pattern, not a keyword.** You write the inverse predicate. Demo 02 shows how to generate it from the same rule list so the two can't drift.
- **Snapshot CDC needs ordered versions.** Here the version is the `snapshot_date=` folder. Late snapshots older than the last processed one are rejected, which is usually what you want.
- `AUTO CDC ... FROM SNAPSHOT` in SQL is recent. It was verified on the default `CURRENT` channel in December 2026. If your workspace hasn't rolled forward yet and the statement fails to parse, set `channel: PREVIEW` in `resources/01_claims_finance.pipeline.yml`, or use Python's `dp.create_auto_cdc_from_snapshot_flow`, which works on older runtimes.

## Compared with other approaches

**SCD Type 2 from monthly snapshots** (this demo's `provider_history`):

| | Notebook + `MERGE` (scheduled task) | dbt snapshot | SDP `AUTO CDC ... FROM SNAPSHOT` |
|---|---|---|---|
| What you write | Change detection (hash or column compare), close the old row, insert the new one, detect deletes (keys missing from the snapshot), stay idempotent on reruns. Often 100–300 lines. | A short `snapshot` block with a `check` or `timestamp` strategy. Genuinely easy. | One statement, about 25 lines here, most of them comments. |
| Backfilling 23 historical snapshots | A loop over the snapshots in order, and you own the ordering bugs. | Hard. A snapshot records the source *as it is when dbt runs*, so loading old snapshots needs one ordered run per snapshot. | One update. Versions come from the data (`WITH VERSION`), and they're applied in order. |
| Deletes (provider left) | Custom anti-join. | A config option. | Handled: a key missing from the next snapshot closes its row. |
| Late or out-of-order snapshot | Silent corruption unless you guard against it. | Not modeled. | Rejected if older than the last processed version. |

**Data quality.** A notebook usually checks data *after* writing it, if at all. dbt tests also run after the
model is built, so the bad rows are already in the table (`dbt build` does stop downstream models). SDP
expectations run *while* the table is written. Rows are dropped or quarantined before publish, and a FAIL rule
publishes nothing.

**Incremental aggregates.** dbt incremental models and notebooks need you to write the "what's new" filter and the
merge key yourself, and late-arriving data is a classic bug. SDP materialized views work out the incremental
refresh themselves on serverless, and fall back to a full recompute when they can't.

**Where SDP is easier but you still have to know what you're doing:**
- **Keys and grain.** `AUTO CDC` trusts your `KEYS`. Pick the wrong key and the history is confidently wrong.
- **Point-in-time joins.** The `__START_AT` / `__END_AT` semantics decide whether a boundary date matches one row or two. Test them.
- **Choose `TRACK HISTORY ON` columns deliberately.** Otherwise every cosmetic change opens a new version.
- **History is only as durable as the snapshot files.** A full refresh rebuilds SCD2 from the snapshots still on disk, so a retention policy that deletes old files deletes history.

**Where SDP is *not* the best fit:**
- A one-off analysis or a quick ad-hoc question. Just run the SQL in a notebook or the SQL editor.
- A small static report over a single table that already works as a scheduled query.
- Logic that hand-edits individual rows (corrections, manual overrides). Keep a small override table and join it in, or use a job with DML.

Docs: [Expectations](https://docs.databricks.com/aws/en/ldp/expectations) ·
[AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc) ·
[Materialized views](https://docs.databricks.com/aws/en/ldp/materialized-views) ·
[Incremental refresh](https://docs.databricks.com/aws/en/optimizations/incremental-refresh)
