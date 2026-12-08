# 08 — Lakeflow Designer: visual data prep next to code-first pipelines

![Designer flow: payer underpayment explorer](../images/designer_flow.png)

## Why

Not everyone who needs to shape data writes SQL or Python. Department analysts, research coordinators and
finance partners often need *one more* filtered, joined, aggregated table on top of the governed gold layer.
**Lakeflow Designer** (GA in mid-2026) is a visual, drag-and-drop builder for exactly that, with AI help. It reads and
writes the same Unity Catalog tables the pipelines publish.

**What it is (and isn't):**
- Designer produces a **visual data prep** file, `<name>.designer.ipynb`, with generated code behind each operator.
- It is **not** an SDP pipeline. In production it runs as a **job task** ("Visual data prep", a notebook task underneath).
- Files can live in **Git folders**, be **exported/imported**, and be **deployed with a bundle** as a job `notebook_task`.

## How — a 5-minute live build: "Payer contract explorer"

Goal: a finance partner wants a table of departments where a payer paid below contract this year, ranked by dollars.

1. **New → Visual data prep** (Lakeflow Designer). Name it `payer_contract_explorer`.
2. **Source**: `<catalog>.<prefix>_bi.contract_variance`.
3. **Filter**: `year(service_month) = year(current_date())` (or use the AI prompt: *"only this year"*).
4. **Aggregate**: group by `payer_type`, `department`; sum `actual_allowed`, `expected_allowed`, `variance`.
5. **Filter**: `variance < 0`.
6. **Add column**: `variance_pct = variance / expected_allowed`.
7. **Sort**: `variance` ascending. **Output** → `<catalog>.<prefix>_bi.designer_payer_underpayment`.
8. Run, then show the generated code for one operator, then **Schedule** (it becomes a job).

**Shortcut: build it with the assistant.** Open an empty visual data prep and paste:

> Create two parameters: `catalog` and `bi_schema`. Use them for every catalog and schema below, with no
> hardcoded names. Read the table `contract_variance` from `catalog`.`bi_schema`. Keep only rows where
> `service_month` falls in the current calendar year. Group by `payer_type` and `department`, summing
> `actual_allowed`, `expected_allowed` and `variance`. Keep only groups where the summed `variance` is below
> zero. Add `variance_pct = variance / expected_allowed`. Sort by `variance` ascending (largest
> underpayment first). Write the result as a table named `designer_payer_underpayment` in the same
> `catalog`.`bi_schema`, overwriting it on each run.

Then set the parameter values in the **Parameters** panel and run it.

**Parameterizing catalog and schema.** Designer supports
[parameters](https://docs.databricks.com/aws/en/designer/parameters) in Source and Output fields (including Catalog
and Schema) and in SQL/Python operators. Use `:name` to replace a whole value. To build a name, concatenate quoted
text with `||`, for example `:catalog || '.' || :bi_schema || '.contract_variance'`. When the flow is scheduled, the
parameter values come from the job. In a bundle, set them as job parameters from `${var.catalog}` and
`${resources.schemas.bi.name}`, so the file itself contains no environment names.

Talking points while building:
- The source is the same governed view the dashboard and Genie use. Masks and row filters still apply.
- Lineage in Catalog Explorer shows the Designer output downstream of the SDP tables.
- When the logic stabilizes or gets complex (CDC, streaming, AI, quality gates), promote it into a pipeline like this repo's.

**Prepared file:** [`src/designer/payer_contract_explorer.designer.ipynb`](../src/designer/payer_contract_explorer.designer.ipynb)
is the finished flow (7 operators). The bundle deploys it with the rest of the repo, so it is already in the workspace
under the bundle's `src/designer/` folder. Open it there to show the canvas.

- It runs as the job `82 Designer: payer contract explorer` ([`resources/82_designer.job.yml`](../resources/82_designer.job.yml)):
  `databricks bundle run designer_payer_contract_explorer`.
- The file stores no catalog or schema. Its `catalog` and `bi_schema` parameters are empty in the file and come from
  job parameters set from `${var.catalog}` and `${resources.schemas.bi.name}`. When you open the file interactively,
  type those two values into the Parameters panel first.
- Before committing a re-export, clear the parameter values. Designer saves the last-used values as widget defaults.
- If you edit operator code outside Designer, open it in Designer and choose **Regenerate code** before editing
  visually again.

Talking point from the output: the largest single underpayment is COMMERCIAL claims with **no attributed department**.
The visual flow surfaces a data-attribution gap as well as a payer problem.

## Benefits

- Broadens who can build on governed data, without a separate tool or data copy.
- Every operator has inspectable generated code, so it isn't a black box.
- It's Git-trackable and schedulable like any other job.

## Costs and trade-offs

- It isn't a replacement for SDP. There are no streaming tables, `AUTO CDC`, or expectations-as-contracts. Use it for the last mile.
- Visual diffs are better than nothing, but code review is weaker than for SQL and Python files.
- Sprawl risk: many small visual flows that duplicate logic. Agree on an owner and a promotion path.
- Each run is a job run on serverless compute, so it bills like any job.

Docs: [Lakeflow Designer](https://docs.databricks.com/aws/en/designer/) ·
[Manage Designer files](https://docs.databricks.com/aws/en/designer/manage-files) ·
[Run Designer in production](https://docs.databricks.com/aws/en/designer/production)
