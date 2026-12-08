# 07 — Authoring and debugging SDP

## Why

The fastest way to win over notebook users is the inner loop: *edit → see the result → fix*. SDP has a
dedicated IDE and some debugging tools notebooks don't have.

## How

**Lakeflow Pipelines Editor** (open any pipeline, then "Edit pipeline"):
- A multi-file editor with the **live pipeline graph** beside the code. Click a node to jump to its definition.
- **Run file** or **Run table** (selective refresh) refreshes just what you changed, plus downstream if you ask.
- **Dry run** validates the whole graph (parsing, schemas, dependencies) without writing data. It catches most mistakes in seconds.
- **Data preview** and **Expectations** tabs per table (older UIs called it **Data quality**). The **event log** panel shows errors with the exact failing query plan.
- **Git integration**: the bundle's source folder is a Git folder, so you can edit in the workspace and commit, or edit locally and `bundle deploy`.

**Errors we hit while building this repo, and how SDP surfaced them:**

| Error | Where it showed | Fix |
|-------|-----------------|-----|
| `UNRESOLVED_COLUMN ... line_charge_raw` | At analysis, before any data was written | Expectations evaluate on the table's **output** columns, so keep columns the rules use. |
| `UNSUPPORTED_FILE_TYPE` in a snapshot `WITH VERSION` query | At analysis | Derive versions with `read_files` instead of `list_files`. |
| `NO_TABLES_IN_PIPELINE` | At initialization | A pipeline needs at least one table, not only views. |
| Join silently matching nothing | A warn expectation at 0% pass | See guide 06. |

None of these wrote bad data. Analysis-time validation is a big difference from "the notebook ran halfway".

**From the CLI** (what CI and agents use):

```bash
databricks bundle validate --strict             # config + references
databricks bundle deploy                         # build wheel, upload, update resources
databricks bundle run claims_finance             # full graph update, streams events to the terminal
databricks bundle run claims_finance --refresh claim_lines_enriched   # selective refresh (one table)
databricks bundle run claims_finance --validate-only                  # dry run: analyze the graph, write nothing
```

**Local unit tests** for the shared library run with no cluster (`tests/`). The logic that decides which tables
exist (YAML parsing), how candidates are scored, and how API payloads are flattened is all plain Python.

## Benefits

- Validation **before** compute: most bugs are caught at analysis time.
- Selective refresh makes iterating on one gold table cheap.
- The same code runs in the editor, CI and production. There's no "works in my notebook".

## Costs and trade-offs

- SDP code isn't run cell by cell. Exploratory work still belongs in a notebook (or the editor's scratch exploration), followed by a move into the pipeline.
- `print` debugging is limited. Lean on data preview, expectations and the event log.
- New features reach the `PREVIEW` channel first. This repo runs on `CURRENT`, the default. Switch a pipeline to `PREVIEW` only to try something that isn't on `CURRENT` yet, and switch back once it is.

Docs: [Pipelines Editor](https://docs.databricks.com/aws/en/ldp/multi-file-editor) ·
[Develop pipelines with bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/pipelines-tutorial)
