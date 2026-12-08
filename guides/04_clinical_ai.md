# 04 — AI inside the pipeline: facts from notes, de-identification, a UC model

**Pipeline:** `resources/04_clinical_ai.pipeline.yml` · **Code:** `src/pipelines/04_clinical_ai/transformations/`
**Model training job:** `resources/40_ml.yml` → `src/jobs/train_patient_segmentation.py`

## Why

Research teams want discrete facts (smoking status, HbA1c, BMI, LVEF, current meds, pregnancy, interest in
research) that live in free-text notes. Two things usually go wrong when they reach for an LLM:
1. **No evaluation.** Someone eyeballs 20 outputs and ships it.
2. **Runaway cost.** The whole corpus is reprocessed every night.

The pipeline fixes both. It **measures accuracy on every run** and **calls the model once per note, ever**.

## How

| File | What | Why it matters |
|------|------|----------------|
| `01_clinical_notes_bronze.sql` | Auto Loader over JSON notes | New files only. |
| `02_note_facts_ai.sql` | `ai_query(..., responseFormat => <JSON schema>, failOnError => false)` in a **streaming table** | Structured output means typed columns, not regex on prose. A streaming table means each note is billed once. Errors are kept in `ai_error` and counted by an expectation. |
| `03_patient_clinical_facts.sql` | Plausibility rules (HbA1c 3–20, BMI 10–90, BP, LVEF) drop impossible values; latest fact per patient | "Trust, but verify." Implausible LLM output never reaches research matching. |
| `04_extraction_quality.sql` | Accuracy per field vs the ground truth the synthetic notes were generated from | Swap `llm_endpoint` and new notes are scored under the new model. The table becomes a model comparison. A warn rule flags fields below 80%. |
| `05_notes_deidentified.sql` | `ai_mask(text, ['person','date','phone number','email','address','medical record number'])`, a salted hash key, month-level dates; regex expectations check that no MRN or email leaked | A research-shareable corpus, produced continuously. |
| `06_patient_segments.py` | `mlflow.pyfunc.spark_udf("models:/...patient_segmentation@champion")` | The model is trained in a **job**, registered in **Unity Catalog**, and resolved **by alias**. Promote or roll back by moving the alias, with no code change. Feature names are read from the model signature. |
| `07_segment_profiles.sql` | Segment stats plus an LLM-written persona name and description | k rows mean k LLM calls, which is negligible. |

**The synthetic notes include hard cases on purpose:**
- an earlier A1c mentioned before the current one ("5.8% in the spring → 6.7% today")
- BMI that has to be computed from kg/cm or **lb/ft-in**
- a family member's smoking history
- medications that were stopped or only discussed
- pregnancy negations and research *declines*

Accuracy below 100% on these fields is the demo working: it's **why you measure**.

**Model training** (`train_patient_segmentation.py`) uses log1p → StandardScaler → KMeans, with k chosen by
silhouette score and logged to an MLflow experiment. The training environment **pins scikit-learn to the
version the pipeline runtime ships**, so the model loads where it's scored. See guide 09.

## Benefits

- **AI is a SQL function call**, governed like any other column: lineage, permissions and expectations.
- **Cost is proportional to new data**, not corpus size, because extraction and masking run in streaming tables.
- **Evaluation is continuous and versioned**. Accuracy history lives in the event log and the table, alongside the data.
- **MLOps separation.** Data scientists iterate in the training job. The pipeline consumes `@champion`.

## Costs and trade-offs

- **Pay-per-token cost.** About 500 notes with Claude Haiku cost cents. Price it before pointing this at millions of notes, and consider [batch inference](https://docs.databricks.com/aws/en/large-language-models/batch-inference-pipelines) guidance and smaller models.
- **Changing the prompt doesn't reprocess old notes** in a streaming table. That's a feature for cost and a trap for consistency. To re-extract everything, full-refresh that table, or add a new versioned table and compare.
- **Ground truth for real notes** needs chart review. Keep a reviewed sample and score against it the same way.
- **PHI goes to the model.** Databricks-hosted foundation models run within the Databricks security perimeter, but confirm this with your privacy office and BAA scope. `ai_mask` is a strong first pass, **not** a certified de-identification method (Safe Harbor / Expert Determination).
- **Model/runtime version coupling.** Pickled scikit-learn models must load in the pipeline's Python environment. Pin versions, as here, or package the model with its environment.
- `MV + ai_query` recomputes on refresh. Use it only for small inputs, like segment naming here.

## Compared with other approaches

| | Python notebook looping over an API | Dedicated clinical NLP stack (e.g. cTAKES, medspaCy) | Scheduled batch inference job | SDP streaming table + `ai_query` |
|---|---|---|---|---|
| Tracking which notes are already processed | Yours to build | Yours to build | Yours to build | Automatic: each note is processed once |
| Retries, rate limits, parallelism | Yours to build | Varies | Handled by `ai_query` | Handled by `ai_query` |
| Output shape | Parse the prose | Typed but rule-based | Structured output possible | Structured output → typed columns |
| Accuracy measurement | Ad hoc | Separate evaluation | Separate evaluation | A table in the same pipeline, every run |
| Governance and lineage of the outputs | Manual | Manual | Unity Catalog tables | Unity Catalog tables + lineage + expectations |
| Deterministic, explainable rules | No | **Yes** | No | No |

**Where SDP is easier but you still have to know what you're doing:**
- **Prompt and schema design** decide quality. Iterate on a sample first, in a notebook, AI Playground or `mlflow.genai.evaluate`, then put the stable version in the pipeline.
- **Ground truth.** The accuracy table is only as good as the labels. With real notes, that means chart-reviewed samples.
- **Prompt changes aren't retroactive** in a streaming table. Decide whether to full-refresh, version the table, or accept mixed vintages.
- **Plausibility rules are clinical decisions.** The bounds here (HbA1c 3–20, etc.) need a clinician's eye.

**Where SDP is *not* the best fit:**
- **Prompt exploration.** Interactive tools are faster. A pipeline is for the version you've decided on.
- **Fine-tuning or hosting custom models.** Use Model Serving or training jobs, then call the endpoint from the pipeline.
- **Deterministic, auditable rules** (e.g. a well-defined regex for an LVEF pattern). A rule-based NLP tool, or plain SQL, may be cheaper, faster and easier to validate than an LLM.
- **Multi-step agentic workflows** (look something up, then decide, then call a tool). Build those as agents and call them from a job.

Docs: [AI Functions](https://docs.databricks.com/aws/en/large-language-models/ai-functions) ·
[ai_query](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_query) ·
[ai_mask](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_mask) ·
[Models in Unity Catalog](https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle/)
