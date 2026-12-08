# 09 — Environments, dependencies and the shared wheel

## Why

Three questions every team eventually hits:
1. "How do I use a library that isn't installed?"
2. "How do I share code between pipelines and jobs without copying it?"
3. "Why does the model that trained fine fail to load in production?"

## How (what this repo does)

**What serverless SDP already provides:** we checked with a probe pipeline in December 2026. It ships Python 3.12, PyYAML,
pandas, numpy, requests, scikit-learn 1.7.2 and MLflow 3.x. **Prefer what's already there.** Every extra
dependency adds install time and drift risk.

**Declaring extra dependencies:**

```yaml
# pipeline (resources/03_research_recruitment.pipeline.yml)
environment:
  dependencies:
    - ../src/lib/dist/*.whl            # our wheel, built by `bundle deploy`

# job (resources/10_setup.job.yml)
environments:
  - environment_key: synth
    spec:
      environment_version: "4"
      dependencies:
        - ../src/lib/dist/*.whl
        - faker>=30,<40                # not preinstalled -> declare it, pin the major version
```

**The shared wheel** (`src/lib`, package `kitchen_sink_lib`) is built by the `artifacts:` block in
`databricks.yml` (`uv build --wheel`, `dynamic_version: true`). It's used by **two pipelines and three jobs**:

| Module | Used by | Why it belongs in a wheel |
|--------|---------|---------------------------|
| `config.py` | pipelines 02, 03 | YAML validation, tested once |
| `scoring.py` | pipeline 03 | business logic with a pure-Python reference implementation, tested |
| `ctgov.py`, `clinicaltrials.py` | pipeline 03 | a reusable Spark data source (executors import it too) |
| `synthetic/*` | setup and simulator jobs | generators shared by two jobs |

`dependencies = []` in `pyproject.toml` is deliberate. Declaring `pyyaml` or `pandas` would make pip try to
replace platform-provided packages. Faker is an optional extra.

**Version pinning across boundaries:** the training job pins `scikit-learn==1.7.2` to match the pipeline
runtime that loads the pickled model. Version mismatches are the #1 cause of "model loads in training, fails in scoring".

## Benefits

| Approach | Benefit |
|----------|---------|
| Built-in packages only | Fastest start, nothing to manage |
| PyPI deps in `environment` | Simple, declarative, reproducible per deploy |
| **Shared wheel** | One tested implementation for many pipelines and jobs; semantic versioning; works on executors (data sources, UDFs); unit tests run locally |
| Plain `.py` modules next to pipeline code | Zero build step. Fine for code used by a **single** pipeline (e.g. `_settings.py` here) |

## Costs and trade-offs

- **Install time**: each update installs declared deps. Keep them few and pure-Python (`py3-none-any`).
- **Caching**: serverless caches environments by file name, so rebuild with a new version (`dynamic_version: true` here) or you'll run stale code.
- **No init scripts, no JARs** on serverless pipelines. If you truly need JVM libraries, use classic compute, which brings cluster management back.
- **Private packages**: use a private index (`--index-url` in dependencies) or upload wheels to a UC volume. Never commit credentials.
- **Wheel vs notebooks**: a wheel adds a build step and a release habit. For a single team with a single pipeline, sibling `.py` modules may be enough.
- **Platform upgrades** can change preinstalled versions. Pin `environment_version` for jobs, re-test on channel upgrades, and keep the model/runtime pins in sync.

Docs: [Pipeline Python dependencies](https://docs.databricks.com/aws/en/ldp/developer/external-dependencies) ·
[Bundle library dependencies](https://docs.databricks.com/aws/en/dev-tools/bundles/library-dependencies) ·
[Serverless environments](https://docs.databricks.com/aws/en/compute/serverless/dependencies)
