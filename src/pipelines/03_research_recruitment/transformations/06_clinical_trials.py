"""Recruiting studies from the public ClinicalTrials.gov API, via a custom PySpark data source.

The search terms come from config/cohorts.yml, so adding a cohort also adds its trials.
"""

from pyspark import pipelines as dp

from _settings import COHORTS, OUTREACH, spark
from kitchen_sink_lib.clinicaltrials import ClinicalTrialsDataSource

spark.dataSource.register(ClinicalTrialsDataSource)

CONDITIONS = "|".join(f"{c.name}={term}" for c in COHORTS for term in c.trial_search_terms)


@dp.materialized_view(
    name="clinical_trials",
    comment="Recruiting US studies per cohort from the ClinicalTrials.gov v2 API (custom PySpark data source).",
)
@dp.expect_or_fail("has_nct_id", "nct_id IS NOT NULL")
@dp.expect("recruiting", "overall_status = 'RECRUITING'")
@dp.expect("has_us_site", "us_site_count > 0")
@dp.expect("has_criteria_text", "eligibility_criteria IS NOT NULL")
def clinical_trials():
    return (
        spark.read.format("clinicaltrials")
        .option("conditions", CONDITIONS)
        .option("max_studies_per_condition", str(OUTREACH.get("max_trials_per_cohort", 15)))
        .load()
        .dropDuplicates(["cohort", "nct_id"])
    )
