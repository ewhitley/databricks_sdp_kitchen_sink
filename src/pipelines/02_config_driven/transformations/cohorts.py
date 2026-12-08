"""PATTERN 3 - research cohorts as configuration.

Each entry in config/cohorts.yml becomes a `cohort_<name>` materialized view. A summary view unions
them dynamically. Turn `enabled: true` on a cohort, redeploy, and watch the graph grow.
"""

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from _settings import COHORTS, RAW, spark
from kitchen_sink_lib.config import Cohort


def define_cohort(c: Cohort) -> None:
    @dp.materialized_view(
        name=c.table_name,
        comment=f"[cohort] {c.title}: ICD-10 {', '.join(c.icd10_prefixes)}, age {c.min_age}-{c.max_age}, "
        f">= {c.min_dx_claims} dx claims in {c.lookback_days} days.",
    )
    @dp.expect_or_fail("age_in_range", f"age BETWEEN {c.min_age} AND {c.max_age}")  # guards our own logic
    @dp.expect_or_fail("has_mrn", "mrn IS NOT NULL")
    def _cohort():
        claims = spark.read.table("claim_lines_conformed").where(
            f"date_service >= date_sub(current_date(), {c.lookback_days}) AND {c.dx_predicate()}"
        )
        xref = spark.read.table(f"{RAW}.empi_crosswalk")
        return (
            claims.groupBy("hvid")
            .agg(
                F.countDistinct("claim_id").alias("dx_claims_in_lookback"),
                F.min("date_service").alias("first_dx_date"),
                F.max("date_service").alias("last_dx_date"),
                F.max("age_at_service").alias("age"),
                F.max("patient_gender").alias("sex"),
                F.max("patient_state").alias("state"),
                F.collect_set("diagnosis_code").alias("qualifying_codes"),
            )
            .where(f"dx_claims_in_lookback >= {c.min_dx_claims} AND age BETWEEN {c.min_age} AND {c.max_age}")
            .join(xref, "hvid")
            .withColumn("cohort", F.lit(c.name))
            .withColumn("cohort_title", F.lit(c.title))
        )


for c in COHORTS:
    define_cohort(c)


@dp.materialized_view(name="cohort_membership", comment="All cohort members (one row per patient per cohort). Built from every enabled cohort.")
def cohort_membership():
    frames: list[DataFrame] = [spark.read.table(c.table_name) for c in COHORTS]
    return reduce(lambda a, b: a.unionByName(b), frames)


@dp.materialized_view(name="cohort_definitions", comment="The cohort configuration itself, published as a table (self-documenting pipeline).")
def cohort_definitions():
    rows = [
        (c.name, c.title, list(c.icd10_prefixes), list(c.exclude_icd10_prefixes), c.min_age, c.max_age,
         c.min_dx_claims, c.lookback_days, list(c.trial_search_terms), list(c.recruiting_departments))
        for c in COHORTS
    ]
    return spark.createDataFrame(
        rows,
        "cohort string, title string, icd10_prefixes array<string>, exclude_icd10_prefixes array<string>, min_age int, "
        "max_age int, min_dx_claims int, lookback_days int, trial_search_terms array<string>, recruiting_departments array<string>",
    )


@dp.materialized_view(name="cohort_summary", comment="Cohort sizes and demographics, for feasibility discussions with investigators.")
def cohort_summary():
    m = spark.read.table("cohort_membership")
    return m.groupBy("cohort", "cohort_title").agg(
        F.countDistinct("hvid").alias("patients"),
        F.round(F.avg("age"), 1).alias("mean_age"),
        F.round(F.avg(F.when(F.col("sex") == "F", 1).otherwise(0)) * 100, 1).alias("pct_female"),
        F.countDistinct("state").alias("states"),
        F.round(F.avg("dx_claims_in_lookback"), 1).alias("mean_dx_claims"),
    )
