"""PATTERN 2 - data quality rules as configuration.

config/quality_rules.yml lists rules with an action (warn / drop / fail). This file turns
them into SDP expectations AND a quarantine table holding exactly the rows the drop rules remove.
Data stewards can review and change rules in YAML (with a pull request) without touching Python.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from _settings import CLAIMS, RULES, spark

T = RULES["claim_lines_conformed"]


@dp.temporary_view(name="claim_lines_with_reference")
def claim_lines_with_reference():
    claims = spark.read.table(f"{CLAIMS}.claim_lines_enriched")  # cross-pipeline read (published by pipeline 01)
    chapters = spark.read.table("icd10_chapters")
    pos = spark.read.table("place_of_service").select("place_of_service_code", "place_of_service_name", "setting")
    dx3 = F.substring("diagnosis_code", 1, 3)
    return (
        claims.withColumn("age_at_service", F.year("date_service") - F.col("patient_year_of_birth"))
        .join(
            chapters.select("chapter", "code_from", "code_to", F.col("title").alias("icd10_chapter")),
            (dx3 >= F.col("code_from")) & (dx3 <= F.col("code_to")),
            "left",
        )
        .drop("code_from", "code_to")
        .join(pos, "place_of_service_code", "left")
    )


@dp.materialized_view(
    name="claim_lines_conformed",
    comment="Claim lines conformed to reference data, with YAML-defined quality rules applied.",
    cluster_by_auto=True,
)
@dp.expect_all(T.by_action("warn"))
@dp.expect_all_or_drop(T.by_action("drop"))
@dp.expect_all_or_fail(T.by_action("fail"))
def claim_lines_conformed():
    return spark.read.table("claim_lines_with_reference")


if T.quarantine and T.quarantine_predicate():

    @dp.materialized_view(
        name="claim_lines_conformed_quarantine",
        comment="Rows removed by claim_lines_conformed drop rules (generated from quality_rules.yml).",
    )
    def claim_lines_conformed_quarantine():
        failed = F.filter(
            F.array(*[F.when(~F.coalesce(F.expr(r.expr), F.lit(False)), F.lit(r.name)) for r in T.rules if r.action == "drop"]),
            lambda x: x.isNotNull(),
        )
        return spark.read.table("claim_lines_with_reference").where(T.quarantine_predicate()).withColumn("failed_rules", failed)
