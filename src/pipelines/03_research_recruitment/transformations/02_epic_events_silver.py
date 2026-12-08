"""SILVER: flattened, de-duplicated, validated Epic events (Python, in the same pipeline as SQL).

Why Python here? Streaming de-duplication with a watermark (`dropDuplicatesWithinWatermark`) and
generating the quarantine table from the SAME rule dictionary are one-liners in Python.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()

KNOWN_TYPES = ("ADT^A04", "ADT^A08", "RESEARCH^PREF")

# One dictionary drives BOTH the expectations and the quarantine table.
DROP_RULES = {
    "known_event_type": f"event_type IN {KNOWN_TYPES}",
    "has_mrn": "mrn IS NOT NULL",
    "has_event_ts": "event_ts IS NOT NULL",
    "not_from_the_future": "event_ts <= current_timestamp() + INTERVAL 1 HOUR",
    "a04_has_visit": "event_type <> 'ADT^A04' OR appointment_ts IS NOT NULL",
}
WARN_RULES = {
    "phone_format": r"phone IS NULL OR phone RLIKE '^\\(\\d{3}\\) \\d{3}-\\d{4}$'",
    "pref_has_status": "event_type <> 'RESEARCH^PREF' OR research_preference IN ('OPT_IN', 'OPT_OUT')",
}


@dp.temporary_view(name="epic_events_flat")
def epic_events_flat():
    e = spark.readStream.table("epic_events_raw")
    return e.select(
        "event_id",
        "event_type",
        F.to_timestamp("event_ts").alias("event_ts"),
        "feed",
        "source_system",
        "facility",
        F.col("patient.mrn").alias("mrn"),
        F.col("patient.name.given").alias("given_name"),
        F.col("patient.name.family").alias("family_name"),
        F.to_date("patient.birth_date").alias("birth_date"),
        F.col("patient.sex").alias("sex"),
        F.col("patient.phone").alias("phone"),
        F.col("patient.email").alias("email"),
        F.col("patient.address.line").alias("address_line"),
        F.col("patient.address.city").alias("city"),
        F.col("patient.address.state").alias("state"),
        F.col("patient.address.zip").alias("zip"),
        F.col("patient.preferred_language").alias("preferred_language"),
        (F.col("patient.confidentiality") == "R").alias("is_restricted"),
        F.col("patient.deceased").alias("is_deceased"),
        F.col("visit.csn").alias("csn"),
        F.to_timestamp("visit.appointment_ts").alias("appointment_ts"),
        F.col("visit.department").alias("department"),
        F.col("visit.visit_type").alias("visit_type"),
        F.col("visit.reason").alias("visit_reason"),
        F.col("research_preference.status").alias("research_preference"),
        F.col("research_preference.channel").alias("preference_channel"),
        "_source_file",
        "_ingested_at",
    )


@dp.table(
    name="epic_events",
    comment="Validated, de-duplicated Epic events (one row per event_id).",
    cluster_by=["mrn"],
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(DROP_RULES)
@dp.expect_all(WARN_RULES)
def epic_events():
    # Interface engines re-send messages. Drop repeats of the same event_id seen within 2 days.
    return (
        spark.readStream.table("epic_events_flat")
        .withWatermark("_ingested_at", "2 days")
        .dropDuplicatesWithinWatermark(["event_id"])
    )


@dp.table(name="epic_events_quarantine", comment="Events rejected by epic_events drop rules, with reasons.")
def epic_events_quarantine():
    failed = F.filter(
        F.array(*[F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name)) for name, expr in DROP_RULES.items()]),
        lambda x: x.isNotNull(),
    )
    any_failed = " OR ".join(f"NOT coalesce(({e}), false)" for e in DROP_RULES.values())
    return spark.readStream.table("epic_events_flat").where(any_failed).withColumn("failed_rules", failed)
