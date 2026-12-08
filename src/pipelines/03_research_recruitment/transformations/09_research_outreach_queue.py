"""The deliverable: a ranked, governed outreach work-queue for research coordinators.

Three layers of protection, all declarative:
  1. FAIL-UPDATE expectations: if an opted-out or deceased patient EVER reaches this table, the
     pipeline stops and nothing is published. (A bug in scoring code can't cause a bad phone call.)
  2. Column masks (Unity Catalog): name / phone / email show as [REDACTED] unless the reader is in
     the PHI reader group.
  3. Row filter (Unity Catalog): restricted (VIP / employee) patients are invisible unless the reader
     is in the PHI reader group.
The masks and filter are UC functions created by the setup job; the pipeline just declares them.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from _settings import OUTREACH, RAW, WEIGHTS, spark

MASK = f"{RAW}.mask_phi"
ROW_FILTER = f"{RAW}.restricted_patient_filter"
MAX_PER_TRIAL = int(OUTREACH.get("max_candidates_per_trial", 25))

SCHEMA = f"""
  queue_rank INT,
  nct_id STRING,
  brief_title STRING,
  cohort STRING,
  mrn STRING,
  patient_name STRING MASK {MASK},
  phone STRING MASK {MASK},
  email STRING MASK {MASK},
  preferred_language STRING,
  age INT,
  sex STRING,
  appointment_ts TIMESTAMP,
  department STRING,
  facility STRING,
  coordinator_queue STRING,
  contact_policy STRING,
  research_preference STRING,
  score DOUBLE,
  score_explanation STRING,
  needs_chart_review ARRAY<STRING>,
  trial_summary STRING,
  is_restricted BOOLEAN,
  is_deceased BOOLEAN,
  queued_at TIMESTAMP
"""


@dp.temporary_view(name="outreach_candidates_ranked")
def outreach_candidates_ranked():
    """Pipeline-private, unmasked ranking (also used by the funnel, so counts never depend on who runs the pipeline)."""
    c = spark.read.table("research_candidates").where(
        (F.col("status") == "ELIGIBLE") & F.col("has_upcoming_appointment") & (F.col("score") >= WEIGHTS.min_score_to_queue)
    )
    # Unmasked contact details come from the SCD2 current row (the pipeline's own, ungoverned-internal table).
    contact = (
        spark.read.table("patient_demographics_history")
        .where("__END_AT IS NULL")
        .select("mrn", F.concat_ws(" ", "given_name", "family_name").alias("patient_name"), "phone", "email")
    )
    depts = spark.read.table("research_departments_ref")
    summary = spark.read.table("trial_criteria").select("cohort", "nct_id", F.col("criteria.plain_language_summary").alias("trial_summary"))
    one_per_patient = Window.partitionBy("nct_id", "mrn").orderBy(F.desc("score"))  # same trial via 2 cohorts -> keep best
    w = Window.partitionBy("nct_id").orderBy(F.desc("score"), F.asc("appointment_ts"))
    return (
        c.withColumn("_dedupe", F.row_number().over(one_per_patient))
        .where("_dedupe = 1")
        .join(contact, "mrn")
        .join(depts, "department", "left")
        .join(summary, ["cohort", "nct_id"], "left")
        .withColumn("queue_rank", F.row_number().over(w))
        .where(F.col("queue_rank") <= MAX_PER_TRIAL)
        .withColumn("queued_at", F.current_timestamp())
        .select(
            "queue_rank", "nct_id", "brief_title", "cohort", "mrn", "patient_name", "phone", "email",
            "preferred_language", F.col("age").cast("int").alias("age"), "sex", "appointment_ts", "department",
            "facility", "coordinator_queue", "contact_policy", "research_preference", F.col("score").cast("double").alias("score"),
            "score_explanation", "needs_chart_review", "trial_summary", "is_restricted", "is_deceased", "queued_at",
        )
    )


@dp.temporary_view(name="research_departments_ref")
def research_departments_ref():
    cohorts_fqn = spark.conf.get("cohorts_schema_fqn")
    return spark.read.table(f"{cohorts_fqn}.research_departments").select(
        "department", "coordinator_queue", F.col("irb_contact_policy").alias("contact_policy")
    )


@dp.materialized_view(
    name="research_outreach_queue",
    comment=f"Top {MAX_PER_TRIAL} eligible candidates per trial with an upcoming appointment, score >= {WEIGHTS.min_score_to_queue}. PHI masked; restricted patients filtered.",
    schema=SCHEMA,
    row_filter=f"ROW FILTER {ROW_FILTER} ON (is_restricted)",
)
@dp.expect_or_fail("never_contact_opted_out", "research_preference <> 'OPT_OUT'")
@dp.expect_or_fail("never_contact_deceased", "NOT coalesce(is_deceased, false)")
@dp.expect("has_coordinator", "coordinator_queue IS NOT NULL")
def research_outreach_queue():
    return spark.read.table("outreach_candidates_ranked")
