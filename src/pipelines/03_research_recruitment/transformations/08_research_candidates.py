"""Match cohort members to recruiting trials, apply hard eligibility gates, then score.

Inputs (four pipelines' worth of work, joined declaratively):
  cohort_membership            <- pipeline 02 (claims-based phenotype, YAML cohorts)
  trial_criteria               <- this pipeline (API + LLM-parsed criteria)
  patient_demographics_history <- this pipeline (SCD2 from Epic events; current rows)
  research_preferences         <- this pipeline (SCD1 consent)
  upcoming_appointments        <- this pipeline (Epic A04)
  patient_latest_clinical_facts<- pipeline 04 (LLM-extracted note facts)

Every (patient, trial) pair is kept with a status and reasons, so the funnel is explainable:
"why wasn't this patient queued?" has an answer in a table, not in someone's head.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from _settings import CLINICAL_AI_FQN, COHORTS, COHORTS_FQN, OUTREACH_WINDOW_DAYS, WEIGHTS, spark
from kitchen_sink_lib.scoring import score_explanation_sql, score_sql
from kitchen_sink_lib.us_states import STATES


@dp.temporary_view(name="cohort_recruiting_departments")
def cohort_recruiting_departments():
    rows = [(c.name, d) for c in COHORTS for d in c.recruiting_departments]
    return spark.createDataFrame(rows, "cohort string, department string")


@dp.materialized_view(
    name="research_candidates",
    comment="Every cohort-member x recruiting-trial pair with eligibility status, exclusion reasons, and score.",
    cluster_by=["nct_id"],
)
@dp.expect("scored", "score IS NOT NULL")
def research_candidates():
    states = spark.createDataFrame(list(STATES.items()), "state string, state_name string")
    members = spark.read.table(f"{COHORTS_FQN}.cohort_membership").select(
        "mrn", "cohort", "dx_claims_in_lookback", "qualifying_codes", "last_dx_date"
    )
    demo = (
        spark.read.table("patient_demographics_history")
        .where("__END_AT IS NULL")
        .select("mrn", "birth_date", "sex", "state", "is_deceased", "is_restricted", "preferred_language")
        .withColumn("age", F.floor(F.months_between(F.current_date(), "birth_date") / 12))
        .join(states, "state", "left")
    )
    prefs = spark.read.table("research_preferences").select("mrn", "research_preference", "preference_recorded_at")
    facts = spark.read.table(f"{CLINICAL_AI_FQN}.patient_latest_clinical_facts")
    trials = spark.read.table("trial_criteria").select(
        "cohort", "nct_id", "brief_title", "phases", "lead_sponsor",
        F.col("sex").alias("trial_sex"), "minimum_age_years", "maximum_age_years", "us_site_states",
        "criteria.*",
    )
    rec_depts = spark.read.table("cohort_recruiting_departments")
    next_appt = (
        spark.read.table("upcoming_appointments")
        .groupBy("mrn")
        .agg(F.min_by(F.struct("appointment_ts", "department", "csn", "facility"), "appointment_ts").alias("appt"))
        .select("mrn", F.col("appt.*"))
    )

    pairs = (
        members.join(demo, "mrn")
        .join(trials, "cohort")
        .join(prefs, "mrn", "left")
        .join(facts, "mrn", "left")
        .join(next_appt, "mrn", "left")
        .join(rec_depts.withColumn("_rec", F.lit(True)), ["cohort", "department"], "left")
        .withColumn("research_preference", F.coalesce("research_preference", F.lit("UNKNOWN")))
        .withColumn("has_upcoming_appointment", F.col("appointment_ts").isNotNull())
        .withColumn("appointment_in_recruiting_department", F.coalesce("_rec", F.lit(False)))
        .withColumn("trial_site_in_patient_state", F.coalesce(F.array_contains("us_site_states", F.col("state_name")), F.lit(False)))
        .withColumn("expressed_research_interest", F.coalesce("expressed_research_interest", F.lit(False)))
        .drop("_rec")
    )

    # Hard gates. Each produces a reason string when it excludes the pair.
    gates = {
        "trial_not_relevant_to_cohort": "NOT coalesce(relevant_to_cohort, true)",
        "opted_out_of_research": "research_preference = 'OPT_OUT'",
        "deceased": "coalesce(is_deceased, false)",
        "below_min_age": "minimum_age_years IS NOT NULL AND age < minimum_age_years",
        "above_max_age": "maximum_age_years IS NOT NULL AND age > maximum_age_years",
        "sex_not_eligible": "trial_sex IN ('FEMALE', 'MALE') AND left(trial_sex, 1) <> sex",
        "hba1c_out_of_range": "latest_hba1c_pct IS NOT NULL AND (latest_hba1c_pct < coalesce(hba1c_min, 0) OR latest_hba1c_pct > coalesce(hba1c_max, 99))",
        "bmi_out_of_range": "latest_bmi IS NOT NULL AND (latest_bmi < coalesce(bmi_min, 0) OR latest_bmi > coalesce(bmi_max, 999))",
        "possible_pregnancy": "coalesce(excludes_pregnancy, false) AND coalesce(possibly_pregnant, false)",
        "current_smoker": "coalesce(excludes_current_smokers, false) AND smoking_status = 'current'",
    }
    reasons = F.filter(F.array(*[F.when(F.expr(cond), F.lit(name)) for name, cond in gates.items()]), lambda x: x.isNotNull())
    # Criteria we could not verify from structured data -> flag for chart review rather than exclude.
    review = F.filter(
        F.array(
            F.when(F.expr("(hba1c_min IS NOT NULL OR hba1c_max IS NOT NULL) AND latest_hba1c_pct IS NULL"), F.lit("hba1c_not_documented")),
            F.when(F.expr("(bmi_min IS NOT NULL OR bmi_max IS NOT NULL) AND latest_bmi IS NULL"), F.lit("bmi_not_documented")),
        ),
        lambda x: x.isNotNull(),
    )

    return (
        pairs.withColumn("exclusion_reasons", reasons)
        .withColumn("needs_chart_review", review)
        .withColumn("status", F.when(F.size("exclusion_reasons") > 0, "EXCLUDED").otherwise("ELIGIBLE"))
        .withColumn("score", F.expr(score_sql(WEIGHTS)))
        .withColumn("score_explanation", F.expr(score_explanation_sql(WEIGHTS)))
        .withColumn("outreach_window_days", F.lit(OUTREACH_WINDOW_DAYS))
    )
