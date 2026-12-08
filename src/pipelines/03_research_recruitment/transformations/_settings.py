"""Shared settings for the research pipeline (files starting with _ define no datasets)."""

from pyspark.sql import SparkSession

from kitchen_sink_lib import config as cfg
from kitchen_sink_lib.scoring import ScoringWeights

spark = SparkSession.getActiveSession()

CONFIG_DIR = spark.conf.get("config_dir")
RAW = spark.conf.get("raw_schema_fqn")
COHORTS_FQN = spark.conf.get("cohorts_schema_fqn")
CLINICAL_AI_FQN = spark.conf.get("clinical_ai_schema_fqn")
OUTREACH_WINDOW_DAYS = int(spark.conf.get("outreach_window_days"))

COHORTS = cfg.parse_cohorts(cfg.load_yaml(cfg.config_path(CONFIG_DIR, "cohorts.yml")))
RECRUITMENT = cfg.load_yaml(cfg.config_path(CONFIG_DIR, "recruitment.yml"))
WEIGHTS = ScoringWeights.from_config(RECRUITMENT)
OUTREACH = RECRUITMENT.get("outreach", {})
