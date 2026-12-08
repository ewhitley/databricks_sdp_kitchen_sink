"""Shared settings for the config-driven pipeline (files starting with _ define no datasets).

Everything this pipeline builds is decided by YAML in the bundle's config/ folder.
"""

from pyspark.sql import SparkSession

from kitchen_sink_lib import config as cfg

spark = SparkSession.getActiveSession()

CONFIG_DIR = spark.conf.get("config_dir")  # set in resources/02_config_driven.pipeline.yml
CLAIMS = spark.conf.get("claims_schema_fqn")  # where pipeline 01 publishes claims tables
RAW = spark.conf.get("raw_schema_fqn")

SOURCES = cfg.parse_sources(cfg.load_yaml(cfg.config_path(CONFIG_DIR, "sources.yml")))
RULES = cfg.parse_quality_rules(cfg.load_yaml(cfg.config_path(CONFIG_DIR, "quality_rules.yml")))
COHORTS = cfg.parse_cohorts(cfg.load_yaml(cfg.config_path(CONFIG_DIR, "cohorts.yml")))
