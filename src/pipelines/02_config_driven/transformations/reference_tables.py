"""PATTERN 1 - a source registry: one YAML entry -> one materialized view.

Add a CSV + 4 lines of YAML and the pipeline grows a new governed, documented,
quality-checked table. No new code, no new notebook, no new job task.
"""

import pandas as pd
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from _settings import CONFIG_DIR, RULES, SOURCES, spark
from kitchen_sink_lib import config as cfg


def define_reference_table(src: cfg.ReferenceSource) -> None:
    # Expectations are generated from the YAML too: keys + required columns.
    expectations = {f"{c}_not_null": f"{c} IS NOT NULL" for c in src.not_null}

    @dp.materialized_view(name=src.name, comment=f"[reference] {src.comment} (from config/{src.path})")
    @dp.expect_all_or_fail(expectations)
    def _ref():
        # Files deployed with the bundle are readable on the driver (/Workspace/...).
        pdf = pd.read_csv(cfg.config_path(CONFIG_DIR, src.path), dtype=str, keep_default_na=False)
        return spark.createDataFrame(pdf).withColumn("_source_file", F.lit(src.path))


for s in SOURCES:  # <- the whole trick: a plain Python loop at graph-definition time
    define_reference_table(s)


# A metadata table about the reference tables, with a FAIL rule from quality_rules.yml
@dp.materialized_view(name="reference_table_stats", comment="Row counts per reference table (guards against empty seed files).")
@dp.expect_all_or_fail(RULES["reference_tables"].by_action("fail"))
def reference_table_stats():
    dfs = [spark.read.table(s.name).agg(F.count("*").alias("row_count")).withColumn("table_name", F.lit(s.name)) for s in SOURCES]
    out = dfs[0]
    for d in dfs[1:]:
        out = out.unionByName(d)
    return out.select("table_name", "row_count")
