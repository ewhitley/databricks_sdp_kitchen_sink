"""Score every patient with the UC-registered segmentation model (resolved by alias).

The model URI comes from pipeline configuration: models:/<catalog>.<schema>.patient_segmentation@champion
Promoting a new model version = moving the alias. This code never changes.
"""

import mlflow
from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
MODEL_URI = spark.conf.get("segmentation_model_uri")
FEATURES_TABLE = spark.conf.get("patient_features_table")


@dp.materialized_view(
    name="patient_segments",
    comment="Patient segment assignment from the UC-registered KMeans model (@champion alias).",
)
@dp.expect_or_fail("segment_assigned", "segment_id IS NOT NULL")
def patient_segments():
    mlflow.set_registry_uri("databricks-uc")
    info = mlflow.models.get_model_info(MODEL_URI)
    features = info.signature.inputs.input_names()  # the model tells us which columns it needs
    predict = mlflow.pyfunc.spark_udf(spark, MODEL_URI, result_type="int", env_manager="local")
    df = spark.read.table(FEATURES_TABLE)
    return (
        df.withColumn("segment_id", predict(F.struct(*[F.coalesce(F.col(c).cast("double"), F.lit(0.0)).alias(c) for c in features])))
        .withColumn("model_uri", F.lit(MODEL_URI))
        .withColumn("model_version", F.lit(str(info.registered_model_version)))
        .withColumn("scored_at", F.current_timestamp())
    )
