"""Train a patient-segmentation model and register it in Unity Catalog.

Why train in a JOB and score in the PIPELINE?
  * Training is experimental and periodic (monthly / on demand); scoring is every refresh.
  * MLflow + UC give versioning, lineage (features table -> model -> scored table), and an
    alias ("champion") the pipeline resolves at run time. Promote a new version = move the alias;
    no pipeline code change, instant rollback.

Model: log1p -> StandardScaler -> KMeans. k picked by silhouette score.
"""

from __future__ import annotations

import argparse

import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from mlflow.models import infer_signature
from pyspark.sql import SparkSession
from sklearn.cluster import KMeans
from sklearn.compose import ColumnTransformer
from sklearn.metrics import silhouette_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer, StandardScaler

COUNT_FEATURES = ["claims", "service_days", "distinct_diagnoses", "distinct_providers", "institutional_claims",
                  "er_visit_days", "telehealth_days", "total_allowed"]
FLAG_FEATURES = ["has_diabetes", "has_hypertension", "has_copd", "has_depression", "has_anxiety", "has_obesity",
                 "has_hyperlipidemia", "has_back_pain"]
FEATURES = ["age"] + COUNT_FEATURES + FLAG_FEATURES


def build(k: int) -> Pipeline:
    pre = ColumnTransformer(
        [("age", StandardScaler(), ["age"]),
         ("counts", Pipeline([("log", FunctionTransformer(np.log1p)), ("scale", StandardScaler())]), COUNT_FEATURES),
         ("flags", "passthrough", FLAG_FEATURES)]
    )
    return Pipeline([("pre", pre), ("kmeans", KMeans(n_clusters=k, n_init=20, random_state=7))])


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--features-table", required=True)
    p.add_argument("--model-name", required=True, help="catalog.schema.model")
    p.add_argument("--experiment", required=True)
    a = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    pdf: pd.DataFrame = spark.table(a.features_table).select(*FEATURES).toPandas().astype("float64").fillna(0.0)
    print(f"training rows: {len(pdf)}")

    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(a.experiment)
    best = None
    with mlflow.start_run(run_name="patient_segmentation") as run:
        for k in range(3, 8):
            model = build(k).fit(pdf)
            labels = model.predict(pdf)
            sil = silhouette_score(model.named_steps["pre"].transform(pdf), labels)
            mlflow.log_metric("silhouette", sil, step=k)
            print(f"k={k} silhouette={sil:.3f}")
            if best is None or sil > best[1]:
                best = (k, sil, model)
        k, sil, model = best
        mlflow.log_params({"k": k, "features": ",".join(FEATURES), "algorithm": "kmeans"})
        mlflow.log_metric("best_silhouette", sil)
        sample = pdf.head(20)
        info = mlflow.sklearn.log_model(
            model,
            name="model",
            signature=infer_signature(sample, model.predict(sample)),
            input_example=sample.head(3),
            registered_model_name=a.model_name,
        )
    version = info.registered_model_version
    client = MlflowClient(registry_uri="databricks-uc")
    client.set_registered_model_alias(a.model_name, "champion", version)
    print(f"registered {a.model_name} v{version} (k={k}, silhouette={sil:.3f}) as @champion; run {run.info.run_id}")


if __name__ == "__main__":
    main()
