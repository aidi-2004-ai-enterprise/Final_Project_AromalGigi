# Airflow 2.x / Cloud Composer 2
# 3-task DAG: extract -> train -> notify (EU-aware, deterministic, versioned artifacts)
from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

# ------------------ EDIT THESE ------------------
PROJECT_ID   = "ml-pipeline-ai"       # your GCP project
DATASET_ID   = "ml_demo"              # BigQuery dataset (must be EU)
TABLE_ID     = "training_data"        # created/overwritten by Task 1
BQ_LOCATION  = "EU"                   # london_bicycles is in EU
GCS_BUCKET   = "ml-pipeline-airflow"  # artifacts bucket (EU region/dual-region)
# ------------------------------------------------

TABLE_FQN = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"

def train_model(**_):
    """
    Loads table from BigQuery (EU), trains RandomForest on simple features with log-transformed
    target (duration), evaluates on original scale (RMSE/MAE/R2), and saves versioned artifacts to GCS.
    Compatible with scikit-learn==1.3.2 / pandas==2.1.4 / joblib==1.3.2.
    """
    # Lazy imports to allow DAG parsing while packages install
    from google.cloud import bigquery, storage
    import numpy as np
    import joblib
    from sklearn.model_selection import train_test_split
    from sklearn.ensemble import RandomForestRegressor
    from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score

    # 1) Load data FROM the table created in Task 1
    bq = bigquery.Client(project=PROJECT_ID, location=BQ_LOCATION)
    df = bq.query(f"SELECT * FROM `{TABLE_FQN}`").to_dataframe()

    # 2) Features & target (must match SQL in extract task)
    X = df[["hour", "day_of_week", "month", "is_weekend"]]
    y_log = np.log1p(df["target"])  # log(1 + duration)

    X_train, X_test, y_train, y_test = train_test_split(
        X, y_log, test_size=0.2, random_state=42
    )

    # 3) Model
    model = RandomForestRegressor(
        n_estimators=200,
        max_depth=12,
        n_jobs=-1,
        random_state=42,
    ).fit(X_train, y_train)

    # 4) Evaluate on ORIGINAL scale
    y_pred_log = model.predict(X_test)
    y_pred = np.expm1(y_pred_log)
    y_true = np.expm1(y_test)

    rmse = float(mean_squared_error(y_true, y_pred, squared=False))
    mae  = float(mean_absolute_error(y_true, y_pred))
    r2   = float(r2_score(y_true, y_pred))

    metrics = {
        "rmse": rmse,
        "mae": mae,
        "r2": r2,
        "rows": int(len(df)),
        "features": ["hour", "day_of_week", "month", "is_weekend"],
        "model": "RandomForestRegressor(n_estimators=200, max_depth=12, random_state=42)",
    }

    # 5) Persist artifacts to GCS (versioned + latest)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    storage_client = storage.Client(project=PROJECT_ID)
    bucket = storage_client.bucket(GCS_BUCKET)

    os.makedirs("/tmp/artifacts", exist_ok=True)
    model_path = "/tmp/artifacts/model.pkl"
    metrics_path = "/tmp/artifacts/metrics.json"

    import joblib as _joblib  # ensure joblib is imported as used above
    _joblib.dump(model, model_path)
    with open(metrics_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)

    bucket.blob(f"models/{run_id}/model.pkl").upload_from_filename(model_path)
    bucket.blob("models/latest.pkl").upload_from_filename(model_path)
    bucket.blob(f"metrics/{run_id}/metrics.json").upload_from_filename(metrics_path)
    bucket.blob("metrics/latest.json").upload_from_filename(metrics_path)

    logging.info("✅ Training complete. %s", {"run_id": run_id, **metrics})
    return json.dumps({"run_id": run_id, **metrics})

def log_completion(**kwargs):
    m = kwargs["ti"].xcom_pull(task_ids="train_model")
    logging.info(
        "🎉 Model training complete! Metrics: %s. "
        "Artifacts at gs://%s/models/ and gs://%s/metrics/",
        m, GCS_BUCKET, GCS_BUCKET
    )

with DAG(
    dag_id="bike_hire_ml_pipeline_v5",
    start_date=datetime(2025, 8, 17, 0, 0),
    schedule="0 0 * * 0",   # weekly
    catchup=False,
    tags=["ml", "eu", "composer", "3-task"],
) as dag:

    # Task 1: Deterministic extract (EU) — simple and stable using rental_id
    extract_data = BigQueryInsertJobOperator(
        task_id="extract_data",
        configuration={
            "query": {
                "query": f"""
                    CREATE OR REPLACE TABLE `{TABLE_FQN}` AS
                    SELECT
                      duration AS target,
                      EXTRACT(HOUR FROM start_date)      AS hour,
                      EXTRACT(DAYOFWEEK FROM start_date) AS day_of_week,
                      EXTRACT(MONTH FROM start_date)     AS month,
                      IF(EXTRACT(DAYOFWEEK FROM start_date) IN (1,7), 1, 0) AS is_weekend
                    FROM `bigquery-public-data.london_bicycles.cycle_hire`
                    WHERE duration IS NOT NULL AND duration > 0
                    ORDER BY rental_id
                    LIMIT 100000;
                """,
                "useLegacySql": False,
            }
        },
        location=BQ_LOCATION,
        project_id=PROJECT_ID,
    )

    # Task 2: Train & persist
    train = PythonOperator(
        task_id="train_model",
        python_callable=train_model,
    )

    # Task 3: Log notify
    notify_log = PythonOperator(
        task_id="log_completion",
        python_callable=log_completion,
        provide_context=True,
    )

    extract_data >> train >> notify_log
