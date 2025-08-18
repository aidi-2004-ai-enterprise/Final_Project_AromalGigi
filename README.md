# 🚴 Bike Hire ML Pipeline (Cloud Composer)

This project implements a **machine learning pipeline** using **Google Cloud Composer (Airflow 2.x)**.  
The pipeline extracts data from BigQuery, trains a machine learning model, saves artifacts to Cloud Storage, and sends a notification when training is complete.


##  Pipeline Overview

### **DAG Tasks**
1. **Extract Data (`extract_data`)**  
   - Runs a SQL query on the **London Bike Hire dataset** (`bigquery-public-data.london_bicycles.cycle_hire`)  
   - Creates/overwrites a training table in your BigQuery dataset (`ml_demo.training_data`)  
   - Selects features: `hour`, `day_of_week`, `month`, `is_weekend`  
   - Target variable: **trip duration (seconds)**

2. **Train Model (`train_model`)**  
   - Loads the table from BigQuery  
   - Trains a **RandomForestRegressor** with a log-transformed target  
   - Evaluates with **RMSE, MAE, R²**  
   - Persists model (`.pkl`) and metrics (`.json`) to GCS bucket (`gs://ml-pipeline-airflow/`), with both **versioned run IDs** and `latest` pointers

3. **Notify (`log_completion` + `notify_email`)**  
   - Logs results to **Cloud Logging**  
   - (Optional) Sends an **email notification** using Airflow’s `EmailOperator` once SMTP is configured

---

##  Environment Setup

1. **Create a Composer 2 Environment**
   - Follow [Google Docs](https://cloud.google.com/composer/docs/composer-2/run-apache-airflow-dag)  
   - Region: same as your BigQuery dataset and GCS bucket (EU)

2. **Grant Service Account Roles**
   - `roles/bigquery.jobUser`
   - `roles/bigquery.dataEditor` (on your dataset)
   - `roles/storage.objectAdmin` (on your GCS bucket)

3. **Install Extra Packages**
   Upload `requirements.txt` in Composer:
   ```txt
   scikit-learn==1.3.2
   pandas==2.1.4
   joblib==1.3.2
   ```
