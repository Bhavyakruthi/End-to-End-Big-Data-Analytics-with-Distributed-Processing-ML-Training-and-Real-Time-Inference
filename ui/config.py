# Configuration for ML Ops UI
import os

# API Backend
API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")

# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# HDFS
HDFS_NAMENODE = os.getenv("HDFS_NAMENODE", "http://localhost:9870")
HDFS_BASE_PATH = "/user/bda_project"

# Airflow
AIRFLOW_BASE_URL = os.getenv("AIRFLOW_BASE_URL", "http://localhost:8081")
AIRFLOW_USERNAME = os.getenv("AIRFLOW_USERNAME", "admin")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "admin")

# MLflow
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")

# Kaggle (set via environment or .env file)
KAGGLE_USERNAME = os.getenv("KAGGLE_USERNAME", "")
KAGGLE_KEY = os.getenv("KAGGLE_KEY", "")

# UI Settings
PAGE_TITLE = "ML Ops - Big Data Analytics"
PAGE_ICON = "🚀"
LAYOUT = "wide"

# Data paths
RAW_DATA_PATH = f"{HDFS_BASE_PATH}/data/raw"
PREPROCESSED_DATA_PATH = f"{HDFS_BASE_PATH}/data/preprocessed"
MODELS_PATH = f"{HDFS_BASE_PATH}/models"
REPORTS_PATH = f"{HDFS_BASE_PATH}/reports"
