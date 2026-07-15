from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1),
}

with DAG(
    'bda_batch_pipeline',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:

    # Task 1: Distributed Preprocessing (Scala)
    # We submit the assembled JAR
    preprocess = SparkSubmitOperator(
        task_id='preprocess_scala',
        application='/opt/spark/app/spark/preprocessing/target/scala-2.12/bdapreprocessing_2.12-1.0.jar',
        conn_id='spark_default',
        java_class='Preprocessor',
        name='BDAPreprocessing'
    )

    # Task 2: Data Validation (Spark SQL)
    # Validates preprocessed data quality before training
    validate = SparkSubmitOperator(
        task_id='validate_preprocessed_data',
        application='/opt/spark/app/spark/validation/validate_data.py',
        conn_id='spark_default',
        name='BDADataValidation'
    )

    # Task 3: Model Training (Python)
    train = SparkSubmitOperator(
        task_id='train_model_python',
        application='/opt/spark/app/spark/training/train_model.py',
        conn_id='spark_default',
        name='BDAModelTraining',
        conf={
            'spark.yarn.appMasterEnv.MLFLOW_TRACKING_URI': 'http://mlflow-server:5000',
            'spark.executorEnv.MLFLOW_TRACKING_URI': 'http://mlflow-server:5000'
        }
    )

    # Define task dependencies
    preprocess >> validate >> train

