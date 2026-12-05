"""Airflow DAG для послідовного запуску трьох Spark jobs фінального проєкту."""

import pendulum

try:
    from airflow.sdk import DAG
except ImportError:  # Сумісність з Airflow 2.x.
    from airflow import DAG

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


PROJECT_ROOT = "/opt/airflow/project"
LAKEHOUSE_ROOT = f"{PROJECT_ROOT}/.runtime/lakehouse"
SOURCE_DIR = f"{PROJECT_ROOT}/.runtime/data"


with DAG(
    dag_id="goit_final_project_batch_datalake",
    description="Landing -> Bronze -> Silver -> Gold for Olympic data",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Kyiv"),
    schedule=None,
    catchup=False,
    tags=["goit", "final-project", "spark", "datalake"],
) as dag:
    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application=f"{PROJECT_ROOT}/part2/landing_to_bronze.py",
        application_args=[
            "--source-dir",
            SOURCE_DIR,
            "--lakehouse-root",
            LAKEHOUSE_ROOT,
        ],
        conn_id="spark_default",
        verbose=True,
    )

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=f"{PROJECT_ROOT}/part2/bronze_to_silver.py",
        application_args=["--lakehouse-root", LAKEHOUSE_ROOT],
        conn_id="spark_default",
        verbose=True,
    )

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application=f"{PROJECT_ROOT}/part2/silver_to_gold.py",
        application_args=["--lakehouse-root", LAKEHOUSE_ROOT],
        conn_id="spark_default",
        verbose=True,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
