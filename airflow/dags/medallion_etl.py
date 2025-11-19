from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# ----------- CONFIGURATION  -----------------

SPARK_SUBMIT_PATH = "/home/ritesh/spark/bin/spark-submit"
PROJECT_PATH = "/home/ritesh/ride-hailing/project"

BRONZE_JOB = f"{PROJECT_PATH}/spark_streaming/spark_bronze_stream.py"
SILVER_JOB = f"{PROJECT_PATH}/spark_streaming/spark_silver_etl.py"
GOLD_JOB = f"{PROJECT_PATH}/spark_streaming/spark_gold_etlv1.py"

DELTA_PACKAGES = "io.delta:delta-core_2.12:2.4.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"

COMMON_SPARK_CONF = [
    "--packages", DELTA_PACKAGES,
    "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"
]

# ----------- DAG DEFINITION -----------------

default_args = {
    "owner": "ritesh",
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
}

with DAG(
    dag_id="medallion_etl_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args
) as dag:

    # STEP 1 — Ingest streaming Bronze job (Kafka → Delta)
    start_bronze_stream = BashOperator(
        task_id="start_bronze_streaming_job",
        bash_command=f"""
        nohup {SPARK_SUBMIT_PATH} \
            {' '.join(COMMON_SPARK_CONF)} \
            {PROJECT_PATH}/spark_streaming/spark_bronze_stream.py > ~/bronze_stream.log 2>&1 &
        """,
    )

    # STEP 2 — Bronze → Silver batch ETL
    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=BRONZE_JOB,
        spark_binary=SPARK_SUBMIT_PATH,
        packages=DELTA_PACKAGES,
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        }
    )

    # STEP 3 — Silver → Gold batch ETL
    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application=SILVER_JOB,
        spark_binary=SPARK_SUBMIT_PATH,
        packages=DELTA_PACKAGES,
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        }
    )

    # STEP 4 — Gold summary ETL
    gold_etl = SparkSubmitOperator(
        task_id="gold_etl_daily",
        application=GOLD_JOB,
        spark_binary=SPARK_SUBMIT_PATH,
        packages=DELTA_PACKAGES,
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        }
    )

    # Define Pipeline Order
    start_bronze_stream >> bronze_to_silver >> silver_to_gold >> gold_etl
