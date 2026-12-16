"""DAG Airflow orchestrant le pipeline complet d'analyse des avis clients."""

import os
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param
from airflow.task.trigger_rule import TriggerRule

M3_ENRICHED_PATH = os.getenv(
    "M3_ENRICHED_PATH",
    "s3a://customer-reviews/silver/reviews_m3/enriched/",
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "avis")
KAFKA_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "3"))
# Keep Spark driver bounded so the full stack (Kafka + MinIO + Airflow + Spark + Dashboard)
# fits comfortably within Docker Desktop's default WSL2 memory limit (~3.7 GiB on 8 GB hosts).
SPARK_DRIVER_MEM = os.getenv("AIRFLOW_SPARK_DRIVER_MEMORY", "1400m")
DOCKER_EXEC_SPARK = (
    f'docker exec -e SPARK_DRIVER_MEMORY={SPARK_DRIVER_MEM} '
    f'-e PYSPARK_SUBMIT_ARGS="--driver-memory {SPARK_DRIVER_MEM} pyspark-shell" '
    "reviews-python-app"
)

DEFAULT_ARGS = {
    "owner": "member4",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=20),
}

with DAG(
    dag_id="customer_reviews_pipeline",
    description="Pipeline Lakehouse + Spark ML + Dashboard pour Amazon Reviews 2023 (Electronics)",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["bigdata", "lakehouse", "hudi", "spark-ml"],
    params={
        "sample_limit": Param(
            int(os.getenv("ML_SAMPLE_LIMIT", "1000")),
            type="integer",
            minimum=0,
            description="Nombre maximum d'avis Bronze traités par Spark ML (0 = tous).",
        ),
        "num_topics": Param(
            int(os.getenv("ML_NUM_TOPICS", "5")),
            type="integer",
            minimum=2,
            maximum=20,
            description="Nombre de thèmes LDA à extraire.",
        ),
        "force_ingest": Param(
            False,
            type="boolean",
            description="Forcer la ré-ingestion Kafka -> Bronze même si Bronze contient déjà des Parquet.",
        ),
    },
) as dag:
    check_services = BashOperator(
        task_id="check_services",
        execution_timeout=timedelta(minutes=3),
        bash_command="docker exec reviews-python-app python /app/src/quality/checks.py services",
    )

    init_datalake = BashOperator(
        task_id="init_datalake",
        execution_timeout=timedelta(minutes=3),
        bash_command=(
            'docker exec reviews-python-app python -c '
            '"import sys; from storage.init_datalake import initialize_datalake; '
            'sys.exit(0 if initialize_datalake() else 1)"'
        ),
    )

    create_topic = BashOperator(
        task_id="create_topic",
        execution_timeout=timedelta(minutes=3),
        bash_command=(
            f"docker exec kafka /opt/kafka/bin/kafka-topics.sh "
            f"--bootstrap-server kafka:9092 "
            f"--create --if-not-exists --topic {KAFKA_TOPIC} "
            f"--partitions {KAFKA_PARTITIONS} --replication-factor 1"
        ),
    )

    produce_reviews = BashOperator(
        task_id="produce_reviews",
        execution_timeout=timedelta(minutes=15),
        skip_on_exit_code=99,
        bash_command=(
            "set +e\n"
            "docker exec reviews-python-app python /app/src/quality/checks.py bronze-has-data "
            '--force-ingest "{{ params.force_ingest }}"\n'
            "rc=$?\n"
            "set -e\n"
            'if [ "$rc" -eq 99 ]; then exit 99; fi\n'
            'if [ "$rc" -ne 0 ]; then exit "$rc"; fi\n'
            "docker exec reviews-python-app python /app/src/ingestion/producer.py\n"
        ),
    )

    consume_to_bronze = BashOperator(
        task_id="consume_to_bronze",
        trigger_rule=TriggerRule.NONE_FAILED,
        execution_timeout=timedelta(minutes=15),
        skip_on_exit_code=99,
        bash_command=(
            "set +e\n"
            "docker exec reviews-python-app python /app/src/quality/checks.py bronze-has-data "
            '--force-ingest "{{ params.force_ingest }}"\n'
            "rc=$?\n"
            "set -e\n"
            'if [ "$rc" -eq 99 ]; then exit 99; fi\n'
            'if [ "$rc" -ne 0 ]; then exit "$rc"; fi\n'
            "docker exec reviews-python-app python /app/src/ingestion/consumer.py\n"
        ),
    )

    quality_bronze = BashOperator(
        task_id="quality_bronze",
        trigger_rule=TriggerRule.NONE_FAILED,
        execution_timeout=timedelta(minutes=5),
        bash_command="docker exec reviews-python-app python /app/src/quality/checks.py bronze",
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        execution_timeout=timedelta(minutes=30),
        bash_command=f"{DOCKER_EXEC_SPARK} python /app/src/storage/silver/silver_hudi_writer.py",
    )

    quality_silver = BashOperator(
        task_id="quality_silver",
        execution_timeout=timedelta(minutes=15),
        bash_command=f"{DOCKER_EXEC_SPARK} python /app/src/quality/checks.py silver",
    )

    run_spark_ml = BashOperator(
        task_id="run_spark_ml",
        execution_timeout=timedelta(minutes=30),
        bash_command=(
            f"{DOCKER_EXEC_SPARK} python /app/src/ml/pipeline.py "
            "--sample-limit {{ params.sample_limit }} --num-topics {{ params.num_topics }}"
        ),
    )

    preview_m3_merge = BashOperator(
        task_id="preview_m3_merge",
        execution_timeout=timedelta(minutes=20),
        bash_command=(
            f"{DOCKER_EXEC_SPARK} python /app/src/storage/silver/m3_hudi_adapter.py "
            f"--m3-path {M3_ENRICHED_PATH}"
        ),
    )

    apply_m3_merge = BashOperator(
        task_id="apply_m3_merge",
        execution_timeout=timedelta(minutes=45),
        bash_command=(
            f"{DOCKER_EXEC_SPARK} python /app/src/storage/silver/m3_hudi_adapter.py "
            f"--m3-path {M3_ENRICHED_PATH} --apply"
        ),
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        execution_timeout=timedelta(minutes=15),
        bash_command=f"{DOCKER_EXEC_SPARK} python /app/src/storage/gold/gold_hudi_writer.py",
    )

    ml_gold_metrics = BashOperator(
        task_id="ml_gold_metrics",
        execution_timeout=timedelta(minutes=15),
        bash_command=f"{DOCKER_EXEC_SPARK} python /app/src/analytics/ml_gold_metrics.py",
    )

    quality_gold = BashOperator(
        task_id="quality_gold",
        execution_timeout=timedelta(minutes=10),
        bash_command=(
            f"{DOCKER_EXEC_SPARK} python /app/src/quality/checks.py gold "
            '--run-started-at "{{ dag_run.start_date.isoformat() }}"'
        ),
    )

    (
        check_services
        >> init_datalake
        >> create_topic
        >> produce_reviews
        >> consume_to_bronze
        >> quality_bronze
        >> bronze_to_silver
        >> quality_silver
        >> run_spark_ml
        >> preview_m3_merge
        >> apply_m3_merge
        >> silver_to_gold
        >> ml_gold_metrics
        >> quality_gold
    )
