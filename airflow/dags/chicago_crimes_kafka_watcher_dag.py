
from datetime import datetime

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor


with DAG(
    dag_id="chicago_crimes_kafka_watcher_dag",
    start_date=datetime(2026, 10, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["kafka", "chicago_crimes", "lab8"],
) as dag:

    # 1. Ждем появления нового сообщения

    wait_for_signal = AwaitMessageSensor(
        task_id="wait_for_signal",
        kafka_config_id="kafka_default",
        topics=["chicago_crimes_stream"],
        apply_function="chicago_kafka_callbacks.any_message_exists",
        poll_timeout=5,
        poll_interval=10,
        commit_offset=False,
    )

    # 2. Вычитываем и коммитим микро-батч сообщений

    drain_queue = ConsumeFromTopicOperator(
        task_id="drain_message_batch",
        kafka_config_id="kafka_default",
        topics=["chicago_crimes_stream"],
        apply_function="chicago_kafka_callbacks.ignore_message",
        commit_cadence="end_of_operator",
        max_messages=400000,
        max_batch_size=10000,
        poll_timeout=10,
    )

    # 3. Запускаем основной ETL-DAG

    trigger_etl = TriggerDagRunOperator(
        task_id="run_target_etl",
        trigger_dag_id="chicago_crimes_incremental_etl_dag",
        wait_for_completion=False,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_signal >> drain_queue >> trigger_etl
