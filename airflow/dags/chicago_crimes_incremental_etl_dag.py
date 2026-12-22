
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CLICKHOUSE_CONN_ID = "click_test"


def on_failure_alert(context):
    """Вызывается после исчерпания всех retries."""
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' "
        f"окончательно упал (run_id={context['run_id']})."
    )


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}


with DAG(
    dag_id="chicago_crimes_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "chicago_crimes", "lab8"],
) as dag:

    # --- 1. Сенсор: ожидаем появления новых сырых данных ---

    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM staging.chicago_crimes_raw
            WHERE record_inserted_at > greatest(
                (
                    SELECT max(raw_record_inserted_at)
                    FROM storage.chicago_crimes_clean
                ),
                (
                    SELECT max(raw_record_inserted_at)
                    FROM staging.chicago_crimes_errors
                )
            )
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60,
        soft_fail=True,
        do_xcom_push=True
    )

    # --- 2. Загрузка валидных и ошибочных данных ---

    @task_group(group_id="load_group")
    def load_group():

        # Фиксируем верхнюю границу инкремента
        
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                SELECT toString(max(record_inserted_at))
                    AS max_raw_inserted_at
                FROM staging.chicago_crimes_raw
                WHERE record_inserted_at > greatest(
                    (
                        SELECT max(raw_record_inserted_at)
                        FROM storage.chicago_crimes_clean
                    ),
                    (
                        SELECT max(raw_record_inserted_at)
                        FROM staging.chicago_crimes_errors
                    )
                )
            """,
            do_xcom_push=True
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:

            hook = ClickHouseHook(
                clickhouse_conn_id=CLICKHOUSE_CONN_ID
            )

            ti = kwargs["ti"]

            # Получаем верхнюю границу из XCom

            xcom_result = ti.xcom_pull(
                task_ids="load_group.get_max_raw_inserted_at"
            )

            param2 = xcom_result[0][0]

            # Получаем нижнюю границу из целевой таблицы

            param1 = hook.get_first("""
                SELECT toString(max(raw_record_inserted_at))
                FROM storage.chicago_crimes_clean
            """)[0]

            if param1 >= param2:
                logging.info("Новых валидных данных нет.")
                return 0

            rows_before = hook.get_first(
                "SELECT count() FROM storage.chicago_crimes_clean"
            )[0]

            logging.info(
                f"Интервал загрузки: ({param1}; {param2}]"
            )

            insert_sql = f"""
                INSERT INTO storage.chicago_crimes_clean
                (
                    id, case_number, event_time, block,
                    iucr, primary_type, description,
                    location_description, arrest, domestic,
                    beat, district, ward, community_area,
                    fbi_code, x_coordinate, y_coordinate,
                    year, updated_on, latitude, longitude,
                    location, raw_record_inserted_at
                )
                SELECT
                    id, case_number, event_time, block,
                    iucr, primary_type, description,
                    location_description, arrest, domestic,
                    beat, district, ward, community_area,
                    fbi_code, x_coordinate, y_coordinate,
                    year, updated_on, latitude, longitude,
                    location, raw_record_inserted_at
                FROM staging.chicago_crimes_valid_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
                WHERE id NOT IN
                (
                    SELECT id
                    FROM storage.chicago_crimes_clean
                )
                LIMIT 1 BY id
                SETTINGS max_partitions_per_insert_block = 300
            """

            hook.run(insert_sql)

            rows_after = hook.get_first(
                "SELECT count() FROM storage.chicago_crimes_clean"
            )[0]

            inserted_rows = rows_after - rows_before

            logging.info(
                f"Вставлено валидных записей: {inserted_rows}"
            )

            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:

            hook = ClickHouseHook(
                clickhouse_conn_id=CLICKHOUSE_CONN_ID
            )

            ti = kwargs["ti"]

            # Получаем верхнюю границу из XCom

            xcom_result = ti.xcom_pull(
                task_ids="load_group.get_max_raw_inserted_at"
            )

            param2 = xcom_result[0][0]

            # Получаем нижнюю границу из таблицы ошибок

            param1 = hook.get_first("""
                SELECT toString(max(raw_record_inserted_at))
                FROM staging.chicago_crimes_errors
            """)[0]

            if param1 >= param2:
                logging.info("Новых ошибочных данных нет.")
                return 0

            rows_before = hook.get_first(
                "SELECT count() FROM staging.chicago_crimes_errors"
            )[0]

            logging.info(
                f"Интервал загрузки ошибок: ({param1}; {param2}]"
            )

            insert_sql = f"""
                INSERT INTO staging.chicago_crimes_errors
                (
                    id, case_number, event_time, block,
                    iucr, primary_type, description,
                    location_description, arrest, domestic,
                    beat, district, ward, community_area,
                    fbi_code, x_coordinate, y_coordinate,
                    year, updated_on, latitude, longitude,
                    location, _message_timestamp,
                    _topic, _partition, _offset,
                    _error, _raw_message,
                    raw_record_inserted_at, error_reason
                )
                SELECT
                    id, case_number, event_time, block,
                    iucr, primary_type, description,
                    location_description, arrest, domestic,
                    beat, district, ward, community_area,
                    fbi_code, x_coordinate, y_coordinate,
                    year, updated_on, latitude, longitude,
                    location, _message_timestamp,
                    _topic, _partition, _offset,
                    _error, _raw_message,
                    raw_record_inserted_at, error_reason
                FROM staging.chicago_crimes_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
                WHERE (_topic, _partition, _offset) NOT IN
                (
                    SELECT _topic, _partition, _offset
                    FROM staging.chicago_crimes_errors
                )
                LIMIT 1 BY _topic, _partition, _offset
            """

            hook.run(insert_sql)

            rows_after = hook.get_first(
                "SELECT count() FROM staging.chicago_crimes_errors"
            )[0]

            inserted_errors = rows_after - rows_before

            logging.info(
                f"Вставлено ошибочных записей: {inserted_errors}"
            )

            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()

        get_max_raw_inserted_at >> valid
        get_max_raw_inserted_at >> errors

        return {
            "valid": valid,
            "errors": errors,
            "max_raw_inserted_at": get_max_raw_inserted_at
        }

    # --- 3. Проверка итогов через XCom ---

    @task(task_id="check_results")
    def get_check_results(
        valid_rows: int,
        error_rows: int,
        **kwargs
    ) -> dict:

        summary = {
            "inserted_rows": valid_rows,
            "inserted_errors": error_rows
        }

        hook = ClickHouseHook(
            clickhouse_conn_id=CLICKHOUSE_CONN_ID
        )

        ti = kwargs["ti"]

        xcom_result = ti.xcom_pull(
            task_ids="load_group.get_max_raw_inserted_at"
        )

        param2 = xcom_result[0][0]

        raw_count = hook.get_first(f"""
            SELECT count()
            FROM staging.chicago_crimes_raw
            WHERE record_inserted_at <= '{param2}'
        """)[0]

        clean_count = hook.get_first(f"""
            SELECT count()
            FROM storage.chicago_crimes_clean
            WHERE raw_record_inserted_at <= '{param2}'
        """)[0]

        errors_count = hook.get_first(f"""
            SELECT count()
            FROM staging.chicago_crimes_errors
            WHERE raw_record_inserted_at <= '{param2}'
        """)[0]

        logging.info(f"Итог загрузки: {summary}")

        logging.info(
            f"Баланс записей: raw={raw_count}, "
            f"clean={clean_count}, errors={errors_count}"
        )

        if raw_count != clean_count + errors_count:
            raise ValueError("Нарушен баланс записей!")

        logging.info("Баланс записей соблюден.")

        return summary

    # --- 4. Уведомление ---

    @task(task_id="notify")
    def do_notify(summary: dict):

        if (
            summary["inserted_rows"] == 0
            and summary["inserted_errors"] == 0
        ):
            logging.warning(
                "За этот запуск новых данных не было."
            )
        else:
            logging.info(
                f"Загрузка завершена успешно: {summary}"
            )

    # 1. Объявляем задачи и передаем XCom-данные

    load_result = load_group()

    check_task = get_check_results(
        load_result["valid"],
        load_result["errors"]
    )

    notify_task = do_notify(check_task)

    # 2. Прописываем всю цепочку

    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["valid"] >> check_task >> notify_task

    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["errors"] >> check_task >> notify_task

