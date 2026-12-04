"""ДЗ №7: розгалужений Airflow DAG для підрахунку олімпійських медалей."""

from __future__ import annotations

import random
import time

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.standard.operators.python import (
    BranchPythonOperator,
    PythonOperator,
)
from airflow.sdk import DAG, TriggerRule
from pendulum import datetime


DAG_ID = "serhii_pylypenko_medal_count"
MYSQL_CONNECTION_ID = "goit_mysql_db"
SOURCE_TABLE = "olympic_dataset.athlete_event_results"
TARGET_TABLE = "olympic_dataset.serhii_pylypenko_medal_counts"
MEDALS = ("Bronze", "Silver", "Gold")


def choose_medal() -> str:
    """Випадково обирає один із трьох типів медалі."""
    medal = random.choice(MEDALS)
    print(f"Randomly selected medal: {medal}")
    return medal


def choose_branch(ti) -> str:
    """Повертає task_id SQL-завдання для вибраної медалі."""
    medal = ti.xcom_pull(task_ids="choose_medal")
    task_by_medal = {
        "Bronze": "count_bronze_medals",
        "Silver": "count_silver_medals",
        "Gold": "count_gold_medals",
    }
    if medal not in task_by_medal:
        raise ValueError(f"Unsupported medal type: {medal!r}")
    selected_task = task_by_medal[medal]
    print(f"Selected branch: {selected_task}")
    return selected_task


def sleep_for_seconds(delay_seconds: int | str) -> None:
    """Створює керовану затримку перед перевіркою свіжості запису."""
    seconds = int(delay_seconds)
    if not 0 <= seconds <= 120:
        raise ValueError("delay_seconds must be between 0 and 120")
    print(f"Sleeping for {seconds} seconds before the sensor check")
    time.sleep(seconds)


CREATE_TARGET_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
    id INT AUTO_INCREMENT PRIMARY KEY,
    medal_type VARCHAR(10) NOT NULL,
    `count` INT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""


def insert_count_sql(medal: str) -> str:
    """Формує SQL підрахунку та запису для конкретного типу медалі."""
    if medal not in MEDALS:
        raise ValueError(f"Unsupported medal type: {medal!r}")
    return f"""
    INSERT INTO {TARGET_TABLE} (medal_type, `count`, created_at)
    SELECT '{medal}', COUNT(*), CURRENT_TIMESTAMP
    FROM {SOURCE_TABLE}
    WHERE medal = '{medal}';
    """


FRESH_RECORD_SENSOR_SQL = f"""
SELECT CASE
    WHEN MAX(created_at) IS NOT NULL
         AND TIMESTAMPDIFF(SECOND, MAX(created_at), CURRENT_TIMESTAMP) <= 30
    THEN 1
    ELSE 0
END AS is_fresh
FROM {TARGET_TABLE};
"""


default_args = {
    "owner": "serhii_pylypenko",
    "retries": 0,
}


with DAG(
    dag_id=DAG_ID,
    description="Count a random Olympic medal and verify the inserted row freshness",
    default_args=default_args,
    start_date=datetime(2024, 8, 4, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"delay_seconds": 5},
    tags=["serhii_pylypenko", "homework_07", "mysql"],
) as dag:
    create_table = SQLExecuteQueryOperator(
        task_id="create_medal_count_table",
        conn_id=MYSQL_CONNECTION_ID,
        sql=CREATE_TARGET_TABLE_SQL,
        autocommit=True,
    )

    choose_medal_task = PythonOperator(
        task_id="choose_medal",
        python_callable=choose_medal,
    )

    branch_by_medal = BranchPythonOperator(
        task_id="branch_by_medal",
        python_callable=choose_branch,
    )

    medal_count_tasks = []
    for medal in MEDALS:
        medal_count_tasks.append(
            SQLExecuteQueryOperator(
                task_id=f"count_{medal.lower()}_medals",
                conn_id=MYSQL_CONNECTION_ID,
                sql=insert_count_sql(medal),
                autocommit=True,
            )
        )

    delay_before_sensor = PythonOperator(
        task_id="delay_before_sensor",
        python_callable=sleep_for_seconds,
        op_kwargs={"delay_seconds": "{{ params.delay_seconds }}"},
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    check_latest_record_freshness = SqlSensor(
        task_id="check_latest_record_freshness",
        conn_id=MYSQL_CONNECTION_ID,
        sql=FRESH_RECORD_SENSOR_SQL,
        poke_interval=2,
        timeout=12,
        mode="poke",
        soft_fail=False,
    )

    create_table >> choose_medal_task >> branch_by_medal
    branch_by_medal >> medal_count_tasks >> delay_before_sensor
    delay_before_sensor >> check_latest_record_freshness

