import random
import time
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

# Параметр затримки в секундах:
# - встановіть 5 для успішного проходження сенсора (Сценарій А)
# - встановіть 35 для демонстрації падіння сенсора за таймаутом > 30 с (Сценарій Б)
DELAY_SECONDS = 35
MYSQL_CONN_ID = "mysql_default"


def pick_medal_func():
    medal = random.choice(["Bronze", "Silver", "Gold"])
    print(f"Обрано тип медалі: {medal}")
    return medal


def branch_medal_func(ti):
    selected_medal = ti.xcom_pull(task_ids="pick_medal")
    return f"calc_{selected_medal}"


def generate_delay_func():
    print(f"Запуск затримки на {DELAY_SECONDS} секунд...")
    time.sleep(DELAY_SECONDS)
    print("Затримку завершено.")


default_args = {
    "owner": "golubchyk",
    "start_date": datetime(2026, 11, 27),
}

with DAG(
    dag_id="medal_dag_golubchyk",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["goit", "hw07", "mysql"],
) as dag:

    # 1. Створення таблиці результатів
    create_table = MySqlOperator(
        task_id="create_table",
        mysql_conn_id=MYSQL_CONN_ID,
        sql="""
        CREATE TABLE IF NOT EXISTS golubchyk.hw_dag_results (
            id INT AUTO_INCREMENT PRIMARY KEY,
            medal_type VARCHAR(20),
            count INT,
            created_at DATETIME
        );
        """,
    )

    # 2. Випадковий вибір медалі
    pick_medal = PythonOperator(
        task_id="pick_medal",
        python_callable=pick_medal_func,
    )

    # 3. Розгалуження залежно від обраної медалі
    pick_medal_task = BranchPythonOperator(
        task_id="pick_medal_task",
        python_callable=branch_medal_func,
    )

    # 4. Три завдання підрахунку кількості записів для кожного типу медалі
    calc_Bronze = MySqlOperator(
        task_id="calc_Bronze",
        mysql_conn_id=MYSQL_CONN_ID,
        sql="""
        INSERT INTO golubchyk.hw_dag_results (medal_type, count, created_at)
        SELECT 'Bronze', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Bronze';
        """,
    )

    calc_Silver = MySqlOperator(
        task_id="calc_Silver",
        mysql_conn_id=MYSQL_CONN_ID,
        sql="""
        INSERT INTO golubchyk.hw_dag_results (medal_type, count, created_at)
        SELECT 'Silver', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Silver';
        """,
    )

    calc_Gold = MySqlOperator(
        task_id="calc_Gold",
        mysql_conn_id=MYSQL_CONN_ID,
        sql="""
        INSERT INTO golubchyk.hw_dag_results (medal_type, count, created_at)
        SELECT 'Gold', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Gold';
        """,
    )

    # 5. Затримка виконання (спрацьовує, якщо хоча б одна з трьох гілок успішна)
    generate_delay = PythonOperator(
        task_id="generate_delay",
        python_callable=generate_delay_func,
        trigger_rule="one_success",
    )

    # 6. Сенсор перевірки свіжості найновішого запису (не старший за 30 секунд)
    check_for_correctness = SqlSensor(
        task_id="check_for_correctness",
        conn_id=MYSQL_CONN_ID,
        sql="""
        SELECT COUNT(*)
        FROM golubchyk.hw_dag_results
        WHERE created_at >= NOW() - INTERVAL 30 SECOND;
        """,
        poke_interval=5,
        timeout=15,
        mode="poke",
    )

    create_table >> pick_medal >> pick_medal_task
    pick_medal_task >> [calc_Bronze, calc_Silver, calc_Gold] >> generate_delay
    generate_delay >> check_for_correctness
