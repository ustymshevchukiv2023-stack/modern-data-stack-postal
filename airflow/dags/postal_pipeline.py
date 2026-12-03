"""
ЛР №3. Оркестрація ELT-конвеєра поштової служби (варіант 24) в Apache Airflow 3.

Граф завдань:
    extract_and_load_raw_data  >>  dbt_run_transformations  >>  dbt_test_data_quality

1. PythonOperator — генерує OLTP-дані в Data Lake і завантажує їх у схему raw (ЛР №1).
2. BashOperator   — dbt run: staging-шар і вітрини схеми «Зірка» (ЛР №2).
3. BashOperator   — dbt test: Data Quality Gate — якщо тести не пройдуть, конвеєр стане червоним.

Шляхи беруться зі змінних середовища (їх задає docker-compose.yml), а якщо їх немає —
обчислюються від розташування цього файлу, тож абсолютні шляхи прописувати не треба.
"""
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

DAGS_DIR = Path(__file__).resolve().parent
SCRIPTS_DIR = DAGS_DIR / "scripts"          # копії скриптів ЛР №1
PROJECT_DIR = DAGS_DIR.parent.parent        # корінь репозиторію (для запуску без Docker)

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", str(PROJECT_DIR / "postal_dbt"))
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", DBT_PROJECT_DIR)
DBT_BIN = os.getenv("DBT_BIN", "dbt")
DATA_LAKE_DIR = os.getenv("DATA_LAKE_DIR", str(PROJECT_DIR / "data_lake"))

# Службові файли dbt пишемо в /tmp, а не в папку проєкту
DBT_FLAGS = (
    f'--project-dir "{DBT_PROJECT_DIR}" --profiles-dir "{DBT_PROFILES_DIR}" '
    "--target-path /tmp/postal_dbt/target --log-path /tmp/postal_dbt/logs"
)


def extract_and_load_raw_data():
    """ЛР №1: генерація даних у Data Lake (Parquet) і завантаження «як є» у схему raw."""
    os.environ["DATA_LAKE_DIR"] = DATA_LAKE_DIR
    if str(SCRIPTS_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPTS_DIR))
    # Імпорт усередині функції: pandas і Faker завантажуються лише під час виконання таска,
    # а не щоразу, коли планувальник перечитує DAG-файл
    import data_generator
    from load_to_dwh import load_data_to_dwh

    data_generator.main()
    load_data_to_dwh()


# Базові налаштування для всіх тасків
default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,                         # одна повторна спроба в разі помилки
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="postal_elt_pipeline",
    default_args=default_args,
    description="Конвеєр завантаження та трансформації даних поштової служби",
    schedule="@daily",                    # щодня опівночі (в Airflow 2 — schedule_interval)
    catchup=False,                        # не запускати за минулі дати при першому старті
    max_active_runs=1,                    # запуски не накладаються один на одного
    tags=["lab3", "elt", "postal"],
) as dag:

    # Task 1: видобуток і завантаження «сирих» даних (ЛР №1)
    extract_load_task = PythonOperator(
        task_id="extract_and_load_raw_data",
        python_callable=extract_and_load_raw_data,
    )

    # Task 2: трансформація даних у dbt (ЛР №2)
    dbt_run_task = BashOperator(
        task_id="dbt_run_transformations",
        bash_command=f"{DBT_BIN} run {DBT_FLAGS}",
    )

    # Task 3: тести якості даних — Data Quality Gate (ЛР №3)
    dbt_test_task = BashOperator(
        task_id="dbt_test_data_quality",
        bash_command=f"{DBT_BIN} test {DBT_FLAGS}",
    )

    # Трансформація — тільки після успішного завантаження, тести — після трансформації
    extract_load_task >> dbt_run_task >> dbt_test_task
