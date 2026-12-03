# Образ Airflow для ЛР №3: офіційний Apache Airflow + бібліотеки конвеєра + dbt
FROM apache/airflow:3.4.0-python3.12

# Бібліотеки скриптів ЛР №1. Версію Airflow фіксуємо, а решту узгоджуємо з офіційним
# файлом обмежень, щоб pip не зламав залежності самого Airflow
COPY requirements-airflow.txt /requirements-airflow.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements-airflow.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"

# dbt (ЛР №2) — в окремому віртуальному середовищі, щоб його залежності не конфліктували з Airflow
RUN python -m venv /home/airflow/dbt-venv \
 && PIP_USER=false /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core>=1.10,<1.13" "dbt-postgres>=1.9,<2.0"
