"""
ЛР №1. Ingestion (Extract & Load): Data Lake (Parquet) -> PostgreSQL (Docker), схема raw.

* Дані завантажуються «як є» (as is): дублікати й NULL не прибираються.
  Додається лише технічна колонка _loaded_at (час завантаження).
* Повне перезавантаження (Full Load) усіх таблиць в одній транзакції:
  якщо щось піде не так, у сховищі залишаться попередні дані.
  Тому скрипт можна безпечно запускати повторно (ідемпотентність).
"""
import os
import sys
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import create_engine, inspect, text

# Папка Data Lake: за замовчуванням data_lake/ поруч зі скриптом;
# у конвеєрі ЛР №3 її задає змінна середовища DATA_LAKE_DIR
DATA_LAKE = os.getenv("DATA_LAKE_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "data_lake")
SCHEMA = "raw"
TABLES = ["senders", "parcels", "post_offices", "shippings", "status_updates"]

# Рядок підключення до PostgreSQL (значення з docker-compose.yml); можна перевизначити змінною DWH_URL.
# Драйвер psycopg2 вказано явно: у SQLAlchemy 2.1 адреса «postgresql://» за замовчуванням шукає psycopg 3.
DB_URL = os.getenv("DWH_URL", "postgresql+psycopg2://admin:adminpassword@localhost:5432/postal_dwh")


def load_table(conn, table, df):
    """Повне перезавантаження однієї таблиці raw-шару."""
    insp = inspect(conn)
    if insp.has_table(table, schema=SCHEMA):
        existing = [c["name"] for c in insp.get_columns(table, schema=SCHEMA)]
        if existing == list(df.columns):
            # Структура не змінилася: очищаємо таблицю й вставляємо дані заново.
            # Так зберігаються залежні об'єкти (наприклад, представлення dbt у ЛР №2).
            conn.execute(text(f'TRUNCATE TABLE {SCHEMA}."{table}"'))
            df.to_sql(table, conn, schema=SCHEMA, if_exists="append", index=False, method="multi", chunksize=1000)
            return
    # Нова таблиця або змінилася структура: перестворюємо її
    df.to_sql(table, conn, schema=SCHEMA, if_exists="replace", index=False, method="multi", chunksize=1000)


def load_data_to_dwh():
    missing = [t for t in TABLES if not os.path.exists(os.path.join(DATA_LAKE, f"raw_{t}.parquet"))]
    if missing:
        raise FileNotFoundError(
            f"Не знайдено файлів для таблиць {missing} у {DATA_LAKE}. Спочатку запустіть: python data_generator.py")

    engine = create_engine(DB_URL)
    loaded_at = datetime.now(timezone.utc)

    with engine.begin() as conn:  # одна транзакція на все завантаження
        # Створення «сирої» схеми, якщо вона не існує
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))
        for table in TABLES:
            print(f"Завантаження {table}...")
            df = pd.read_parquet(os.path.join(DATA_LAKE, f"raw_{table}.parquet"))
            df["_loaded_at"] = loaded_at
            load_table(conn, table, df)

    print("Перевірка кількості рядків у DWH:")
    with engine.connect() as conn:
        for table in TABLES:
            count = conn.execute(text(f'SELECT COUNT(*) FROM {SCHEMA}."{table}"')).scalar()
            print(f"  {SCHEMA}.{table}: {count}")
    print(f"Дані успішно завантажені у схему '{SCHEMA}'!")


if __name__ == "__main__":
    try:
        load_data_to_dwh()
    except FileNotFoundError as error:
        sys.exit(str(error))
