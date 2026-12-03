# Modern Data Stack: Поштова служба

Наскрізна аналітична платформа для поштової служби — від генерації транзакційних даних до BI-дашборду.
Дані щодня проходять конвеєр **Extract → Load → Transform → Test**: Python генерує й завантажує їх у сховище
PostgreSQL, dbt очищає дані й будує схему «Зірка», Apache Airflow запускає все за розкладом і зупиняє конвеєр,
якщо тести якості не пройдено, а Metabase показує результат у вигляді графіків. Документація та карта походження
даних (Data Lineage) генеруються з коду автоматично.

Проєкт виконано в межах лабораторних робіт №1–4 з дисципліни «Технології сховищ даних», варіант 24 «Поштова служба».

Автор: Шевчук Устим ТСД-401

## Стек технологій

| Шар | Інструмент | Для чого |
|---|---|---|
| Генерація та завантаження (EL) | Python 3, pandas, Faker, SQLAlchemy | імітація OLTP-даних і завантаження в сховище |
| Data Lake | Parquet (PyArrow) | сирі файли `data_lake/*.parquet` |
| Сховище (DWH) | PostgreSQL 15 у Docker | схеми `raw` і `analytics` |
| Трансформації (T) | dbt Core 1.12 + dbt-postgres | staging-шар, схема «Зірка», 48 тестів, документація |
| Оркестрація | Apache Airflow 3.4 у Docker | щоденний DAG: завантаження → dbt run → dbt test |
| BI | Metabase 0.64 у Docker | графіки й дашборд на основі вітрин |
| Інфраструктура | Docker Compose | PostgreSQL, Airflow і Metabase однією командою |
| Автоматизація | Python (REST API Metabase), Playwright | налаштування Metabase і скріншоти для README |

## Архітектура

```mermaid
flowchart LR
    subgraph AF["Apache Airflow — DAG postal_elt_pipeline, щодня"]
        A["data_generator.py<br/>Python + Faker"] -->|Parquet| B[("Data Lake<br/>data_lake/*.parquet")]
        B -->|load_to_dwh.py| C[("PostgreSQL<br/>схема raw")]
        C -->|"dbt run: staging"| D["analytics.stg_*<br/>очищення"]
        D -->|"dbt run: marts"| E["analytics.dim_* і fct_*<br/>схема «Зірка»"]
        E -->|"dbt test"| F{"Data Quality Gate"}
    end
    E --> M["Metabase<br/>графіки й дашборд"]
    E -.->|"dbt docs generate"| L["Документація<br/>і Data Lineage"]
```

## Результати проєкту

**Обсяг:** 5 сирих таблиць (≈23 тис. рядків), 5 staging-представлень, 6 вітрин схеми «Зірка», 48 тестів якості
даних, DAG із трьох тасків, два графіки й дашборд у Metabase.

### Дашборд у Metabase

**Динаміка відправлень** — кількість відправлень за місяцями (`fct_shippings`, лінійний графік):

<!-- img:metabase_shipments_trend:start -->
![Metabase: динаміка відправлень за місяцями (лінійний графік)](images/metabase_shipments_trend.png)
<!-- img:metabase_shipments_trend:end -->

**Топ-5 відправників за кількістю відправлень** — Join `fct_shippings` з `dim_senders` (стовпчиковий графік):

<!-- img:metabase_top5_senders:start -->
![Metabase: топ-5 відправників за кількістю відправлень (стовпчиковий графік)](images/metabase_top5_senders.png)
<!-- img:metabase_top5_senders:end -->

### Data Lineage у dbt

Шлях даних від сирих таблиць (`raw_postal.*`, зелені) через staging-моделі до вітрин схеми «Зірка»:

<!-- img:dbt_lineage_graph:start -->
![Документація dbt: граф Data Lineage (sources → staging → marts)](images/dbt_lineage_graph.png)
<!-- img:dbt_lineage_graph:end -->

### Конвеєр в Airflow

Успішний запуск DAG-а `postal_elt_pipeline`, вкладка Graph:

<!-- img:airflow_dag_graph:start -->
![Граф успішного запуску DAG postal_elt_pipeline в Airflow (вкладка Graph)](images/airflow_dag_graph.png)
<!-- img:airflow_dag_graph:end -->

## Структура репозиторію

```
modern-data-stack-postal/
├── data_generator.py          # ЛР №1: генерація OLTP-даних → data_lake/*.parquet
├── load_to_dwh.py             # ЛР №1: завантаження Parquet → PostgreSQL, схема raw
├── data_lake/                 # Data Lake: сирі файли Parquet
├── postal_dbt/                # ЛР №2: dbt-проєкт (структура описана нижче)
├── airflow/                   # ЛР №3: Apache Airflow
│   ├── Dockerfile             # образ Airflow + бібліотеки конвеєра + dbt
│   ├── requirements-airflow.txt
│   └── dags/
│       ├── postal_pipeline.py # DAG postal_elt_pipeline
│       ├── .airflowignore
│       └── scripts/           # копії скриптів ЛР №1 для таска Airflow
├── tools/
│   ├── setup_metabase.py      # ЛР №4: автоналаштування Metabase через API
│   └── screenshots.py         # скріншоти для README (Airflow, Metabase, Lineage)
├── images/                    # скріншоти результатів
├── docker-compose.yml         # PostgreSQL, Airflow і Metabase
├── requirements.txt           # залежності Python (зокрема dbt)
├── sql/checks.sql             # SQL-перевірки raw-шару
└── README.md
```

## Модель даних raw-шару (ЛР №1)

Три виміри (відправники, посилки, відділення) і два факти (відправлення, зміни статусів).

```mermaid
erDiagram
    SENDERS ||--o{ SHIPPINGS : "відправляє"
    PARCELS ||--o| SHIPPINGS : "відправляється"
    POST_OFFICES ||--o{ SHIPPINGS : "відправлення і призначення"
    SHIPPINGS ||--|{ STATUS_UPDATES : "має статуси"
    POST_OFFICES ||--o{ STATUS_UPDATES : "реєструє статус"
```

| Таблиця | Тип | Рядків | Основні колонки |
|---|---|---|---|
| `senders` | вимір | 840 (800 + 40 дублікатів) | `sender_id`, `full_name`, `sender_type`, `phone`, `email`, `city`, `registration_date` |
| `parcels` | вимір | 4 000 | `parcel_id`, `parcel_type`, `content_category`, `weight_kg`, `declared_value`, `is_fragile` |
| `post_offices` | вимір | 64 | `post_office_id`, `office_name`, `office_type`, `city`, `region`, `address`, `max_weight_kg` |
| `shippings` | факт | 3 800 | `shipping_id`, `parcel_id`, `sender_id`, `origin_office_id`, `destination_office_id`, `shipping_date`, `delivery_type`, `payment_method`, `shipping_cost` (тариф доставки), `current_status` |
| `status_updates` | факт | ≈14 тис. | `update_id`, `shipping_id`, `post_office_id`, `status`, `status_time`, `comment` |

У raw-шарі до кожної таблиці додано технічну колонку `_loaded_at` — час завантаження.

Бізнес-правила генератора: кожна посилка відправляється не більше одного разу; відділення відправлення — у місті
відправника; посилки, важчі за 30 кг, не потрапляють у поштомати; статуси йдуть у хронологічному порядку
(`accepted` → `in_transit` → `arrived` → `delivered` / `returned`, або `lost`); зв'язки (FK) завжди коректні.

### Навмисні «брудні» дані

Raw-шар зберігає дані без змін, тому генератор навмисно додає проблеми, які очищає staging-шар dbt:

| Проблема | Таблиця | Обсяг | Як очищено в ЛР №2 |
|---|---|---|---|
| пропущений email | `senders` | 10 % | `coalesce(email, 'unknown@example.com')` + ознака `has_email` |
| повні дублікати рядків | `senders` | 5 % (40 рядків) | `row_number()` і відбір першого рядка |
| немає оголошеної вартості | `parcels` | 5 % | макрос `non_negative_amount` → 0 |
| від'ємна оголошена вартість | `parcels` | 1 % (40 рядків) | макрос `non_negative_amount` → 0 |
| немає коментаря | `status_updates` | ≈20 % | залишається NULL + ознака `has_comment` |

## ЛР №2: dbt-проєкт `postal_dbt`

### Структура

```
postal_dbt/
├── dbt_project.yml              # налаштування проєкту: staging → view, marts → table
├── profiles.yml                 # підключення до DWH (паролі — зі змінних середовища)
├── macros/
│   └── non_negative_amount.sql  # макрос Jinja: NULL і від'ємні суми → 0
├── models/
│   ├── staging/                 # шар очищення (представлення)
│   │   ├── src_postal.yml       # опис джерел (схема raw) і тести сирих даних
│   │   ├── schema.yml           # опис і тести staging-моделей (ЛР №3: sender_id)
│   │   ├── stg_senders.sql
│   │   ├── stg_parcels.sql
│   │   ├── stg_post_offices.sql
│   │   ├── stg_shippings.sql
│   │   └── stg_status_updates.sql
│   └── marts/                   # вітрини схеми «Зірка» (таблиці)
│       ├── schema.yml           # описи й тести вітрин (документація для ЛР №4)
│       ├── dim_senders.sql
│       ├── dim_parcels.sql
│       ├── dim_post_offices.sql
│       ├── dim_dates.sql
│       ├── fct_shippings.sql
│       └── fct_status_updates.sql
├── tests/
│   ├── generic/non_negative.sql                       # власний generic-тест
│   └── assert_delivered_shippings_have_delivered_at.sql  # singular-тест
└── analyses/  seeds/  snapshots/  # стандартні папки dbt (поки порожні)
```

### Шари моделей

| Модель | Матеріалізація | Що робить |
|---|---|---|
| `stg_senders` | view | прибирає дублікати (`row_number()`), заповнює порожні email, нормалізує текст |
| `stg_parcels` | view | очищає «ціну» посилки: оголошена вартість не менша за 0, ознака `is_value_declared` |
| `stg_post_offices` | view | додає українську назву типу відділення |
| `stg_shippings` | view | приводить типи (`shipped_at`), перевіряє, що вартість не від'ємна |
| `stg_status_updates` | view | приводить типи, порожні коментарі → NULL |
| `dim_senders` | table | вимір «хто»: відправник і його тип |
| `dim_parcels` | table | вимір «що»: тип посилки, вміст, вагова категорія, оголошена вартість |
| `dim_post_offices` | table | вимір «де»: відділення, поштомати, сортувальні центри |
| `dim_dates` | table | вимір «коли»: календар з назвами місяців і днів тижня |
| `fct_shippings` | table | факт «відправлення»: час доставки, тариф, комісія, загальна сума |
| `fct_status_updates` | table | факт «зміни статусів»: порядковий номер події, години від попереднього статусу |

### Схема «Зірка»

```mermaid
erDiagram
    DIM_SENDERS ||--o{ FCT_SHIPPINGS : "sender_id"
    DIM_PARCELS ||--o| FCT_SHIPPINGS : "parcel_id"
    DIM_POST_OFFICES ||--o{ FCT_SHIPPINGS : "origin_office_id, destination_office_id"
    DIM_DATES ||--o{ FCT_SHIPPINGS : "shipping_date"
    FCT_SHIPPINGS ||--|{ FCT_STATUS_UPDATES : "shipping_id"
    DIM_POST_OFFICES ||--o{ FCT_STATUS_UPDATES : "post_office_id"
```

У центрі — факт `fct_shippings` (зерно — одне відправлення), навколо — виміри. Метрики факту:

- `delivery_hours` — години від відправлення до отримання (з журналу статусів);
- `shipping_cost` — тариф доставки;
- `insurance_fee` — комісія 0,5 % від оголошеної вартості посилки (з виміру посилок);
- `total_amount = shipping_cost + insurance_fee` — загальна сума до сплати.

### Тести

`dbt test` запускає 48 тестів (у ЛР №3 — як Data Quality Gate в Airflow): `unique`, `not_null`, `relationships` (кожен зовнішній ключ факту має відповідний
рядок у вимірі), `accepted_values`, власний generic-тест `non_negative` і singular-тест
`assert_delivered_shippings_have_delivered_at`.

Три тести на сирих джерелах навмисно мають рівень `warn`: вони показують дублікати, порожні email і від'ємні суми
в raw-шарі (`WARN 40`, `WARN 83`, `WARN 40`). Ті самі перевірки на staging-моделях проходять — отже, очищення працює.

## ЛР №3: оркестрація в Apache Airflow

DAG `postal_elt_pipeline` (файл `airflow/dags/postal_pipeline.py`) об'єднує ЛР №1 і ЛР №2 в один
автоматизований конвеєр і щодня запускає його за розкладом.

```mermaid
flowchart LR
    T1["extract_and_load_raw_data<br/>PythonOperator<br/>Data Lake → raw"] --> T2["dbt_run_transformations<br/>BashOperator<br/>dbt run"]
    T2 --> T3["dbt_test_data_quality<br/>BashOperator<br/>dbt test"]
```

| Таск | Оператор | Що робить |
|---|---|---|
| `extract_and_load_raw_data` | PythonOperator | викликає функції скриптів ЛР №1 з `airflow/dags/scripts/`: генерує дані в Data Lake і завантажує їх у схему `raw` |
| `dbt_run_transformations` | BashOperator | `dbt run` — staging-представлення й вітрини схеми «Зірка» |
| `dbt_test_data_quality` | BashOperator | `dbt test` — якщо хоч один тест впаде з помилкою, таск і весь запуск стануть червоними |

Налаштування DAG-а: розклад `@daily`, `catchup=False`, `retries=1` з паузою 5 хвилин, `max_active_runs=1`
(запуски не накладаються). Залежності: `extract_load_task >> dbt_run_task >> dbt_test_task`.

### Data Quality Gate

У `postal_dbt/models/staging/schema.yml` для поля `sender_id` моделі `stg_senders` (аналог `user_id` у `stg_users`
з прикладу методички) задано тести `unique` і `not_null`. Таск `dbt_test_data_quality` запускає їх разом з
іншими тестами проєкту (усього 48) після кожної трансформації.

### Як влаштовано середовище

Airflow не працює безпосередньо у Windows, тому він запускається в Docker поруч зі сховищем
(сервіс `airflow` у `docker-compose.yml`, режим `standalone`):

| Файл | Призначення |
|---|---|
| `airflow/Dockerfile` | образ `apache/airflow:3.4.0-python3.12` + бібліотеки скриптів ЛР №1 + dbt в окремому віртуальному середовищі |
| `airflow/requirements-airflow.txt` | бібліотеки для таска `extract_and_load_raw_data` |
| `airflow/dags/postal_pipeline.py` | DAG конвеєра |
| `airflow/dags/scripts/` | копії `data_generator.py` і `load_to_dwh.py` з ЛР №1 |
| `airflow/dags/.airflowignore` | Airflow не шукає DAG-и в папці `scripts/` |

Шляхи до dbt-проєкту й Data Lake DAG бере зі змінних середовища (`DBT_PROJECT_DIR`, `DATA_LAKE_DIR`, `DBT_BIN`),
які задає `docker-compose.yml`, тож абсолютних шляхів у коді немає. Веб-інтерфейс — http://localhost:8080,
вхід без пароля (`AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True`), бо це локальний навчальний стенд.

### Відмінності від прикладу в методичці

Приклад у методичці написано для Airflow 2, а `pip install apache-airflow` зараз встановлює Airflow 3 (тут — 3.4.0):

- оператори імпортуються з `airflow.providers.standard.operators.bash` і `...python`, а DAG — з `airflow.sdk`;
- розклад задає параметр `schedule` (параметр `schedule_interval` в Airflow 3 видалено);
- важкі імпорти (pandas, Faker) виконуються всередині функції таска, щоб планувальник швидко перечитував DAG-файл;
- у методичці функцію `load_data_to_dwh` імпортують з `data_generator`, але в ЛР №1 вона в `load_to_dwh.py`,
  тому таск викликає `data_generator.main()` і `load_to_dwh.load_data_to_dwh()`;
- службові файли dbt таски пишуть у `/tmp` (`--target-path`, `--log-path`), а не в папку проєкту.

## ЛР №4: BI, Data Governance і Data Lineage

### Metabase

Сервіс `metabase` (образ `metabase/metabase:v0.64.1`) додано в `docker-compose.yml` поруч зі сховищем;
веб-інтерфейс — http://localhost:3000. Налаштування Metabase зберігаються в томі `metabase_data`.

Підключення до сховища (Admin → Databases або перший запуск):

| Поле | Значення |
|---|---|
| Database type | PostgreSQL |
| Display name | Postal DWH |
| Host | `dwh_postgres` — ім'я сервісу з `docker-compose.yml`: контейнери бачать один одного за іменами в мережі Docker, а `localhost` усередині контейнера Metabase — це сам Metabase |
| Port | 5432 |
| Database name | postal_dwh |
| Username / Password | admin / adminpassword |

Скрипт `tools/setup_metabase.py` робить усе це через REST API: створює адміністратора
(`admin@example.com` / `PostalDwh2026`, лише для локального стенда), підключає сховище, створює два графіки й дашборд
«Поштова служба — аналітика». Його можна запускати повторно — наявні об'єкти не дублюються.

| Графік (Question) | Вид | Запит |
|---|---|---|
| Динаміка відправлень | Line | кількість рядків `fct_shippings`, згруповано за місяцем `shipping_date` |
| Топ-5 відправників за кількістю відправлень | Bar | Join `fct_shippings` з `dim_senders`, групування за відправником, 5 найбільших |

```sql
-- Топ-5 відправників за кількістю відправлень
SELECT s.full_name AS "Відправник",
       COUNT(*)    AS "Кількість відправлень"
FROM analytics.fct_shippings f
JOIN analytics.dim_senders s ON s.sender_id = f.sender_id
GROUP BY s.sender_id, s.full_name
ORDER BY 2 DESC, 1
LIMIT 5;
```

Ці ж графіки можна побудувати й без SQL: New → Question → Postal DWH → схема `analytics` → `fct_shippings`,
Summarize → Count of rows, Group by → `shipping_date` by month → Visualize → Line. Для топ-5 — Join data з `dim_senders`,
Group by → `full_name`, Sort за кількістю за спаданням, Row limit 5 → Bar.

### Документація dbt і Data Lineage (Data Governance)

Описи вітрин і їхніх колонок задано в `postal_dbt/models/marts/schema.yml`, описи джерел — у
`models/staging/src_postal.yml`. dbt будує з цих файлів і коду моделей документацію та граф Data Lineage:
зв'язки між моделями dbt бере з функцій `ref()` і `source()`.

```bash
cd postal_dbt
dbt docs generate            # manifest.json, catalog.json і index.html у папці target/
dbt docs serve --port 8081   # http://localhost:8081 → кнопка графа праворуч унизу (View Lineage Graph)
```

Порт 8081 — бо 8080 уже зайнятий Airflow. Команда `dbt docs generate --static` створює один файл
`target/static_index.html`, який відкривається в браузері без сервера.

## Запуск

Потрібні Python 3.10–3.14 (новіші версії dbt Core поки не підтримує), Git і запущений Docker Desktop.
Перший запуск з нуля триває 30–60 хвилин: більшість часу займає завантаження образів Docker.

**1. Клонування та віртуальне середовище**

```bash
git clone https://github.com/<ваш-логін>/modern-data-stack-postal.git
cd modern-data-stack-postal
python -m venv venv
# Windows:       venv\Scripts\activate
# macOS / Linux: source venv/bin/activate
pip install -r requirements.txt
```

**2. Запуск сховища (PostgreSQL у Docker)**

```bash
docker compose up -d dwh_postgres   # у старих версіях: docker-compose up -d dwh_postgres
docker ps                           # контейнер postal_dwh_postgres має бути у стані healthy
```

**3. ЛР №1: генерація даних і завантаження в DWH**

```bash
python data_generator.py
python load_to_dwh.py
```

Приклад виводу:

```
Перевірка кількості рядків у DWH:
  raw.senders: 840
  raw.parcels: 4000
  raw.post_offices: 64
  raw.shippings: 3800
  raw.status_updates: 14383
Дані успішно завантажені у схему 'raw'!
```

**4. ЛР №2: трансформації в dbt**

```bash
cd postal_dbt
# Windows (PowerShell): $env:DBT_PROFILES_DIR="."
# Windows (CMD):        set DBT_PROFILES_DIR=.
# macOS / Linux:        export DBT_PROFILES_DIR=.
dbt debug    # усі перевірки мають бути OK
dbt run      # 5 представлень stg_* і 6 таблиць dim_* / fct_* у схемі analytics
dbt test     # PASS=45 WARN=3 ERROR=0
cd ..
```

**5. ЛР №3: Airflow у Docker**

```bash
# лише Linux: щоб контейнер міг писати в папку проєкту
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d --build airflow   # перший раз — 10–15 хвилин
```

Відкрийте http://localhost:8080 (без пароля) → DAG `postal_elt_pipeline` → увімкніть перемикач → Trigger.
Відкрийте запуск і натисніть клавішу G (або кнопку Graph) — усі три таски мають стати зеленими (success).
Якщо таск червоний: натисніть на нього → Logs. Те саме з командного рядка:

```bash
docker exec postal_airflow airflow dags unpause postal_elt_pipeline
docker exec postal_airflow airflow dags trigger postal_elt_pipeline
docker exec postal_airflow airflow dags list-runs postal_elt_pipeline
```

Без Docker (як у методичці; лише macOS / Linux) Airflow ставлять в окреме віртуальне середовище з файлом обмежень
(у назві файлу вкажіть свою версію Python):

```bash
python -m venv airflow-venv && source airflow-venv/bin/activate
pip install "apache-airflow==3.4.0" -r airflow/requirements-airflow.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"
export AIRFLOW_HOME=$(pwd)/airflow
export DBT_BIN=$(pwd)/venv/bin/dbt   # dbt з основного віртуального середовища проєкту
airflow standalone                   # логін admin, пароль — у виводі й у airflow/simple_auth_manager_passwords.json.generated
```

**6. ЛР №4: Metabase і Data Lineage**

```bash
docker compose up -d metabase                                   # 1–2 хвилини на запуск
python tools/setup_metabase.py --base-url http://localhost:3000  # адміністратор, сховище, графіки, дашборд
cd postal_dbt && dbt docs generate --static && cd ..            # документація: postal_dbt/target/static_index.html
```

Metabase: http://localhost:3000, логін `admin@example.com`, пароль `PostalDwh2026`. Налаштувати все можна
й вручну за таблицею з розділу «ЛР №4».

**7. Скріншоти для README**

```bash
pip install playwright
python tools/screenshots.py metabase --state metabase_state.json --card trend --out images/metabase_shipments_trend.png --channel chrome
python tools/screenshots.py metabase --state metabase_state.json --card top5  --out images/metabase_top5_senders.png --channel chrome
python tools/screenshots.py lineage  --docs postal_dbt/target/static_index.html --out images/dbt_lineage_graph.png --channel chrome
python tools/screenshots.py airflow  --url http://localhost:8080/dags/postal_elt_pipeline/runs/<run_id> --out images/airflow_dag_graph.png --channel chrome
```

Потім замініть текст-заглушку між маркерами `<!-- img:...:start -->` і `<!-- img:...:end -->` у README на посилання
на зображення, наприклад `![Динаміка відправлень](images/metabase_shipments_trend.png)`.

**8. Перевірка сирого шару**

```bash
# macOS / Linux / WSL
docker exec -i postal_dwh_postgres psql -U admin -d postal_dwh < sql/checks.sql
# Windows PowerShell
Get-Content sql/checks.sql | docker exec -i postal_dwh_postgres psql -U admin -d postal_dwh
```

Підключення з DBeaver або pgAdmin: host `localhost`, port `5432`, database `postal_dwh`, user `admin`, password `adminpassword`.

## Ідемпотентність і безпека

- `load_to_dwh.py` перезавантажує всі таблиці raw-шару в одній транзакції. Якщо структура таблиці не змінилася,
  її очищує `TRUNCATE` і заповнює заново, тож представлення dbt, які на неї посилаються, не ламаються.
- `dbt run` щоразу перебудовує моделі безпечно: створює нову версію з тимчасовою назвою (`…__dbt_tmp`),
  перейменовує стару на `…__dbt_backup`, нову — на основну назву, а резервну видаляє.
- Запуски DAG-а не накладаються (`max_active_runs=1`), а повторний запуск дає той самий результат: завантаження
  повне, моделі перебудовуються.
- `tools/setup_metabase.py` перед створенням шукає наявні сховище, графіки й дашборд, тож не дублює їх.
- `profiles.yml` не містить справжніх секретів: хост, порт, користувач і пароль беруться зі змінних середовища
  (`DWH_HOST`, `DWH_PORT`, `DWH_USER`, `DWH_PASSWORD`), а значення за замовчуванням підходять лише для локальних
  контейнерів. Паролі в `docker-compose.yml` і README — тільки для навчального стенда на своєму комп'ютері.
- У `.gitignore` додано службові файли dbt (`target/`, `logs/`), Airflow (`airflow.cfg`, `airflow.db`, `logs/`,
  `webserver_config.py`) і файл сесії Metabase `metabase_state.json`.

## Можливі проблеми

- **Порт зайнятий** (5432, 8080 або 3000). Задайте інший порт змінною `DWH_PORT`, `AIRFLOW_PORT` або `METABASE_PORT`
  перед `docker compose up`, а для PostgreSQL — ще й `DWH_URL`:
  `export DWH_PORT=5433 DWH_URL=postgresql+psycopg2://admin:adminpassword@localhost:5433/postal_dwh`
  (PowerShell: `$env:DWH_PORT="5433"; $env:DWH_URL="postgresql+psycopg2://admin:adminpassword@localhost:5433/postal_dwh"`).
- **`No module named 'psycopg'`** — у рядку підключення має бути `postgresql+psycopg2://`:
  у SQLAlchemy 2.1 адреса `postgresql://` за замовчуванням шукає драйвер psycopg 3.
- **`dbt: command not found`** — активуйте віртуальне середовище або встановіть залежності `pip install -r requirements.txt`.
- **dbt не знаходить профіль** — перевірте, що ви в папці `postal_dbt` і задали `DBT_PROFILES_DIR=.`.
- **DAG не з'являється в Airflow** — подивіться помилки імпорту: `docker exec postal_airflow airflow dags list-import-errors`.
- **Таск Airflow червоний** — натисніть на нього → Logs; журнал контейнера: `docker logs postal_airflow`.
- **У Linux контейнер Airflow не може записати файли** — задайте `AIRFLOW_UID=$(id -u)` у файлі `.env`.
- **Metabase не підключається до сховища** — у полі Host має бути `dwh_postgres`, а не `localhost`.
- **Помилка підключення до бази** — перевірте, що Docker Desktop запущений, а контейнери працюють (`docker ps`).

## Відповідність завданням

**ЛР №1**

| Пункт завдання | Де виконано |
|---|---|
| Хід роботи: репозиторій, venv, `requirements.txt`, DWH у Docker, генерація, завантаження, `.gitignore`, README | увесь репозиторій |
| Таблиця з коментарем, у якій ≈20 % коментарів — NULL (у прикладі — `reviews`) | для варіанта 24 це факт `status_updates`, поле `comment` |
| Завантаження таблиці в схему `raw` | `load_to_dwh.py` |

**ЛР №2** (у прикладі методички — інтернет-магазин; для варіанта 24 — поштова служба)

| Пункт завдання | Де виконано |
|---|---|
| Хід роботи: dbt-проєкт, `profiles.yml`, джерела, staging, вітрини, `dbt run` | `postal_dbt/` |
| `stg_products` з очищенням цін (ціна не менша за 0) | `stg_parcels`: оголошена вартість, макрос `non_negative_amount` |
| Вимір `dim_products` | `dim_parcels` (а також `dim_senders`, `dim_post_offices`, `dim_dates`) |
| `fct_orders` з приєднанням товарів і колонкою `total_amount` | `fct_shippings`: приєднано `stg_parcels`, `total_amount = shipping_cost + 0,5 % × declared_value` |
| `ecommerce_dbt/target/` у `.gitignore`, опис dbt-проєкту в README | `.gitignore`, розділ «ЛР №2» |

**ЛР №3**

| Пункт завдання | Де виконано |
|---|---|
| Встановлення Airflow, `AIRFLOW_HOME`, `airflow standalone`, Web UI | сервіс `airflow` у Docker (режим `standalone`), http://localhost:8080; локальний варіант — розділ «Запуск» |
| Папка `airflow/dags`, `data_generator.py` у `airflow/dags/scripts/` | `airflow/dags/scripts/` |
| DAG `ecommerce_pipeline.py` з PythonOperator і BashOperator | `airflow/dags/postal_pipeline.py`, DAG `postal_elt_pipeline` |
| Тести `unique` і `not_null` для `user_id` у `stg_users` (`models/staging/schema.yml`) | `schema.yml`: `sender_id` у `stg_senders` |
| Третій таск `dbt_test_task` (BashOperator, `dbt test`) | `dbt_test_data_quality` |
| Залежності `extract_load_task >> dbt_run_task >> dbt_test_task` | так само в DAG-у |
| `.gitignore` для `airflow.cfg`, `airflow.db`, `logs/`, `webserver_config.py` | `.gitignore` |
| Скріншот успішного виконання графа в README | «Результати проєкту» → «Конвеєр в Airflow» |

**ЛР №4**

| Пункт завдання | Де виконано |
|---|---|
| Сервіс `metabase` у `docker-compose.yml`, підключення до DWH (Host `dwh_postgres`) | `docker-compose.yml`, `tools/setup_metabase.py`, розділ «ЛР №4» |
| Графік «Динаміка замовлень» (Line, Count за датою) | «Динаміка відправлень»: `fct_shippings` за місяцями |
| Другий графік: Join `fct_orders` і `dim_users`, «Топ-5 користувачів» (Bar) | «Топ-5 відправників»: Join `fct_shippings` і `dim_senders` |
| Описи вітрин у `models/marts/schema.yml`, `dbt docs generate` / `dbt docs serve` | `postal_dbt/models/marts/schema.yml` |
| Граф Data Lineage: sources → staging → marts | «Результати проєкту» → «Data Lineage у dbt» |
| Скріншоти в `images/`, розділ «Результати проєкту», технології | `images/`, початок README |

## Наступні кроки

- запускати `dbt build` і перевірку DAG-ів у GitHub Actions при кожному коміті;
- зберігати метадані Airflow і Metabase в окремій PostgreSQL замість SQLite/H2;
- надсилати сповіщення в разі збою конвеєра.
