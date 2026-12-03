"""
ЛР №1. Генератор імітаційних OLTP-даних. Варіант 24 «Поштова служба».

Створює 5 пов'язаних таблиць і зберігає їх у Data Lake (папка data_lake/) у форматі Parquet:
    виміри: raw_senders, raw_parcels, raw_post_offices
    факти:  raw_shippings, raw_status_updates

Навмисні проблеми якості даних (їх очищатимемо в ЛР №2):
    * 10 % відправників без email (NULL);
    * 5 % повних дублікатів відправників;
    * 5 % посилок без оголошеної вартості (NULL);
    * 1 % посилок з від'ємною оголошеною вартістю (помилка введення);
    * ~20 % змін статусу без коментаря (NULL).
"""
import os
import random
from datetime import datetime, timedelta

import pandas as pd
from faker import Faker

SEED = 42
fake = Faker("uk_UA")
Faker.seed(SEED)
random.seed(SEED)

# Папка Data Lake: за замовчуванням data_lake/ поруч зі скриптом;
# у конвеєрі ЛР №3 її задає змінна середовища DATA_LAKE_DIR
DATA_LAKE = os.getenv("DATA_LAKE_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "data_lake")
N_SENDERS = 800
N_PARCELS = 4000
N_SHIPPINGS = 3800  # частину посилок оформлено, але ще не відправлено
NOW = datetime.now().replace(microsecond=0)

# Місто, область, вага (частка відправників), кількість відділень, поштоматів, чи є сортувальний центр
CITIES = [
    ("Київ", "м. Київ", 25, 8, 4, True),
    ("Львів", "Львівська", 12, 6, 3, True),
    ("Одеса", "Одеська", 10, 5, 2, True),
    ("Дніпро", "Дніпропетровська", 10, 5, 2, True),
    ("Харків", "Харківська", 9, 5, 2, False),
    ("Вінниця", "Вінницька", 6, 3, 1, False),
    ("Запоріжжя", "Запорізька", 6, 3, 1, False),
    ("Івано-Франківськ", "Івано-Франківська", 4, 3, 1, False),
    ("Тернопіль", "Тернопільська", 4, 2, 1, False),
    ("Полтава", "Полтавська", 4, 2, 1, False),
]
LOCKER_MAX_KG = 30  # у поштомат не поміщаються посилки важчі за 30 кг
# Слова для коментарів операторів (fake.sentence складає з них випадкові речення)
COMMENT_WORDS = [
    "посилка", "відділення", "кур'єр", "доставка", "отримувач", "відправник", "термін", "затримка",
    "пакування", "сортування", "маршрут", "оплата", "повідомлення", "склад", "вантаж", "адреса",
    "дзвінок", "зберігання", "огляд", "накладна", "вага", "наклейка", "коробка", "черга",
    "перевірено", "передано", "прийнято", "очікує", "терміново", "обережно",
]

# Тип посилки: (частка, діапазон ваги кг, діапазон оголошеної вартості грн, можливий вміст)
PARCEL_TYPES = {
    "documents": (15, (0.05, 0.5), (50, 500), ["Документи"]),
    "small_packet": (20, (0.1, 2.0), (100, 3000), ["Книги", "Косметика", "Аксесуари", "Одяг"]),
    "parcel": (55, (0.5, 30.0), (200, 30000),
               ["Одяг", "Взуття", "Електроніка", "Іграшки", "Побутові товари", "Запчастини", "Продукти"]),
    "cargo": (10, (30.0, 150.0), (1000, 80000), ["Меблі", "Побутова техніка", "Будматеріали", "Запчастини"]),
}


def hours(a, b):
    """Випадковий інтервал часу від a до b годин."""
    return timedelta(hours=random.uniform(a, b))


# ==========================================
# 1. ТАБЛИЦІ ВИМІРІВ (DIMENSIONS)
# ==========================================
def generate_post_offices():
    print("Генерація відділень...")
    rows = []
    for city, region, _, n_branches, n_lockers, has_hub in CITIES:
        offices = [("branch", f"{city}, відділення №{k}", 1000) for k in range(1, n_branches + 1)]
        offices += [("parcel_locker", f"{city}, поштомат №{random.randint(1000, 9999)}", LOCKER_MAX_KG)
                    for _ in range(n_lockers)]
        if has_hub:
            offices.append(("sorting_center", f"{city}, сортувальний центр", 5000))
        for office_type, name, max_kg in offices:
            rows.append({
                "post_office_id": len(rows) + 1,
                "office_name": name,
                "office_type": office_type,
                "city": city,
                "region": region,
                "address": fake.street_address(),
                "max_weight_kg": max_kg,
            })
    return pd.DataFrame(rows)


def generate_senders(n):
    print(f"Генерація {n} відправників (з імітацією 'брудних' даних)...")
    cities = [c[0] for c in CITIES]
    weights = [c[2] for c in CITIES]
    no_email = set(random.sample(range(1, n + 1), k=n // 10))  # рівно 10 % відправників без email
    rows = []
    for i in range(1, n + 1):
        sender_type = random.choices(["individual", "business"], weights=[85, 15])[0]
        rows.append({
            "sender_id": i,
            "full_name": fake.name() if sender_type == "individual" else fake.company(),
            "sender_type": sender_type,
            "phone": fake.phone_number(),
            "email": None if i in no_email else fake.email(),
            "city": random.choices(cities, weights=weights)[0],
            "registration_date": fake.date_between(start_date="-3y", end_date="today"),
        })
    df = pd.DataFrame(rows)
    # ~5 % повних дублікатів (у ЛР №2 їх прибере ROW_NUMBER() у dbt)
    duplicates = df.sample(frac=0.05, random_state=SEED)
    return pd.concat([df, duplicates], ignore_index=True)


def generate_parcels(n):
    print(f"Генерація {n} посилок...")
    types = list(PARCEL_TYPES)
    type_weights = [PARCEL_TYPES[t][0] for t in types]
    no_value = set(random.sample(range(1, n + 1), k=n // 20))  # рівно 5 % без оголошеної вартості
    # рівно 1 % посилок з від'ємною вартістю — помилка введення, яку очищаємо в dbt (ЛР №2)
    negative_value = set(random.sample(sorted(set(range(1, n + 1)) - no_value), k=n // 100))
    rows = []
    for i in range(1, n + 1):
        parcel_type = random.choices(types, weights=type_weights)[0]
        _, (w_min, w_max), (v_min, v_max), contents = PARCEL_TYPES[parcel_type]
        content = random.choice(contents)
        value = round(random.uniform(v_min, v_max), 2)
        fragile_chance = 0.25 if content in ("Електроніка", "Побутова техніка") else 0.08
        rows.append({
            "parcel_id": i,
            "parcel_type": parcel_type,
            "content_category": content,
            "weight_kg": round(random.uniform(w_min, w_max), 2),
            "declared_value": None if i in no_value else (-value if i in negative_value else value),
            "is_fragile": parcel_type != "documents" and random.random() < fragile_chance,
        })
    return pd.DataFrame(rows)


# ==========================================
# 2. ТАБЛИЦІ ФАКТІВ (FACTS)
# ==========================================
def pick_office(offices, city, weight_kg):
    """Відділення або поштомат у місті, що приймає посилку такої ваги."""
    suitable = offices[(offices["city"] == city)
                       & (offices["office_type"] != "sorting_center")
                       & (offices["max_weight_kg"] >= weight_kg)]
    return int(random.choice(suitable["post_office_id"].tolist()))


def generate_shippings(n, senders, parcels, offices):
    print(f"Генерація {n} відправлень...")
    sender_city = senders.drop_duplicates("sender_id").set_index("sender_id")["city"].to_dict()
    sender_ids = list(sender_city)
    city_names = [c[0] for c in CITIES]
    city_weights = [c[2] for c in CITIES]
    parcel_ids = parcels["parcel_id"].tolist()
    random.shuffle(parcel_ids)  # кожна посилка відправляється не більше одного разу
    parcel_info = parcels.set_index("parcel_id")
    rows = []
    for parcel_id in parcel_ids[:n]:
        sender_id = random.choice(sender_ids)
        origin_city = sender_city[sender_id]
        dest_city = origin_city if random.random() < 0.2 else random.choices(city_names, weights=city_weights)[0]
        weight = float(parcel_info.at[parcel_id, "weight_kg"])
        status = random.choices(["delivered", "in_transit", "returned", "lost"], weights=[84, 10, 5, 1])[0]
        # Відправлення «в дорозі» — останні 1–3 дні; решта — завершені, від 2 тижнів до року тому
        if status == "in_transit":
            shipping_date = NOW - hours(24, 72)
        else:
            shipping_date = NOW - timedelta(days=random.uniform(14, 365))
        delivery_type = random.choices(["standard", "express"], weights=[75, 25])[0]
        # Тариф доставки; комісію за оголошену вартість (0,5 %) рахуємо у вітрині dbt (ЛР №2)
        cost = (70 if delivery_type == "standard" else 140) + 12 * weight
        rows.append({
            "shipping_id": fake.uuid4(),
            "parcel_id": int(parcel_id),
            "sender_id": sender_id,
            "origin_office_id": pick_office(offices, origin_city, weight),
            "destination_office_id": pick_office(offices, dest_city, weight),
            "shipping_date": shipping_date.replace(microsecond=0),
            "delivery_type": delivery_type,
            "payment_method": random.choices(["cash", "card", "online"], weights=[35, 40, 25])[0],
            "shipping_cost": round(cost, 2),
            "current_status": status,
        })
    return pd.DataFrame(rows)


def generate_status_updates(shippings, offices):
    print("Генерація змін статусів...")
    hubs = offices.loc[offices["office_type"] == "sorting_center", "post_office_id"].tolist()
    rows = []

    def add(shipping_id, office_id, status, ts):
        rows.append({
            "update_id": fake.uuid4(),
            "shipping_id": shipping_id,
            "post_office_id": int(office_id),
            "status": status,
            "status_time": ts.replace(microsecond=0),
            # ~20 % змін статусу без коментаря
            "comment": fake.sentence(nb_words=6, ext_word_list=COMMENT_WORDS) if random.random() > 0.2 else None,
        })

    for s in shippings.itertuples(index=False):
        express = s.delivery_type == "express"
        t = s.shipping_date
        add(s.shipping_id, s.origin_office_id, "accepted", t)
        t += hours(2, 20)
        hub = random.choice(hubs)
        add(s.shipping_id, hub, "in_transit", t)
        if s.current_status == "in_transit":
            continue
        if s.current_status == "lost":
            add(s.shipping_id, hub, "lost", t + hours(72, 240))
            continue
        t += hours(6, 24) if express else hours(10, 60)
        add(s.shipping_id, s.destination_office_id, "arrived", t)
        if s.current_status == "delivered":
            add(s.shipping_id, s.destination_office_id, "delivered", t + hours(1, 96))
        else:  # returned: отримувач не забрав посилку за 5–7 днів зберігання
            add(s.shipping_id, s.destination_office_id, "returned", t + hours(120, 168))
    return pd.DataFrame(rows)


# ==========================================
# 3. ОРКЕСТРАЦІЯ ГЕНЕРАЦІЇ ТА ЗБЕРЕЖЕННЯ
# ==========================================
def main():
    print("Починаємо генерацію даних (варіант 24 «Поштова служба»)...")
    os.makedirs(DATA_LAKE, exist_ok=True)

    df_post_offices = generate_post_offices()
    df_senders = generate_senders(N_SENDERS)
    df_parcels = generate_parcels(N_PARCELS)
    df_shippings = generate_shippings(N_SHIPPINGS, df_senders, df_parcels, df_post_offices)
    df_status_updates = generate_status_updates(df_shippings, df_post_offices)

    tables = {
        "senders": df_senders,
        "parcels": df_parcels,
        "post_offices": df_post_offices,
        "shippings": df_shippings,
        "status_updates": df_status_updates,
    }
    print("Збереження файлів у форматі Parquet...")
    for name, df in tables.items():
        path = os.path.join(DATA_LAKE, f"raw_{name}.parquet")
        df.to_parquet(path, index=False)
        print(f"  {path}: {len(df)} рядків")

    print("Перевірка 'брудних' даних:")
    print(f"  email = NULL:            {df_senders['email'].isna().mean():.1%}")
    print(f"  дублікати відправників:  {df_senders.duplicated().sum()}")
    print(f"  declared_value = NULL:   {df_parcels['declared_value'].isna().mean():.1%}")
    print(f"  declared_value < 0:      {(df_parcels['declared_value'] < 0).mean():.1%}")
    print(f"  comment = NULL:          {df_status_updates['comment'].isna().mean():.1%}")
    print("Генерація успішно завершена! Файли збережено у папці data_lake/")


if __name__ == "__main__":
    main()
