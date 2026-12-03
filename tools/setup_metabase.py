"""
ЛР №4. Автоматичне налаштування Metabase через REST API (працює з Metabase 0.63–0.64):

1. при першому запуску створює адміністратора, далі — входить під ним;
2. підключає сховище postal_dwh (PostgreSQL у Docker, хост dwh_postgres — ім'я сервісу з docker-compose);
3. створює два графіки (questions) і дашборд «Поштова служба — аналітика».

Скрипт можна запускати повторно: наявні об'єкти не дублюються. Ідентифікатори та сесію він записує
у файл стану (за замовчуванням metabase_state.json), з якого їх бере tools/screenshots.py.

    python tools/setup_metabase.py --base-url http://localhost:3000
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ADMIN_EMAIL = os.getenv("MB_ADMIN_EMAIL", "admin@example.com")
ADMIN_PASSWORD = os.getenv("MB_ADMIN_PASSWORD", "PostalDwh2026")  # локальний навчальний стенд

DB_NAME = "Postal DWH"
DB_DETAILS = {
    "host": os.getenv("MB_DWH_HOST", "dwh_postgres"),  # ім'я сервісу в мережі Docker, а не localhost
    "port": int(os.getenv("MB_DWH_PORT", "5432")),
    "dbname": "postal_dwh",
    "user": "admin",
    "password": "adminpassword",
    "ssl": False,
}

CARDS = {
    "trend": {
        "name": "Динаміка відправлень",
        "description": "Кількість відправлень за місяцями (analytics.fct_shippings).",
        "display": "line",
        "x": "Місяць",
        "y": "Кількість відправлень",
        "sql": (
            'SELECT date_trunc(\'month\', shipping_date)::date AS "Місяць",\n'
            '       COUNT(*) AS "Кількість відправлень"\n'
            "FROM analytics.fct_shippings\n"
            "GROUP BY 1\n"
            "ORDER BY 1"
        ),
    },
    "top5": {
        "name": "Топ-5 відправників за кількістю відправлень",
        "description": "Join факту fct_shippings з виміром dim_senders.",
        "display": "bar",
        "x": "Відправник",
        "y": "Кількість відправлень",
        "sql": (
            'SELECT s.full_name AS "Відправник",\n'
            '       COUNT(*) AS "Кількість відправлень"\n'
            "FROM analytics.fct_shippings f\n"
            "JOIN analytics.dim_senders s ON s.sender_id = f.sender_id\n"
            "GROUP BY s.sender_id, s.full_name\n"
            "ORDER BY 2 DESC, 1\n"
            "LIMIT 5"
        ),
    },
}

DASHBOARD = "Поштова служба — аналітика"


class MetabaseApi:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")
        self.session = None

    def call(self, method: str, path: str, body=None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        request = urllib.request.Request(self.base_url + path, data=data, method=method)
        request.add_header("Content-Type", "application/json")
        if self.session:
            request.add_header("X-Metabase-Session", self.session)
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                raw = response.read().decode("utf-8")
        except urllib.error.HTTPError as error:
            details = error.read().decode("utf-8", "replace")[:400]
            raise RuntimeError(f"{method} {path}: HTTP {error.code} {details}") from None
        return json.loads(raw) if raw.strip() else None


def items(response):
    """Списки API приходять або масивом, або як {"data": [...]}."""
    if isinstance(response, dict):
        return response.get("data") or []
    return response or []


def wait_until_ready(api: MetabaseApi, timeout_s: int):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            if (api.call("GET", "/api/health") or {}).get("status") == "ok":
                return
        except (RuntimeError, OSError):
            pass
        time.sleep(5)
    raise RuntimeError(f"Metabase не запустився за {timeout_s} с ({api.base_url}/api/health)")


def login(api: MetabaseApi):
    properties = api.call("GET", "/api/session/properties")
    if not properties.get("has-user-setup"):
        result = api.call("POST", "/api/setup", {
            "token": properties["setup-token"],
            "user": {"first_name": "Admin", "last_name": "Postal",
                     "email": ADMIN_EMAIL, "password": ADMIN_PASSWORD},
            "prefs": {"site_name": "Postal Analytics", "allow_tracking": False},
        })
        print(f"Створено адміністратора Metabase: {ADMIN_EMAIL}")
    else:
        result = api.call("POST", "/api/session", {"username": ADMIN_EMAIL, "password": ADMIN_PASSWORD})
        print(f"Вхід у Metabase як {ADMIN_EMAIL}")
    api.session = result["id"]


def ensure_database(api: MetabaseApi) -> int:
    for database in items(api.call("GET", "/api/database")):
        if database.get("name") == DB_NAME:
            return database["id"]
    database = api.call("POST", "/api/database", {"name": DB_NAME, "engine": "postgres", "details": DB_DETAILS})
    print(f"Підключено сховище «{DB_NAME}» (хост {DB_DETAILS['host']}, база {DB_DETAILS['dbname']})")
    return database["id"]


def ensure_cards(api: MetabaseApi, database_id: int) -> dict:
    try:
        existing = {c.get("name"): c["id"] for c in items(api.call("GET", "/api/card")) if not c.get("archived")}
    except RuntimeError:
        existing = {}
    ids = {}
    for key, card in CARDS.items():
        if card["name"] in existing:
            ids[key] = existing[card["name"]]
            continue
        created = api.call("POST", "/api/card", {
            "name": card["name"],
            "description": card["description"],
            "type": "question",
            "display": card["display"],
            "dataset_query": {"database": database_id, "type": "native", "native": {"query": card["sql"]}},
            "visualization_settings": {
                "graph.dimensions": [card["x"]],
                "graph.metrics": [card["y"]],
                "graph.x_axis.title_text": card["x"],
                "graph.y_axis.title_text": card["y"],
            },
        })
        ids[key] = created["id"]
        print(f"Створено графік «{card['name']}»")
    return ids


def ensure_dashboard(api: MetabaseApi, card_ids: dict) -> int:
    try:
        query = urllib.parse.urlencode({"models": "dashboard", "q": DASHBOARD})
        for found in items(api.call("GET", f"/api/search?{query}")):
            if found.get("model") == "dashboard" and found.get("name") == DASHBOARD and not found.get("archived"):
                return found["id"]
    except RuntimeError:
        pass
    dashboard = api.call("POST", "/api/dashboard", {
        "name": DASHBOARD,
        "description": "Аналітика відправлень поштової служби (варіант 24)",
    })
    api.call("PUT", f"/api/dashboard/{dashboard['id']}", {"dashcards": [
        {"id": -1, "card_id": card_ids["trend"], "row": 0, "col": 0, "size_x": 12, "size_y": 8},
        {"id": -2, "card_id": card_ids["top5"], "row": 0, "col": 12, "size_x": 12, "size_y": 8},
    ]})
    print(f"Створено дашборд «{DASHBOARD}»")
    return dashboard["id"]


def main() -> int:
    parser = argparse.ArgumentParser(description="Налаштування Metabase для ЛР №4")
    parser.add_argument("--base-url", default="http://localhost:3000")
    parser.add_argument("--state", default="metabase_state.json", help="куди записати ідентифікатори й сесію")
    parser.add_argument("--wait", type=int, default=600, help="скільки секунд чекати запуску Metabase")
    args = parser.parse_args()

    api = MetabaseApi(args.base_url)
    try:
        wait_until_ready(api, args.wait)
        login(api)
        database_id = ensure_database(api)
        card_ids = ensure_cards(api, database_id)
        dashboard_id = ensure_dashboard(api, card_ids)
    except (RuntimeError, OSError, KeyError, ValueError) as error:
        print(f"Помилка налаштування Metabase: {error}", file=sys.stderr)
        return 1

    state = {
        "base_url": api.base_url,
        "session": api.session,
        "email": ADMIN_EMAIL,
        "password": ADMIN_PASSWORD,
        "database_id": database_id,
        "cards": card_ids,
        "dashboard_id": dashboard_id,
    }
    with open(args.state, "w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, indent=2)
    print(f"Metabase готовий: {api.base_url}/dashboard/{dashboard_id}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
