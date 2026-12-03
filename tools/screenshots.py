"""
Скріншоти для README (ЛР №3–4): граф DAG-а в Airflow, графіки Metabase, граф Data Lineage з документації dbt.
Використовує браузер, уже встановлений на комп'ютері (Edge або Chrome), через бібліотеку Playwright.

    pip install playwright
    python tools/screenshots.py airflow  --url http://localhost:8080/dags/postal_elt_pipeline/runs/<run_id> \
        --out images/airflow_dag_graph.png
    python tools/screenshots.py metabase --state metabase_state.json --card trend \
        --out images/metabase_shipments_trend.png
    python tools/screenshots.py lineage  --docs postal_dbt/target/static_index.html \
        --out images/dbt_lineage_graph.png

Параметр --channel вибирає браузер: msedge (за замовчуванням) або chrome.
"""
import argparse
import json
import sys
from pathlib import Path

from playwright.sync_api import TimeoutError as PlaywrightTimeout
from playwright.sync_api import sync_playwright

VIEWPORT = {"width": 1500, "height": 850}


def shoot_airflow(page, args):
    """Вкладка Graph запуску DAG-а: три зелені таски."""
    page.goto(args.url, wait_until="networkidle", timeout=60_000)
    if page.locator(".react-flow").count() == 0:
        page.keyboard.press("g")  # за замовчуванням Airflow показує Grid; клавіша G перемикає на Graph
    page.locator(".react-flow").first.wait_for(timeout=30_000)
    page.locator(".react-flow").get_by_text("dbt_test_data_quality").first.wait_for(timeout=30_000)
    page.wait_for_timeout(1_500)


def shoot_metabase(page, args):
    """Збережений графік (question) Metabase; дані для входу — у файлі стану від setup_metabase.py."""
    state = json.loads(Path(args.state).read_text(encoding="utf-8"))
    base = state["base_url"].rstrip("/")
    url = f"{base}/question/{state['cards'][args.card]}"
    page.context.add_cookies([{"name": "metabase.SESSION", "value": state["session"], "url": base}])
    page.goto(url, wait_until="domcontentloaded", timeout=90_000)
    page.wait_for_timeout(3_000)
    if "/auth/login" in page.url:  # сесія не підійшла — входимо через форму
        page.fill('input[name="username"]', state["email"])
        page.fill('input[name="password"]', state["password"])
        page.keyboard.press("Enter")
        page.wait_for_url(lambda current: "/auth/login" not in current, timeout=30_000)
        page.goto(url, wait_until="domcontentloaded", timeout=90_000)
    try:
        page.locator('[data-testid="query-visualization-root"]').first.wait_for(timeout=60_000)
    except PlaywrightTimeout:
        pass  # у разі іншої розмітки просто чекаємо довше
    page.wait_for_timeout(5_000)  # графік домальовується після завантаження даних
    if "/auth/login" in page.url:
        raise RuntimeError("не вдалося увійти в Metabase")


def shoot_lineage(page, args):
    """Граф Data Lineage з документації dbt (dbt docs generate --static)."""
    page.goto(Path(args.docs).resolve().as_uri(), wait_until="load", timeout=60_000)
    page.locator('a[title="View Lineage Graph"]').click(timeout=30_000)
    page.wait_for_timeout(3_000)  # граф розкладається з анімацією


def main() -> int:
    parser = argparse.ArgumentParser(description="Скріншоти для README (ЛР №3–4)")
    sub = parser.add_subparsers(dest="target", required=True)
    p_airflow = sub.add_parser("airflow", help="граф запуску DAG-а в Airflow")
    p_airflow.add_argument("--url", required=True, help="адреса сторінки запуску DAG-а")
    p_metabase = sub.add_parser("metabase", help="графік Metabase")
    p_metabase.add_argument("--state", required=True, help="файл стану від tools/setup_metabase.py")
    p_metabase.add_argument("--card", required=True, help="ключ графіка: trend або top5")
    p_lineage = sub.add_parser("lineage", help="граф Data Lineage з документації dbt")
    p_lineage.add_argument("--docs", required=True, help="шлях до static_index.html")
    for p in (p_airflow, p_metabase, p_lineage):
        p.add_argument("--out", required=True, help="куди зберегти PNG")
        p.add_argument("--channel", default="msedge", help="браузер: msedge або chrome")
    args = parser.parse_args()

    handlers = {"airflow": shoot_airflow, "metabase": shoot_metabase, "lineage": shoot_lineage}
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(channel=args.channel)
            try:
                page = browser.new_page(viewport=VIEWPORT)
                handlers[args.target](page, args)
                page.screenshot(path=args.out)
            finally:
                browser.close()
    except Exception as error:  # браузер не знайдено, сторінка не відкрилась тощо
        print(f"Не вдалося зробити скріншот {args.target} ({args.channel}): {error}", file=sys.stderr)
        return 1
    print(f"Скріншот збережено: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
