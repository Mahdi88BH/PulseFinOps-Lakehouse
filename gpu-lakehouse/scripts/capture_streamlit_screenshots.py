"""Capture one PNG per Streamlit page (Phase 9 and Phase 12 ML).

Optional: requires Playwright on the host/one-shot container.

    pip install playwright && playwright install chromium
    python scripts/capture_streamlit_screenshots.py

Environment:
    STREAMLIT_URL   default http://localhost:8501
    SCREENSHOT_DIR  default exports/dashboard_snapshots/streamlit
"""
import os
import sys
from pathlib import Path

PAGES = [
    ("home", "/"),
    ("finops", "/FinOps"),
    ("scheduling", "/Scheduling"),
    ("pool_supply_demand", "/Pool_Supply_Demand"),
    ("eligibility", "/Eligibility"),
    ("ml_predict", "/ML_Predict"),
    ("superset_embedded", "/Superset_Embedded"),
]


def main() -> int:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        print(
            "Playwright is not installed. Install it with:\n"
            "  pip install playwright && playwright install chromium\n"
            "or screenshot the pages manually into "
            "exports/dashboard_snapshots/streamlit/.",
            file=sys.stderr,
        )
        return 2

    base = os.getenv("STREAMLIT_URL", "http://localhost:8501").rstrip("/")
    out = Path(
        os.getenv(
            "SCREENSHOT_DIR", "exports/dashboard_snapshots/streamlit"
        )
    )
    out.mkdir(parents=True, exist_ok=True)

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1600, "height": 1200})
        for name, path in PAGES:
            url = f"{base}{path}"
            page.goto(url, wait_until="networkidle", timeout=120_000)
            page.wait_for_timeout(3_000)
            target = out / f"{name}.png"
            page.screenshot(path=str(target), full_page=True)
            print(f"saved {target}")
        browser.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
