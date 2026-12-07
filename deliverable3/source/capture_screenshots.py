"""Full-window dashboard screenshots (sidebar included) -> <out>/. Needs playwright (uses the installed Google Chrome)."""
import sys
import time

from playwright.sync_api import sync_playwright

out = sys.argv[1]


def settle(pg, seconds=5):
    time.sleep(seconds)


with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    pg = b.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=1.5)

    # Live tab, replay source (default): pipeline panel in the sidebar + status bar + KPIs
    pg.goto("http://localhost:8501/")
    pg.wait_for_selector("text=Latest window per symbol", timeout=90000)
    settle(pg, 8)
    pg.screenshot(path=f"{out}/live_replay.png")

    # Live tab, delayed Yahoo source
    pg.goto("http://localhost:8501/?source=live")
    pg.wait_for_selector("text=Latest window per symbol", timeout=90000)
    settle(pg, 8)
    pg.screenshot(path=f"{out}/live_yahoo.png")
    pg.mouse.move(1000, 600)
    pg.mouse.wheel(0, 950)
    settle(pg, 4)
    pg.screenshot(path=f"{out}/live_yahoo_charts.png")
    pg.mouse.wheel(0, -5000)
    settle(pg, 1)

    # History tab and its sub-tabs
    pg.get_by_role("tab", name="History").click()
    settle(pg, 8)
    pg.screenshot(path=f"{out}/history_performance.png")
    for name, fn in [("Risk over time", "history_risk_over_time"), ("Correlation", "history_correlation"),
                     ("Risk table", "history_risk_table")]:
        pg.get_by_role("tab", name=name).click()
        settle(pg, 5)
        pg.screenshot(path=f"{out}/{fn}.png")

    # Company financials (SEC EDGAR)
    pg.mouse.wheel(0, -5000)
    pg.get_by_role("tab", name="Company financials").click()
    settle(pg, 8)
    pg.screenshot(path=f"{out}/company_financials.png")
    pg.mouse.move(1000, 600)
    pg.mouse.wheel(0, 800)
    settle(pg, 4)
    pg.screenshot(path=f"{out}/company_charts.png")
    b.close()
print("ok")
