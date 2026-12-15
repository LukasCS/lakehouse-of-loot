"""Take the README screenshots in a real browser: serve site/ on a free localhost port, open it in headless
Chrome with Playwright, and save 1280x800 PNGs of each part of the page. The terminal picture
(1-see-it-run.png) is drawn from the captured output in shots/see_it_run.txt.

    pip install -r requirements-shots.txt && python -m playwright install chromium
    python tools/browser_shots.py            # add --channel chrome to use an installed Google Chrome

Exits 1 if the page logs an error or a request fails.
"""
from __future__ import annotations

import functools
import http.server
import re
import socketserver
import sys
import threading
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from textshot import text_png  # noqa: E402

SHOTS = {  # file name: the element scrolled to the top of the window ("top" = top of the page)
    "0-report-page.png": "top",
    "2-bronze-to-silver.png": "section:has(#flow)",
    "3-bot-models.png": "section:has(#models)",
    "4-gold-receivers.png": "section:has(#receivers)",
    "5-delta-history.png": "section:has(#timetravel)",
}
TERMINAL = ("see_it_run.txt", "1-see-it-run.png", "python tools/see_it_run.py  (300 players, 3 days)")
KEEP = re.compile(r"^(PASS|FAIL|invented|\d+ of \d+)")


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):  # noqa: D401
        pass


def main() -> int:
    channel = sys.argv[sys.argv.index("--channel") + 1] if "--channel" in sys.argv else None
    out = ROOT / "shots"
    httpd = socketserver.TCPServer(("127.0.0.1", 0), functools.partial(Quiet, directory=str(ROOT / "site")))
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{httpd.server_address[1]}/"
    errors: list[str] = []
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(channel=channel, headless=True)
            page = browser.new_page(viewport={"width": 1280, "height": 800})
            page.on("console", lambda m: errors.append(m.text) if m.type == "error" else None)
            page.on("pageerror", lambda e: errors.append(str(e)))
            page.on("requestfailed", lambda r: errors.append("failed: " + r.url))
            page.goto(url, wait_until="networkidle")
            time.sleep(1)
            for name, sel in SHOTS.items():
                if sel == "top":
                    page.evaluate("window.scrollTo(0, 0)")
                else:
                    page.eval_on_selector(sel, "e => { e.scrollIntoView({block: 'start'}); window.scrollBy(0, -12); }")
                time.sleep(0.4)
                page.screenshot(path=str(out / name))
                print("wrote", out / name)
            browser.close()
    finally:
        httpd.shutdown()
    src, dest, title = TERMINAL
    lines = [x for x in (out / src).read_text(encoding="utf-8").splitlines() if KEEP.match(x) or not x.strip()]
    text_png("\n".join(lines).strip() + "\n", str(out / dest), title)
    print("wrote", out / dest)
    print("page errors:", errors or "none")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
