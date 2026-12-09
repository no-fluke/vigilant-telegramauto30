"""
keepalive.py — Self-ping system.

Sends an HTTP GET to the server's own URL every PING_INTERVAL seconds
(default 30) so free hosts (Render, Koyeb, Heroku, etc.) don't put the
service to sleep for inactivity.

Env vars (all optional):
  SELF_PING_URL       Public URL to ping, e.g. https://my-bot.onrender.com
                      Falls back to RENDER_EXTERNAL_URL, then
                      https://<HEROKU_APP_NAME>.herokuapp.com, then
                      http://127.0.0.1:$PORT
  PING_INTERVAL       Seconds between pings (default 30)
  SELF_PING_ENABLED   Set to "0"/"false" to turn it off
"""
import os
import time
import threading

import requests

PING_INTERVAL = int(os.environ.get("PING_INTERVAL", "30"))


def _resolve_url() -> str:
    url = os.environ.get("SELF_PING_URL") or os.environ.get("RENDER_EXTERNAL_URL")
    if not url and os.environ.get("HEROKU_APP_NAME"):
        url = f"https://{os.environ['HEROKU_APP_NAME']}.herokuapp.com"
    if not url:
        url = f"http://127.0.0.1:{os.environ.get('PORT', '8080')}"
    url = url.rstrip("/")
    return url + "/health"


def _ping_loop(url: str, interval: int):
    while True:
        try:
            r = requests.get(url, timeout=15)
            print(f"[KeepAlive] ping {url} -> {r.status_code}")
        except Exception as e:
            print(f"[KeepAlive] ping failed: {e}")
        time.sleep(interval)


def start_keepalive():
    """Start the self-ping in a daemon thread (safe to call once at startup)."""
    if os.environ.get("SELF_PING_ENABLED", "1").lower() in ("0", "false", "no"):
        print("[KeepAlive] disabled")
        return
    url = _resolve_url()
    threading.Thread(
        target=_ping_loop, args=(url, PING_INTERVAL),
        daemon=True, name="keepalive",
    ).start()
    print(f"[KeepAlive] started: {url} every {PING_INTERVAL}s")
