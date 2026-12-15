import base64
import csv
import io
import os
import time
import requests
import struct
import zlib
import tempfile
import openpyxl
import yfinance as yf
import json
import urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from flask import Flask, render_template, jsonify, request, send_file, Response

from watchlist import FALLBACK_SYMBOLS
from watchlist import ALERT_WATCHLIST
from news_alerts import get_all_new_updates_messages
from nse_alerts import build_news_and_filings_alert
from logger_config import get_logger, LOG_BUFFER

os.makedirs("/tmp/py-yfinance", exist_ok=True)
yf.set_tz_cache_location("/tmp/py-yfinance")
logger = get_logger(__name__)
app = Flask(__name__)

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/csv,application/json,text/plain,*/*",
    "Referer": "https://nseindia.com",
})

ALL_SYMBOLS = []
SYM_TIME = 0
PRICE_CACHE = {}

EXCLUDED_SERIES = {"ST", "BE", "SM", "RR", "BZ", "IT", "GC"}
EXCLUDED_SUFFIXES = ("-ST", "-BE", "-SM", "-RR", "-BZ")


def get_all_nse_symbols():
    global ALL_SYMBOLS, SYM_TIME
    if ALL_SYMBOLS and time.time() - SYM_TIME < 86400:
        return ALL_SYMBOLS

    # Only fetch Mainboard Equities CSV (do NOT fetch SME_EQUITY_L.csv)
    url = "https://nsearchives." + "nseindia.com" + "/content/equities/EQUITY_L.csv"
    try:
        r = SESSION.get(url, timeout=8)
        if r.status_code == 200 and "SYMBOL" in r.text[:200]:
            reader = csv.DictReader(io.StringIO(r.text))
            syms = []
            for row in reader:
                sym = (row.get("SYMBOL") or "").strip().upper()
                ser = (row.get(" SERIES") or row.get("SERIES") or "").strip().upper()

                # Keep ONLY regular EQ stocks; block ST, BE, SM, RR
                if (
                    sym
                    and ser == "EQ"
                    and ser not in EXCLUDED_SERIES
                    and not sym.endswith(EXCLUDED_SUFFIXES)
                ):
                    syms.append(sym)

            if len(syms) > 100:
                ALL_SYMBOLS = sorted(list(set(syms)))
                SYM_TIME = time.time()
                return ALL_SYMBOLS
    except Exception:
        pass

    # Filter fallback list too just in case
    clean_fallback = [
        s.strip().upper()
        for s in FALLBACK_SYMBOLS
        if not s.strip().upper().endswith(EXCLUDED_SUFFIXES)
    ]
    return ALL_SYMBOLS or sorted(list(set(clean_fallback)))


@app.route("/")
def index():
    logger.info("Home page (index.html) loaded")
    return render_template("index.html")


@app.route("/api/logs")
def api_logs():
    return jsonify({"logs": list(reversed(LOG_BUFFER))})


@app.route("/api/symbols")
def api_symbols():
    return jsonify(get_all_nse_symbols())


@app.route("/api/prices", methods=["POST"])
def api_prices():
    symbols = [
        s.strip().upper().replace(".NS", "")
        for s in (request.json or {}).get("symbols", [])
        if s.strip()
    ]
    if not symbols:
        return jsonify([])

    now = time.time()
    results_map = {}
    to_fetch = []

    for sym in symbols:
        if sym in PRICE_CACHE and now - PRICE_CACHE[sym]["t"] < 20:
            results_map[sym] = PRICE_CACHE[sym]["d"]
        else:
            to_fetch.append(sym)

    if to_fetch:
        tickers = [f"{s}.NS" for s in to_fetch]
        try:
            # 5m intraday candles over 5d ensures latest session price & exact previous close
            df = yf.download(
                tickers,
                period="5d",
                interval="5m",
                group_by="ticker",
                threads=True,
                progress=False,
            )
            for sym in to_fetch:
                ticker = f"{sym}.NS"
                try:
                    sub = df[ticker] if len(to_fetch) > 1 else df
                    sub = sub.dropna(subset=["Close"])
                    if sub.empty:
                        raise ValueError("Empty data")

                    if sub.index.tz is None:
                        sub.index = sub.index.tz_localize("UTC").tz_convert("Asia/Kolkata")
                    else:
                        sub.index = sub.index.tz_convert("Asia/Kolkata")

                    dates = sorted(list(set(sub.index.date)))
                    latest_day = sub[sub.index.date == dates[-1]]

                    price = float(latest_day["Close"].iloc[-1])
                    day_high = float(latest_day["High"].max())
                    day_low = float(latest_day["Low"].min())

                    if len(dates) >= 2:
                        prev_day = sub[sub.index.date == dates[-2]]
                        prev = float(prev_day["Close"].iloc[-1])
                    else:
                        prev = price

                    chg = round(price - prev, 2)
                    pct = round((chg / prev) * 100, 2) if prev else 0.0

                    row = {
                        "symbol": sym,
                        "price": round(price, 2),
                        "change": chg,
                        "pct": pct,
                        "day_high": round(day_high, 2),
                        "day_low": round(day_low, 2),
                        "from_high": round(day_high - price, 2),
                        "from_low": round(price - day_low, 2),
                    }
                    PRICE_CACHE[sym] = {"t": now, "d": row}
                    results_map[sym] = row
                    continue
                except Exception:
                    pass
                results_map[sym] = {
                    "symbol": sym,
                    "price": "N/A",
                    "change": 0,
                    "pct": 0,
                    "day_high": 0,
                    "day_low": 0,
                    "from_high": 0,
                    "from_low": 0,
                }
        except Exception:
            for sym in to_fetch:
                results_map[sym] = {
                    "symbol": sym,
                    "price": "N/A",
                    "change": 0,
                    "pct": 0,
                    "day_high": 0,
                    "day_low": 0,
                    "from_high": 0,
                    "from_low": 0,
                }

    return jsonify([results_map[s] for s in symbols])


@app.route("/api/export", methods=["POST"])
def api_export():
    payload = request.get_json(silent=True) or {}
    rows = payload.get("stocks", [])

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "NSE Screener"
    ws.append(["Symbol", "Live Price (INR)", "Value Diff", "Change (%)", "Day High", "Day Low"])

    for item in rows:
        ws.append([
            item.get("symbol", ""),
            item.get("price", ""),
            item.get("change", ""),
            item.get("pct_change", ""),
            item.get("high", ""),
            item.get("low", ""),
        ])

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)

    return send_file(
        buf,
        as_attachment=True,
        download_name="NSE_Live_Screener.xlsx",
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


def make_png(size):
    # Generates a solid #0f172a dark-slate PNG with a #38bdf8 sky-blue inner square
    bg = b"\x0f\x17\x2a\xff"
    fg = b"\x38\xbd\xf8\xff"
    margin = size // 4
    rows = []
    for y in range(size):
        row = bytearray(b"\x00")
        for x in range(size):
            if margin <= x < size - margin and margin <= y < size - margin:
                row.extend(fg)
            else:
                row.extend(bg)
        rows.append(bytes(row))
    raw = b"".join(rows)

    def chunk(tag, data):
        return struct.pack("!I", len(data)) + tag + data + struct.pack("!I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    ihdr = struct.pack("!IIBBBBB", size, size, 8, 6, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b"")


@app.route("/icon-192.png")
def icon_192():
    return Response(make_png(192), mimetype="image/png")


@app.route("/icon-512.png")
def icon_512():
    return Response(make_png(512), mimetype="image/png")


@app.route("/manifest.json")
def manifest():
    return jsonify({
        "id": "/",
        "name": "NSE Live Watchlist",
        "short_name": "NSE Watchlist",
        "description": "Real-time NSE & BSE stock watchlist and portfolio tracker",
        "start_url": "/",
        "display": "standalone",
        "background_color": "#0f172a",
        "theme_color": "#0f172a",
        "orientation": "portrait",
        "icons": [
            {
                "src": "/icon-192.png",
                "sizes": "192x192",
                "type": "image/png",
                "purpose": "any"
            },
            {
                "src": "/icon-512.png",
                "sizes": "512x512",
                "type": "image/png",
                "purpose": "any maskable"
            }
        ]
    })


# ==========================================
# LIFETIME FREE TELEGRAM BOT CONFIGURATION
# ==========================================
TG_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")
TG_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "YOUR_CHAT_ID_HERE")

MIN_ALERT_PCT = 5.0
MAX_ALERT_PCT = 7.0
ALERTED_TODAY = {}
BAD_SYMBOLS = set()


def send_telegram_alert(message):
    try:
        url = f"https://telegram.org{TG_BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": TG_CHAT_ID,
            "text": message[:4096],  # Telegram max message length is 4096 chars
            "disable_web_page_preview": True,
        }
        res = requests.post(url, data=payload, timeout=12)
        return res.json()
    except Exception as e:
        logger.error(f"Telegram alert failed: {e}")
        return {"ok": False, "error": str(e)}


# Alias so any existing calls continue to work seamlessly
send_whatsapp_alert = send_telegram_alert


@app.route("/api/test-tg", methods=["GET"])
@app.route("/api/test-wa", methods=["GET"])
def api_test_tg():
    reply = send_telegram_alert("✅ Test Alert: Python + Vercel + Telegram Bot connected!")
    return jsonify({"status": "ok", "telegram_reply": reply})


BATCH_INDEX = 0
BATCH_SIZE = 100


@app.route("/api/check-alerts", methods=["GET"])
def api_check_alerts():
    try:
        today_str = time.strftime("%Y-%m-%d")
        all_syms = [
            s.strip().upper()
            for s in ALERT_WATCHLIST
            if not s.strip().upper().endswith(("-ST", "-BE", "-SM", "-RR", "-BZ"))
        ]

        # Advances to the next 100-stock batch every minute (11 batches = 11 mins full cycle)
        total_batches = (len(all_syms) + BATCH_SIZE - 1) // BATCH_SIZE
        current_batch = int(time.time() // 60) % total_batches
        start = current_batch * BATCH_SIZE
        symbols = all_syms[start : start + BATCH_SIZE]

        tickers = [f"{s}.NS" for s in symbols]
        triggered = []
        alert_lines = []

        df = yf.download(
            tickers,
            period="5d",
            interval="5m",
            group_by="ticker",
            threads=True,
            progress=False,
        )

        for sym in symbols:
            alert_key = f"{sym}_{today_str}"
            if alert_key in ALERTED_TODAY:
                continue

            ticker = f"{sym}.NS"
            try:
                sub = df[ticker] if len(symbols) > 1 else df
                sub = sub.dropna(subset=["Close"])
                if sub.empty:
                    continue

                if sub.index.tz is None:
                    sub.index = sub.index.tz_localize("UTC").tz_convert("Asia/Kolkata")
                else:
                    sub.index = sub.index.tz_convert("Asia/Kolkata")

                dates = sorted(list(set(sub.index.date)))
                if len(dates) < 2:
                    continue

                latest_day = sub[sub.index.date == dates[-1]]
                prev_day = sub[sub.index.date == dates[-2]]

                price = float(latest_day["Close"].iloc[-1])
                prev = float(prev_day["Close"].iloc[-1])
                pct = round(((price - prev) / prev) * 100, 2) if prev else 0.0

                if MIN_ALERT_PCT <= pct <= MAX_ALERT_PCT:
                    ALERTED_TODAY[alert_key] = True
                    triggered.append({"symbol": sym, "pct": pct, "price": round(price, 2)})
                    alert_lines.append(f"• {sym}: +{pct}% (₹{round(price, 2)})")
            except Exception:
                continue

        if alert_lines:
            msg = "🚨 NSE 5%–7% Gain Alerts:\n" + "\n".join(alert_lines)
            send_telegram_alert(msg)

        return jsonify({
            "status": "ok",
            "batch": f"{start + 1}-{start + len(symbols)} of {len(all_syms)}",
            "checked": len(symbols),
            "alerts_sent": triggered,
        })
    except Exception as err:
        return jsonify({"status": "error", "details": str(err)}), 200


@app.route("/api/check-news", methods=["GET"])
def api_check_news():
    try:
        symbol = request.args.get("symbol", "").strip().upper()
        mins = int(request.args.get("mins", 60))
        messages, updates, debug = build_news_and_filings_alert(symbol=symbol, max_age_mins=mins)

        for msg in messages:
            send_telegram_alert(msg)

        return jsonify({
            "status": "ok",
            "symbol": symbol or "NSE_MARKET",
            "window_mins": mins,
            "messages_sent": len(messages),
            "new_updates_sent": len(updates),
            "updates": updates,
            "debug": debug,
        })
    except Exception as err:
        return jsonify({"status": "error", "details": str(err)}), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
