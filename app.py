from flask import Flask, jsonify, render_template, request
from export_pwa import generate_excel_response, get_manifest_response, make_png_response
from logger_config import LOG_BUFFER, get_logger
from nse_alerts import build_news_and_filings_alert
from stock_fetcher import fetch_batch_prices, get_all_nse_symbols
from telegram_bot import (
    get_live_quote_24x7,
    run_price_gain_scanner,
    send_telegram_alert,
)

logger = get_logger(__name__)
app = Flask(__name__)


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/logs")
def api_logs():
    return jsonify({"logs": list(reversed(LOG_BUFFER))})


@app.route("/api/symbols")
def api_symbols():
    return jsonify(get_all_nse_symbols())


@app.route("/api/prices", methods=["POST"])
def api_prices():
    symbols = (request.get_json(silent=True) or {}).get("symbols", [])
    results = fetch_batch_prices(symbols)

    # 24/7 Live Price Fallback: fill any missing/zero prices anytime (pre-open, post-market, off-hours)
    enriched = []
    for item in results:
        if isinstance(item, dict):
            sym = str(item.get("symbol") or "").strip().upper()
            raw_price = item.get("price")
            try:
                num_price = float(raw_price)
            except (TypeError, ValueError):
                num_price = 0.0

            if sym and num_price <= 0:
                live = get_live_quote_24x7(sym)
                if live.get("live_price", 0) > 0:
                    item["price"] = live["live_price"]
                    item["pct_change"] = live["pct_change"]
                    item["source"] = live["source"]
        enriched.append(item)

    return jsonify(enriched)


@app.route("/api/live-price/<symbol>", methods=["GET"])
def api_live_price_single(symbol):
    try:
        return jsonify(get_live_quote_24x7(symbol))
    except Exception as err:
        return jsonify({"status": "error", "symbol": symbol, "details": str(err)}), 200


@app.route("/api/export", methods=["POST"])
def api_export():
    rows = (request.get_json(silent=True) or {}).get("stocks", [])
    return generate_excel_response(rows)


@app.route("/icon-192.png")
def icon_192():
    return make_png_response(192)


@app.route("/icon-512.png")
def icon_512():
    return make_png_response(512)


@app.route("/manifest.json")
def manifest():
    return get_manifest_response()


@app.route("/api/test-tg", methods=["GET"])
def api_test_tg():
    reply = send_telegram_alert("✅ Test Alert: Python + Vercel + Telegram Bot connected!")
    return jsonify({"status": "ok", "telegram_reply": reply})


@app.route("/api/check-alerts", methods=["GET"])
def api_check_alerts():
    try:
        return jsonify(run_price_gain_scanner())
    except Exception as err:
        return jsonify({"status": "error", "details": str(err)}), 200


@app.route("/api/check-news", methods=["GET"])
def api_check_news():
    try:
        symbol = request.args.get("symbol", "").strip().upper()
        mins = int(request.args.get("mins", 60))
        view_only = request.args.get("view") == "1"
        messages, updates, debug = build_news_and_filings_alert(
            symbol=symbol, max_age_mins=mins
        )
        if not view_only:
            for msg in messages:
                send_telegram_alert(msg)
        return jsonify({
            "status": "ok",
            "symbol": symbol or "NSE_MARKET",
            "window_mins": mins,
            "messages_sent": 0 if view_only else len(messages),
            "new_updates_sent": len(updates),
            "updates": updates,
            "debug": debug,
        })
    except Exception as err:
        return jsonify({"status": "error", "details": str(err)}), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
