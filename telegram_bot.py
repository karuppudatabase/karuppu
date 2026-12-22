from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import html
import os
import re
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET

from logger_config import get_logger
from nse_alerts import build_news_and_filings_alert
import requests
from stock_fetcher import get_all_nse_symbols
import yfinance as yf

logger = get_logger(__name__)

TG_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

IST = timezone(timedelta(hours=5, minutes=30))

# Requirement 2: 60% to 90% low from All-Time High (company starting to now)
MIN_FALL_PCT = 60.0
MAX_FALL_PCT = 90.0

# Requirement 3: Current price maximum 10% increase from that Post-High Low (0% to +10%)
MIN_RECOVERY_PCT = 0.0
MAX_RECOVERY_PCT = 10.0

# Requirement 4: Today daily gain strictly +1.0% to +10.0%
MIN_GAIN_PCT = 1.0
MAX_GAIN_PCT = 10.0

# 1-minute cron-safe budget (48s safety buffer per cron tick so every 1-min hit checks cleanly & sends 1-by-1)
MAX_CRON_SECONDS = 48
CHUNK_PER_MINUTE = 300
MAX_WORKERS = 12

_LAST_CRON_SLOT = ""
_TG_SEND_LOCK = threading.Lock()

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml, */*",
}

# Comprehensive Multi-Channel Indian Financial, Business TV, Wire & Exchange Feeds (42 Channels)
INDIAN_NEWS_CHANNELS = [
    ("Economic Times Markets", "https://economictimes." + "indiatimes.com" + "/markets/stocks/rssfeeds/2146842.cms"),
    ("Economic Times Earnings", "https://economictimes." + "indiatimes.com" + "/markets/stocks/earnings/rssfeeds/2146846.cms"),
    ("Economic Times Filings", "https://economictimes." + "indiatimes.com" + "/markets/stocks/announcements/rssfeeds/2146843.cms"),
    ("Economic Times Top News", "https://economictimes." + "indiatimes.com" + "/rssfeedstopstories.cms"),
    ("Economic Times Industry", "https://economictimes." + "indiatimes.com" + "/industry/rssfeeds/13352306.cms"),
    ("Moneycontrol Market Reports", "https://www." + "moneycontrol.com" + "/rss/marketreports.xml"),
    ("Moneycontrol Announcements", "https://www." + "moneycontrol.com" + "/rss/announcements.xml"),
    ("Moneycontrol Business", "https://www." + "moneycontrol.com" + "/rss/business.xml"),
    ("Moneycontrol Latest News", "https://www." + "moneycontrol.com" + "/rss/latestnews.xml"),
    ("Moneycontrol Results", "https://www." + "moneycontrol.com" + "/rss/results.xml"),
    ("Moneycontrol Buzzing Stocks", "https://www." + "moneycontrol.com" + "/rss/buzzingstocks.xml"),
    ("LiveMint Markets", "https://www." + "livemint.com" + "/rss/markets"),
    ("LiveMint Companies", "https://www." + "livemint.com" + "/rss/companies"),
    ("LiveMint Money", "https://www." + "livemint.com" + "/rss/money"),
    ("LiveMint Industry", "https://www." + "livemint.com" + "/rss/industry"),
    ("Business Standard Markets", "https://www." + "business-standard.com" + "/rss/markets-106.rss"),
    ("Business Standard Companies", "https://www." + "business-standard.com" + "/rss/companies-101.rss"),
    ("Business Standard Finance", "https://www." + "business-standard.com" + "/rss/finance-103.rss"),
    ("Business Standard Latest", "https://www." + "business-standard.com" + "/rss/latest.rss"),
    ("Financial Express Market", "https://www." + "financialexpress.com" + "/market/feed/"),
    ("Financial Express Business", "https://www." + "financialexpress.com" + "/business/feed/"),
    ("Financial Express Industry", "https://www." + "financialexpress.com" + "/industry/feed/"),
    ("Hindu BusinessLine Markets", "https://www." + "thehindubusinessline.com" + "/markets/feeder/default.rss"),
    ("Hindu BusinessLine Stocks", "https://www." + "thehindubusinessline.com" + "/markets/stock-markets/feeder/default.rss"),
    ("Hindu BusinessLine Companies", "https://www." + "thehindubusinessline.com" + "/companies/feeder/default.rss"),
    ("The Hindu Business", "https://www." + "thehindu.com" + "/business/feeder/default.rss"),
    ("CNBC TV18 Market", "https://www." + "cnbctv18.com" + "/commonfeeds/v1/cne/rss/market.xml"),
    ("CNBC TV18 Business", "https://www." + "cnbctv18.com" + "/commonfeeds/v1/cne/rss/business.xml"),
    ("NDTV Profit Markets", "https://www." + "ndtvprofit.com" + "/stories.rss"),
    ("Zee Business Markets", "https://www." + "zeebiz.com" + "/markets/rss.xml"),
    ("Zee Business Companies", "https://www." + "zeebiz.com" + "/companies/rss.xml"),
    ("Business Today Markets", "https://www." + "businesstoday.in" + "/rssfeeds/?id=0,1"),
    ("News18 Business", "https://www." + "news18.com" + "/commonfeeds/v1/eng/rss/business.xml"),
    ("Firstpost Business", "https://www." + "firstpost.com" + "/commonfeeds/v1/mfp/rss/business.xml"),
    ("Times of India Business", "https://timesofindia." + "indiatimes.com" + "/rssfeeds/1898055.cms"),
    ("Indian Express Business", "https://" + "indianexpress.com" + "/section/business/feed/"),
    ("Hindustan Times Business", "https://www." + "hindustantimes.com" + "/feeds/rss/business/rssfeed.xml"),
    ("India Today Business", "https://www." + "indiatoday.in" + "/rss/1206513"),
    ("Investing.com India News", "https://in." + "investing.com" + "/rss/news.rss"),
    ("Goodreturns Market News", "https://www." + "goodreturns.in" + "/rss/feeds/business-news-fb.xml"),
    ("NSE Corporate Filings", "https://nsearchives." + "nseindia.com" + "/content/RSS/Online_announcements.xml"),
    ("SEBI Regulatory Updates", "https://www." + "sebi.gov.in" + "/sebirss.xml"),
]

# Multi-Channel Google News Queries restricted strictly to Today & Yesterday (when:2d)
GOOGLE_NEWS_CHANNEL_QUERIES = [
    '"{sym}" NSE OR BSE share OR stock when:2d',
    '"{sym}" order OR dividend OR profit OR approval OR contract when:2d',
]

GOOD_NEWS_KEYWORDS = (
    "ORDER", "ORDERS", "CONTRACT", "WORK ORDER", "LETTER OF AWARD", "LOA",
    "BAG", "BAGS", "BAGGED", "WIN", "WINS", "WON", "SECURED", "SECURES",
    "PROFIT", "NET PROFIT", "PROFIT JUMPS", "PROFIT SURGES", "PROFIT RISES",
    "REVENUE GROWTH", "STRONG Q1", "STRONG Q2", "STRONG Q3", "STRONG Q4",
    "DIVIDEND", "INTERIM DIVIDEND", "FINAL DIVIDEND", "SPECIAL DIVIDEND",
    "BONUS", "BONUS ISSUE", "STOCK SPLIT", "BUYBACK",
    "APPROVAL", "APPROVED", "NOD", "CLEARANCE", "LICENSE", "PATENT",
    "PARTNERSHIP", "TIE-UP", "TIE UP", "JOINT VENTURE", "JV", "MOU",
    "ACQUISITION", "ACQUIRES", "EXPANSION", "COMMISSIONED", "LAUNCH",
    "UPGRADE", "UPGRADED", "TARGET", "BUY RATING", "OUTPERFORM",
    "SURGE", "SURGES", "RALLY", "RALLIES", "JUMPS", "SOARS", "GAINS",
    "PROMOTER BUYS", "STAKE HIKE", "FII", "DII", "INVESTMENT", "FUND RAISE",
    "DEBT FREE", "DEBT REDUCTION", "TURNAROUND", "RECORD HIGH", "52-WEEK HIGH",
)

BAD_NEWS_KEYWORDS = (
    "LOSS", "NET LOSS", "PROFIT FALLS", "PROFIT DROPS", "PROFIT SLUMPS",
    "PROFIT DECLINES", "REVENUE FALLS", "WEAK Q1", "WEAK Q2", "WEAK Q3", "WEAK Q4",
    "PENALTY", "FINE", "RAID", "ED RAID", "IT RAID", "INCOME TAX",
    "FRAUD", "DEFAULT", "DEFAULTS", "INSOLVENCY", "NCLT", "BANKRUPTCY",
    "DOWNGRADE", "DOWNGRADED", "SELL RATING", "UNDERPERFORM",
    "CRASH", "CRASHES", "PLUNGES", "TANKS", "SLUMPS", "TUMBLES", "FALLS", "DROPS",
    "RESIGNS", "RESIGNATION", "TERMINATION", "CANCELLED", "CANCELED",
    "FIRE", "ACCIDENT", "SHUTDOWN", "CLOSURE", "STRIKE", "LAWSUIT", "SUIT",
    "SHOW CAUSE", "INVESTIGATION", "PROBE", "SUSPENDED", "DELIST",
    "LOWER CIRCUIT", "PROMOTER SELLS", "STAKE SALE", "OFS",
)


def _normalize_symbols(raw_syms):
    clean_list = []
    seen = set()
    for item in raw_syms or []:
        if isinstance(item, dict):
            s = str(item.get("symbol") or item.get("SYMBOL") or item.get("sym") or "").strip().upper()
        else:
            s = str(item).strip().upper()
        if s.endswith(".NS"):
            s = s[:-3]
        if s and s not in seen:
            seen.add(s)
            clean_list.append(s)
    return clean_list


def _extract_ticker_df(bulk_df, ticker, chunk_len):
    if bulk_df is None or getattr(bulk_df, "empty", True):
        return None
    if chunk_len == 1 and not hasattr(bulk_df.columns, "levels"):
        return bulk_df
    try:
        if hasattr(bulk_df.columns, "levels"):
            lvl0 = bulk_df.columns.get_level_values(0)
            if ticker in lvl0:
                return bulk_df[ticker]
            lvl1 = bulk_df.columns.get_level_values(1)
            if ticker in lvl1:
                return bulk_df.xs(ticker, axis=1, level=1)
        elif ticker in bulk_df:
            return bulk_df[ticker]
    except Exception:
        pass
    return None


def _get_24x7_live_quote(sym, tkr=None, daily_df=None):
    """
    24/7 Live Price Resolver:
    1. Tries Yahoo fast_info (captures live market, pre-open, post-market, and latest LTP 24/7).
    2. Falls back to Yahoo 1m intraday with prepost=True.
    3. Falls back to Google Finance live quote page scraping.
    4. Falls back to latest valid daily Close.
    """
    ticker_str = f"{sym}.NS"
    if tkr is None:
        tkr = yf.Ticker(ticker_str)

    price = 0.0
    prev_close = 0.0
    source_tag = "Daily Close"

    # 1. Yahoo fast_info (24/7 last_price & previous_close)
    try:
        fi = tkr.fast_info
        lp = float(getattr(fi, "last_price", 0) or 0)
        pc = float(getattr(fi, "previous_close", 0) or getattr(fi, "regular_market_previous_close", 0) or 0)
        if lp > 0:
            price = round(lp, 2)
            source_tag = "24/7 Live Feed"
        if pc > 0:
            prev_close = round(pc, 2)
    except Exception:
        pass

    # 2. Intraday 1m with prepost=True if price still missing
    if price <= 0:
        try:
            intra = tkr.history(period="2d", interval="1m", prepost=True)
            intra = intra.dropna(subset=["Close"]) if not intra.empty else intra
            if not intra.empty:
                price = round(float(intra["Close"].iloc[-1]), 2)
                source_tag = "Intraday 1m"
        except Exception:
            pass

    # 3. Google Finance 24/7 fallback
    if price <= 0:
        try:
            g_url = f"https://www.google.com/finance/quote/{urllib.parse.quote(sym)}:NSE"
            resp = requests.get(g_url, headers=HEADERS, timeout=4)
            if resp.status_code == 200:
                m_p = re.search(r'data-last-price="([0-9.,]+)"', resp.text)
                m_c = re.search(r"Previous close.*?([0-9.,]+)", resp.text, re.DOTALL)
                if m_p:
                    price = round(float(m_p.group(1).replace(",", "")), 2)
                    source_tag = "Google Finance 24/7"
                if prev_close <= 0 and m_c:
                    prev_close = round(float(m_c.group(1).replace(",", "")), 2)
        except Exception:
            pass

    # 4. Daily dataframe fallback
    if daily_df is not None and not daily_df.empty:
        valid = daily_df[daily_df["Close"] > 0]
        if not valid.empty:
            if price <= 0:
                price = round(float(valid["Close"].iloc[-1]), 2)
                source_tag = "Latest Close"
            if prev_close <= 0:
                if len(valid) >= 2:
                    prev_close = round(float(valid["Close"].iloc[-2]), 2)
                else:
                    prev_close = round(float(valid["Open"].iloc[-1]), 2)

    if prev_close <= 0:
        prev_close = price

    pct_change = round(((price - prev_close) / prev_close) * 100, 2) if prev_close > 0 else 0.0
    return price, prev_close, pct_change, source_tag


def _is_good_news(title: str) -> bool:
    upper = title.upper()
    if any(bad in upper for bad in BAD_NEWS_KEYWORDS):
        return False
    return any(good in upper for good in GOOD_NEWS_KEYWORDS)


def _symbol_in_text(sym: str, upper_text: str) -> bool:
    pattern = r"(?<![A-Z0-9])" + re.escape(sym.upper()) + r"(?![A-Z0-9])"
    return bool(re.search(pattern, upper_text))


def _is_today_or_yesterday(dt_ist, today_date, yesterday_date):
    if dt_ist is None:
        return False
    return dt_ist.date() in (today_date, yesterday_date)


def _fetch_channel_items(channel_name, feed_url, today_date, yesterday_date):
    items_out = []
    try:
        res = requests.get(feed_url, headers=HEADERS, timeout=5)
        if res.status_code != 200:
            return items_out
        root = ET.fromstring(res.text)
        for item in root.findall("./channel/item"):
            raw_title = (item.findtext("title") or "").strip()
            raw_link = (item.findtext("link") or "").strip()
            pub_str = (item.findtext("pubDate") or "").strip()
            if not raw_title or not pub_str:
                continue
            try:
                dt_ist = parsedate_to_datetime(pub_str).astimezone(IST)
            except Exception:
                continue

            if not _is_today_or_yesterday(dt_ist, today_date, yesterday_date):
                continue

            items_out.append({
                "channel": channel_name,
                "title": raw_title,
                "upper_title": raw_title.upper(),
                "link": raw_link,
                "dt_ist": dt_ist,
            })
    except Exception:
        pass
    return items_out


def _prefetch_all_news_channels():
    now_ist = datetime.now(IST)
    today_date = now_ist.date()
    yesterday_date = today_date - timedelta(days=1)

    all_items = []
    active_channels = set()

    with ThreadPoolExecutor(max_workers=16) as executor:
        futures = {
            executor.submit(_fetch_channel_items, name, url, today_date, yesterday_date): name
            for name, url in INDIAN_NEWS_CHANNELS
        }
        for future in as_completed(futures):
            ch_name = futures[future]
            try:
                res = future.result()
                if res:
                    active_channels.add(ch_name)
                    all_items.extend(res)
            except Exception:
                continue

    all_items.sort(key=lambda x: x["dt_ist"], reverse=True)
    return all_items, sorted(list(active_channels))


def _tg_api(method, payload=None):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return None
    try:
        base_url = "https://" + "api." + "telegram.org" + "/bot"
        url = f"{base_url}{TG_BOT_TOKEN}/{method}"
        res = requests.post(url, json=payload or {}, timeout=8)
        if res.status_code == 200:
            return res.json().get("result")
    except Exception as e:
        logger.error(f"Telegram {method} error: {e}")
    return None


def _get_alerted_from_telegram():
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    symbols = []
    seen = set()

    chat_info = None
    for _ in range(2):
        chat_info = _tg_api("getChat", {"chat_id": TG_CHAT_ID})
        if chat_info is not None:
            break
        time.sleep(0.25)

    if chat_info is None:
        return [], None

    pinned = chat_info.get("pinned_message") or {}
    pinned_text = pinned.get("text") or ""
    pinned_id = pinned.get("message_id") if "ALERTED_" in pinned_text else None

    if f"ALERTED_{today_str}:" in pinned_text:
        raw_list = pinned_text.split(f"ALERTED_{today_str}:", 1)[1].strip()
        if raw_list and raw_list != "None":
            for tok in raw_list.split(","):
                clean = tok.strip().upper()
                if clean and clean not in seen:
                    seen.add(clean)
                    symbols.append(clean)

    return symbols, pinned_id


def _sync_alerted_to_telegram(symbols_list, pinned_id=None):
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    ordered_syms = list(dict.fromkeys(symbols_list))
    joined = ", ".join(ordered_syms) if ordered_syms else "None"
    tracker_text = f"📋 ALERTED_{today_str}: {joined}"

    if pinned_id:
        _tg_api(
            "editMessageText",
            {
                "chat_id": TG_CHAT_ID,
                "message_id": pinned_id,
                "text": tracker_text[:4096],
            },
        )
    else:
        sent = _tg_api(
            "sendMessage",
            {
                "chat_id": TG_CHAT_ID,
                "text": tracker_text[:4096],
                "disable_notification": True,
            },
        )
        if sent and sent.get("message_id"):
            _tg_api(
                "pinChatMessage",
                {
                    "chat_id": TG_CHAT_ID,
                    "message_id": sent["message_id"],
                    "disable_notification": True,
                },
            )


def send_telegram_alert(message):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        logger.error("Telegram credentials missing")
        return False
    res = _tg_api(
        "sendMessage",
        {
            "chat_id": TG_CHAT_ID,
            "text": message[:4096],
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
    )
    return bool(res)


def _get_nifty_regime():
    try:
        nifty_tkr = yf.Ticker("^NSEI")
        curr_c, prev_c, pct, _ = _get_24x7_live_quote("^NSEI", tkr=nifty_tkr)
        if curr_c > 0:
            tag = (
                f"🟢 Nifty 50: {curr_c:,.1f} ({pct:+.2f}%)"
                if pct >= 0
                else f"🔴 Nifty 50: {curr_c:,.1f} ({pct:+.2f}%)"
            )
            return tag
    except Exception:
        pass
    return "🟡 Nifty 50: Neutral"


def _check_gate1_event_news(sym, prefetched_channel_items=None):
    """
    Gate 1 (Strict Order Step 1): Available Event / Good News Check (Today or Yesterday).
    Returns (passed, formatted_news_str, matched_channels).
    """
    now_ist = datetime.now(IST)
    today_date = now_ist.date()
    yesterday_date = today_date - timedelta(days=1)

    nse_host = "https://www." + "nseindia.com" + "/get-quotes/equity?symbol="
    nse_url = f"{nse_host}{urllib.parse.quote(sym)}"

    matched_headlines = []
    seen_titles = set()
    matched_channels = []

    # 1. Check prefetched 42 Indian financial & exchange RSS channels first (instant in-memory)
    for art in prefetched_channel_items or []:
        dt_ist = art.get("dt_ist")
        if not _is_today_or_yesterday(dt_ist, today_date, yesterday_date):
            continue
        if not _symbol_in_text(sym, art["upper_title"]):
            continue
        if not _is_good_news(art["title"]):
            continue

        norm_key = art["upper_title"][:70]
        if norm_key in seen_titles:
            continue
        seen_titles.add(norm_key)

        day_tag = "TODAY" if dt_ist.date() == today_date else "YESTERDAY"
        ts_ist = dt_ist.strftime("%d-%b-%Y %I:%M %p IST")
        safe_title = html.escape(art["title"])
        safe_channel = html.escape(art["channel"])
        target_url = art["link"] if art["link"].startswith("http") else nse_url
        safe_link = html.escape(target_url, quote=True)

        if art["channel"] not in matched_channels:
            matched_channels.append(art["channel"])

        matched_headlines.append(
            f'🟢 [<b>{day_tag} | {safe_channel}</b>] <a href="{safe_link}">{safe_title}</a> [{ts_ist}]'
        )
        if len(matched_headlines) >= 4:
            break

    # 2. Check Google News India queries for symbol-specific events/news
    if len(matched_headlines) < 4:
        rss_host = "https://news." + "google.com" + "/rss/search?q="
        for q_template in GOOGLE_NEWS_CHANNEL_QUERIES:
            if len(matched_headlines) >= 4:
                break
            query = urllib.parse.quote(q_template.format(sym=sym))
            url = f"{rss_host}{query}&hl=en-IN&gl=IN&ceid=IN:en"

            try:
                res = requests.get(url, headers=HEADERS, timeout=5)
                if res.status_code != 200:
                    continue
                root = ET.fromstring(res.text)
                for item in root.findall("./channel/item")[:15]:
                    raw_title = (item.findtext("title") or "").strip()
                    raw_link = (item.findtext("link") or "").strip()
                    pub_str = (item.findtext("pubDate") or "").strip()

                    if not raw_title or not pub_str:
                        continue

                    try:
                        dt_ist = parsedate_to_datetime(pub_str).astimezone(IST)
                    except Exception:
                        continue

                    if not _is_today_or_yesterday(dt_ist, today_date, yesterday_date):
                        continue

                    low_title = raw_title.lower()
                    if any(
                        junk in low_title
                        for junk in [
                            "interactive stock chart",
                            "quote - yahoo",
                            "stock price, news, quote",
                            "stock splits history",
                        ]
                    ):
                        continue

                    if " - " in raw_title:
                        headline_clean, source_channel = raw_title.rsplit(" - ", 1)
                    else:
                        headline_clean, source_channel = raw_title, "Google News"

                    if not _symbol_in_text(sym, headline_clean.upper()):
                        continue

                    if not _is_good_news(headline_clean):
                        continue

                    norm_key = headline_clean.upper()[:70]
                    if norm_key in seen_titles:
                        continue
                    seen_titles.add(norm_key)

                    if source_channel not in matched_channels:
                        matched_channels.append(source_channel)

                    day_tag = "TODAY" if dt_ist.date() == today_date else "YESTERDAY"
                    ts_ist = dt_ist.strftime("%d-%b-%Y %I:%M %p IST")
                    safe_title = html.escape(headline_clean)
                    safe_channel = html.escape(source_channel)
                    target_url = raw_link if raw_link.startswith("http") else nse_url
                    safe_link = html.escape(target_url, quote=True)

                    matched_headlines.append(
                        f'🟢 [<b>{day_tag} | {safe_channel}</b>] <a href="{safe_link}">{safe_title}</a> [{ts_ist}]'
                    )
                    if len(matched_headlines) >= 4:
                        break
            except Exception:
                continue

    # 3. Check NSE/BSE Corporate Filings & Events
    if not matched_headlines:
        try:
            _, updates, _ = build_news_and_filings_alert(symbol=sym, max_age_mins=2880)
            for item in updates:
                mins_ago = item.get("mins_ago", 0)
                event_dt_ist = now_ist - timedelta(minutes=mins_ago)
                if not _is_today_or_yesterday(event_dt_ist, today_date, yesterday_date):
                    continue
                if not _symbol_in_text(sym, item.get("title", "").upper()):
                    continue
                if not _is_good_news(item.get("title", "")):
                    continue

                if "NSE/BSE Filing" not in matched_channels:
                    matched_channels.append("NSE/BSE Filing")

                day_tag = "TODAY" if event_dt_ist.date() == today_date else "YESTERDAY"
                safe_title = html.escape(item["title"])
                link = item.get("link") or nse_url
                safe_link = html.escape(link, quote=True)
                matched_headlines.append(
                    f'🟢 [<b>{day_tag} | NSE/BSE Filing</b>] <a href="{safe_link}">{safe_title}</a> ({mins_ago}m ago)'
                )
                break
        except Exception:
            pass

    if not matched_headlines:
        return False, "", []

    joined_news = "\n    ".join(matched_headlines) + f'\n    🔗 <a href="{nse_url}">NSE Live Quote</a>'
    return True, joined_news, matched_channels


def _evaluate_gates_2_3_4_from_daily_df(daily_df, current_price):
    """
    Strict Sequential Verification:
    - Gate 2: 60% to 90% low from All-Time High (company listing/starting to now)
    - Gate 3: Current price is 0% to +10% maximum increase above that Post-High Low
    - Gate 4: Daily gain is strictly +1.0% to +10.0%
    """
    try:
        valid = daily_df[
            (daily_df["High"] > 0) & (daily_df["Low"] > 0) & (daily_df["Close"] > 0)
        ]
        if len(valid) < 2:
            return False, 0.0, 0.0, "", valid

        first_row = valid.iloc[0]
        list_date = valid.index[0].strftime("%d %b %Y")
        init_price = (
            float(first_row["Open"])
            if first_row["Open"] > 0
            else float(first_row["Close"])
        )
        init_price = round(init_price, 2)

        peak_idx = valid["High"].idxmax()
        peak_high = round(float(valid.loc[peak_idx, "High"]), 2)
        peak_date = peak_idx.strftime("%d %b %Y")

        if current_price > peak_high:
            peak_high = round(float(current_price), 2)
            peak_date = datetime.now(IST).strftime("%d %b %Y")
            post_peak = valid.iloc[-1:]
        else:
            post_peak = valid.loc[peak_idx:]

        rise_from_list_pct = (
            round(((peak_high - init_price) / init_price) * 100, 1)
            if init_price > 0
            else 0.0
        )

        low_idx = post_peak["Low"].idxmin()
        post_peak_low = round(float(post_peak.loc[low_idx, "Low"]), 2)
        low_date = low_idx.strftime("%d %b %Y")

        if 0 < current_price < post_peak_low:
            post_peak_low = round(float(current_price), 2)
            low_date = datetime.now(IST).strftime("%d %b %Y")

        drop_rs = round(peak_high - post_peak_low, 2)
        peak_to_low_fall_pct = (
            round((drop_rs / peak_high) * 100, 2) if peak_high > 0 else 0.0
        )

        # Gate 2: Must be 60% to 90% low from All-Time High (company start to now)
        if not (MIN_FALL_PCT <= peak_to_low_fall_pct <= MAX_FALL_PCT):
            return False, peak_to_low_fall_pct, 0.0, "", valid

        recovery_from_low_pct = (
            round(((current_price - post_peak_low) / post_peak_low) * 100, 1)
            if post_peak_low > 0
            else 0.0
        )

        # Gate 3: Maximum 10% increase from that Post-High Low (0% to +10%)
        if not (MIN_RECOVERY_PCT <= recovery_from_low_pct <= MAX_RECOVERY_PCT):
            return False, peak_to_low_fall_pct, 0.0, "", valid

        # Gate 4: Today gain strictly +1.0% to +10.0%
        prev_close = float(valid["Close"].iloc[-2])
        pct_today = round(((current_price - prev_close) / prev_close) * 100, 2) if prev_close > 0 else 0.0
        if not (MIN_GAIN_PCT <= pct_today <= MAX_GAIN_PCT):
            return False, peak_to_low_fall_pct, pct_today, "", valid

        line1 = (
            f"  ✅ <b>Gate 2 Pass (Peak → Post-High Low):</b> ₹{peak_high:,.2f} → ₹{post_peak_low:,.2f} ({low_date}) "
            f"[<b>-{peak_to_low_fall_pct}%</b> | -₹{drop_rs:,.2f}]"
        )
        line2 = (
            f"  🏛️ <b>Company Start → Peak:</b> ₹{init_price:,.2f} ({list_date}) → ₹{peak_high:,.2f} ({peak_date}) [+{rise_from_list_pct}%]"
        )
        line3 = (
            f"  ✅ <b>Gate 3 Pass (Max +10% from Low):</b> ₹{current_price:,.2f} (<b>{recovery_from_low_pct:+.1f}%</b> above post-high low)"
        )
        summary = "\n".join([line1, line2, line3])
        return True, peak_to_low_fall_pct, pct_today, summary, valid
    except Exception:
        return False, 0.0, 0.0, "", daily_df


def _calc_wilder_rsi(closes, period=14):
    delta = closes.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss
    return round(float((100 - (100 / (1 + rs))).iloc[-1]), 1)


def _verify_and_build_alert(sym, valid_daily, listing_summary, fall_pct, news_str, matched_channels):
    """
    Final live intraday verification of Gates 2, 3 & 4 before sending 1-by-1 to Telegram.
    """
    ticker = f"{sym}.NS"
    tkr = yf.Ticker(ticker)

    # Fetch 24/7 live quote
    live_price, live_prev_close, live_pct, feed_source = _get_24x7_live_quote(
        sym, tkr=tkr, daily_df=valid_daily
    )

    # Re-verify Gate 2 & Gate 3 against live price
    if live_price > 0:
        peak_idx = valid_daily["High"].idxmax()
        peak_high = max(float(valid_daily.loc[peak_idx, "High"]), live_price)
        post_peak = valid_daily.iloc[-1:] if live_price >= float(valid_daily.loc[peak_idx, "High"]) else valid_daily.loc[peak_idx:]
        if post_peak.empty:
            return None
        post_peak_low = min(float(post_peak["Low"].min()), live_price)
        if post_peak_low <= 0 or peak_high <= 0:
            return None

        live_fall_pct = ((peak_high - post_peak_low) / peak_high) * 100
        if not (MIN_FALL_PCT <= live_fall_pct <= MAX_FALL_PCT):
            return None

        recovery_from_low_pct = ((live_price - post_peak_low) / post_peak_low) * 100
        if not (MIN_RECOVERY_PCT <= recovery_from_low_pct <= MAX_RECOVERY_PCT):
            return None

    intraday = tkr.history(period="2d", interval="1m", prepost=True)
    intraday = intraday.dropna(subset=["Close"]) if not intraday.empty else intraday

    latest_daily = valid_daily.iloc[-1]
    prev_daily = valid_daily.iloc[-2] if len(valid_daily) >= 2 else latest_daily
    price = live_price if live_price > 0 else round(float(latest_daily["Close"]), 2)
    day_high = round(float(latest_daily["High"]), 2)
    day_low = round(float(latest_daily["Low"]), 2)
    prev_close = live_prev_close if live_prev_close > 0 else float(prev_daily["Close"])

    states = []

    if not intraday.empty:
        if intraday.index.tz is None:
            intraday.index = intraday.index.tz_localize("UTC").tz_convert("Asia/Kolkata")
        else:
            intraday.index = intraday.index.tz_convert("Asia/Kolkata")

        dates = sorted(list(set(intraday.index.date)))
        latest_day = intraday[intraday.index.date == dates[-1]]
        if len(dates) >= 2 and live_prev_close <= 0:
            prev_intraday = intraday[intraday.index.date == dates[-2]]
            if not prev_intraday.empty:
                prev_close = float(prev_intraday["Close"].iloc[-1])

        if not latest_day.empty:
            if live_price <= 0:
                price = round(float(latest_day["Close"].iloc[-1]), 2)
            day_high = round(max(float(latest_day["High"].max()), price), 2)
            day_low = round(min(float(latest_day["Low"].min()), price), 2)

        # Gate 4 Live Check: +1.0% to +10.0% today
        pct_today = round(((price - prev_close) / prev_close) * 100, 2) if prev_close else 0.0
        if not (MIN_GAIN_PCT <= pct_today <= MAX_GAIN_PCT):
            return None

        typical = (latest_day["High"] + latest_day["Low"] + latest_day["Close"]) / 3.0
        tot_vol = float(latest_day["Volume"].sum())
        vwap = (
            round(float((typical * latest_day["Volume"]).sum() / tot_vol), 2)
            if tot_vol > 0
            else price
        )
        vwap_diff = round(((price - vwap) / vwap) * 100, 2) if vwap > 0 else 0.0
        vwap_state = "Above VWAP" if price >= vwap else "Below VWAP"

        green_candles = latest_day[latest_day["Close"] >= latest_day["Open"]]
        red_candles = latest_day[latest_day["Close"] < latest_day["Open"]]
        green_vol = float(green_candles["Volume"].sum())
        red_vol = float(red_candles["Volume"].sum())
        buy_val_cr = round(
            float((green_candles["Close"] * green_candles["Volume"]).sum()) / 1e7, 2
        )
        sell_val_cr = round(
            float((red_candles["Close"] * red_candles["Volume"]).sum()) / 1e7, 2
        )
        total_turnover_cr = round(buy_val_cr + sell_val_cr, 2)

        combined_vol = green_vol + red_vol
        buy_pct = int(round((green_vol / combined_vol) * 100)) if combined_vol > 0 else 50
        sell_pct = 100 - buy_pct

        prev_vols = [
            float(intraday[intraday.index.date == d]["Volume"].sum()) for d in dates[:-1]
        ]
        avg_prev_vol = (sum(prev_vols) / len(prev_vols)) if prev_vols else 0
        rvol = round(tot_vol / avg_prev_vol, 1) if avg_prev_vol > 0 else 1.0
    else:
        pct_today = round(((price - prev_close) / prev_close) * 100, 2) if prev_close else 0.0
        if not (MIN_GAIN_PCT <= pct_today <= MAX_GAIN_PCT):
            return None

        day_high = round(max(day_high, price), 2)
        day_low = round(min(day_low, price), 2)
        tot_vol = float(latest_daily.get("Volume", 0))
        vwap = price
        vwap_diff = 0.0
        vwap_state = "Above VWAP" if price >= vwap else "Below VWAP"
        green_vol = tot_vol if price >= float(latest_daily["Open"]) else 0
        red_vol = tot_vol if price < float(latest_daily["Open"]) else 0
        buy_val_cr = round((price * green_vol) / 1e7, 2)
        sell_val_cr = round((price * red_vol) / 1e7, 2)
        total_turnover_cr = round(buy_val_cr + sell_val_cr, 2)
        buy_pct = 100 if green_vol > 0 else 0
        sell_pct = 100 - buy_pct
        avg_20d_vol = float(valid_daily["Volume"].tail(20).mean()) if len(valid_daily) >= 2 else 0
        rvol = round(tot_vol / avg_20d_vol, 1) if avg_20d_vol > 0 else 1.0

    diff_rs = round(price - day_high, 2)
    diff_pct = round(((price - day_high) / day_high) * 100, 2) if day_high else 0.0
    if abs(diff_pct) <= 1.5:
        dhd_ind = "🟢"
    elif abs(diff_pct) <= 4.0:
        dhd_ind = "🟡"
    else:
        dhd_ind = "🔴"
    states.append(f"    {dhd_ind} Day High Dist: {diff_pct}% (₹{diff_rs})")

    day_range = day_high - day_low
    pos_in_range = ((price - day_low) / day_range * 100) if day_range > 0 else 100.0
    high_hint = "🟢 HIGH" if pos_in_range >= 75 else "🟢"
    low_hint = "🔴 LOW" if pos_in_range <= 25 else "🔴"

    if price > vwap:
        vwap_ind = "🟢"
    elif price == vwap:
        vwap_ind = "🟡"
    else:
        vwap_ind = "🔴"
    states.append(f"    {vwap_ind} VWAP State: {vwap_state} (₹{vwap} | {vwap_diff:+.2f}%)")

    buy_hint = "🟢 HIGH" if buy_pct >= sell_pct else "🔴 LOW"
    sell_hint = "🟢 HIGH" if sell_pct > buy_pct else "🔴 LOW"
    if buy_pct >= 60:
        vol_ind = "🟢"
    elif buy_pct >= 45:
        vol_ind = "🟡"
    else:
        vol_ind = "🔴"
    states.append(
        f"    {vol_ind} Volume Flow: {buy_pct}% Buy / {sell_pct}% Sell (Turnover: ₹{total_turnover_cr} Cr)"
    )

    if rvol >= 1.5:
        rvol_ind = "🟢"
    elif rvol >= 0.8:
        rvol_ind = "🟡"
    else:
        rvol_ind = "🔴"
    states.append(f"    {rvol_ind} Relative Vol: {rvol}x vs Prior Avg")

    closes = valid_daily["Close"].dropna()
    if len(closes) >= 50:
        dma50 = round(float(closes.tail(50).mean()), 2)
        dma200 = round(float(closes.tail(200).mean()), 2) if len(closes) >= 200 else dma50
        if price > dma50 and price > dma200:
            dma_status = "Above 50 & 200 DMA"
            dma_ind = "🟢"
        elif price > dma50 or price > dma200:
            dma_status = "Above 50 DMA" if price > dma50 else "Above 200 DMA"
            dma_ind = "🟡"
        else:
            dma_status = "Below 50/200 DMA"
            dma_ind = "🔴"
        states.append(f"    {dma_ind} DMA State: {dma_status} (50D: ₹{dma50} | 200D: ₹{dma200})")
    else:
        states.append("    🟡 DMA State: Data Limited")

    if len(closes) >= 15:
        rsi = _calc_wilder_rsi(closes, 14)
        if 50 <= rsi <= 70:
            rsi_tag = "Bullish Momentum"
            rsi_ind = "🟢"
        elif 35 <= rsi < 50:
            rsi_tag = "Neutral/Momentum"
            rsi_ind = "🟡"
        elif rsi < 35:
            rsi_tag = "Oversold"
            rsi_ind = "🟡"
        else:
            rsi_tag = "Overbought"
            rsi_ind = "🔴"
        states.append(f"    {rsi_ind} 14D RSI: {rsi} ({rsi_tag})")
    else:
        states.append("    🟡 14D RSI: N/A")

    try:
        mcap_raw = getattr(tkr.fast_info, "market_cap", 0) or 0
        mcap_cr = round(mcap_raw / 1e7, 1)
    except Exception:
        mcap_cr = 0
    if mcap_cr >= 1000:
        mcap_ind = "🟢"
    elif mcap_cr >= 250:
        mcap_ind = "🟡"
    else:
        mcap_ind = "🔴"
    states.append(f"    {mcap_ind} Market Cap: ₹{mcap_cr:,.1f} Cr")

    hist_1y = valid_daily.tail(252)
    if not hist_1y.empty:
        high_52w = round(float(hist_1y["High"].max()), 2)
        low_52w = round(float(hist_1y["Low"].min()), 2)
        dist_52w = round(((price - high_52w) / high_52w) * 100, 1) if high_52w > 0 else 0.0
        if abs(dist_52w) <= 15.0:
            w52_ind = "🟢"
        elif abs(dist_52w) <= 40.0:
            w52_ind = "🟡"
        else:
            w52_ind = "🔴"
        states.append(f"    {w52_ind} 52W Range: ₹{low_52w} – ₹{high_52w} ({dist_52w}% from 52W High)")

    live_ind = "🟢" if pct_today >= 0 else "🔴"

    block = "\n".join([
        f"🔻 <b>[-{fall_pct}% Low]</b> | {live_ind} <b>Live Price: ₹{price:,.2f}</b> (<b>+{pct_today}% today</b>) [{feed_source}]",
        f"• <b>{sym}</b> (+{pct_today}% today) | Live: ₹{price:,.2f}",
        f"  ✅ <b>Gate 1 Pass (Available Event/News - {len(matched_channels)} Channel(s)):</b>",
        f"    {news_str}",
        listing_summary,
        f"  {high_hint} Today High: ₹{day_high} | {low_hint} Today Low: ₹{day_low}",
        f"  {buy_hint} Buy Vol: {int(green_vol):,} ({buy_pct}%) | Val: ₹{buy_val_cr} Cr",
        f"  {sell_hint} Sell Vol: {int(red_vol):,} ({sell_pct}%) | Val: ₹{sell_val_cr} Cr",
        "  📊 <b>Current Stock State (Display Only):</b>",
        *states,
    ])
    return {
        "symbol": sym,
        "fall_pct": fall_pct,
        "pct_today": pct_today,
        "live_price": price,
        "feed_source": feed_source,
        "channels": matched_channels,
        "block": block,
    }


def run_price_gain_scanner():
    global _LAST_CRON_SLOT

    scan_start = time.time()
    now_ist = datetime.now(IST)
    current_slot = now_ist.strftime("%Y-%m-%d %H:%M")

    if _LAST_CRON_SLOT == current_slot:
        return {
            "status": "skipped",
            "reason": f"1-minute cron slot {current_slot} IST already processed.",
        }
    _LAST_CRON_SLOT = current_slot

    raw_syms = get_all_nse_symbols()
    all_syms = _normalize_symbols(raw_syms)

    if not all_syms:
        return {
            "status": "error",
            "reason": "get_all_nse_symbols() returned 0 symbols.",
        }

    total_slices = (len(all_syms) + CHUNK_PER_MINUTE - 1) // CHUNK_PER_MINUTE
    current_slice = now_ist.minute % total_slices
    start_idx = current_slice * CHUNK_PER_MINUTE
    slice_syms = all_syms[start_idx : start_idx + CHUNK_PER_MINUTE]

    alerted_list, pinned_id = _get_alerted_from_telegram()
    already_alerted = set(alerted_list)
    nifty_banner = _get_nifty_regime()

    prefetched_channel_items, active_channels = _prefetch_all_news_channels()

    pending_syms = [s for s in slice_syms if s not in already_alerted]

    # =========================================================================
    # STEP 1 (Requirement 1): Available Event / Good News Check FIRST
    # =========================================================================
    gate1_news_passed = []
    if pending_syms:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            future_to_sym = {
                executor.submit(_check_gate1_event_news, sym, prefetched_channel_items): sym
                for sym in pending_syms
            }
            for future in as_completed(future_to_sym):
                if time.time() - scan_start > MAX_CRON_SECONDS * 0.55:
                    break
                sym = future_to_sym[future]
                try:
                    has_news, news_str, matched_channels = future.result()
                    if has_news:
                        gate1_news_passed.append((sym, news_str, matched_channels))
                except Exception:
                    continue

    # =========================================================================
    # STEP 2 (Requirements 2, 3, 4): Only for stocks that PASSED Gate 1 News:
    #   2. 60% to 90% low from All-Time High (company starting to now)
    #   3. Maximum 10% increase from that Post-High Low (0% to +10%)
    #   4. Today gain strictly +1.0% to +10.0%
    # =========================================================================
    all_gates_candidates = []
    stocks_with_data = 0

    if gate1_news_passed:
        news_syms = [item[0] for item in gate1_news_passed]
        news_map = {item[0]: (item[1], item[2]) for item in gate1_news_passed}
        tickers = [f"{s}.NS" for s in news_syms]
        try:
            bulk_df = yf.download(
                tickers,
                period="max",
                interval="1d",
                group_by="ticker",
                prepost=True,
                threads=True,
                progress=False,
            )
        except Exception as dl_err:
            logger.error(f"History download error: {dl_err}")
            bulk_df = None

        if bulk_df is not None:
            for sym in news_syms:
                ticker = f"{sym}.NS"
                try:
                    sub = _extract_ticker_df(bulk_df, ticker, len(news_syms))
                    if sub is None or sub.empty or "Close" not in sub:
                        continue

                    sub = sub.dropna(subset=["Close"])
                    if sub.empty:
                        continue

                    stocks_with_data += 1
                    current_price = round(float(sub["Close"].iloc[-1]), 2)
                    if current_price <= 0:
                        continue

                    passed_234, fall_pct, pct_today, listing_summary, valid_daily = (
                        _evaluate_gates_2_3_4_from_daily_df(sub, current_price)
                    )
                    if passed_234:
                        news_str, matched_channels = news_map[sym]
                        all_gates_candidates.append(
                            (sym, valid_daily, listing_summary, fall_pct, news_str, matched_channels)
                        )
                except Exception:
                    continue

    # Sort candidates deterministically so they execute strictly one by one in order
    all_gates_candidates.sort(key=lambda x: x[3], reverse=True)

    # =========================================================================
    # STEP 3 (Requirements 5 & 6): Execute Strictly One-by-One -> Pass One -> Next
    # =========================================================================
    triggered = []

    for sym, valid_daily, listing_summary, fall_pct, news_str, matched_channels in all_gates_candidates:
        if time.time() - scan_start > MAX_CRON_SECONDS:
            logger.warning("Reached 48s 1-minute cron ceiling; remaining stocks checked on next tick.")
            break

        try:
            res = _verify_and_build_alert(
                sym, valid_daily, listing_summary, fall_pct, news_str, matched_channels
            )
            if not res:
                continue

            with _TG_SEND_LOCK:
                fresh_list, fresh_pinned_id = _get_alerted_from_telegram()
                if fresh_list:
                    pinned_id = fresh_pinned_id or pinned_id
                    if sym in fresh_list:
                        already_alerted.update(fresh_list)
                        continue
                    for s in fresh_list:
                        if s not in already_alerted:
                            already_alerted.add(s)
                            alerted_list.append(s)

                if sym in already_alerted:
                    continue

                already_alerted.add(sym)
                alerted_list.append(sym)
                _sync_alerted_to_telegram(alerted_list, pinned_id=pinned_id)

                single_msg = (
                    f"📉 <b>Alert #{len(alerted_list)} Today ({len(active_channels)} News Channels)</b> | {nifty_banner}\n\n"
                    f"{res['block']}"
                )
                send_telegram_alert(single_msg)
                time.sleep(0.3)

                triggered.append(
                    {
                        "symbol": sym,
                        "pct_today": f"+{res['pct_today']}%",
                        "peak_to_low_fall": f"-{res['fall_pct']}%",
                        "live_price": res["live_price"],
                        "feed_source": res["feed_source"],
                        "channels": res["channels"],
                    }
                )
        except Exception:
            continue

    elapsed_sec = round(time.time() - scan_start, 1)
    return {
        "status": "ok",
        "time_ist": now_ist.strftime("%H:%M:%S"),
        "elapsed_seconds": elapsed_sec,
        "nifty": nifty_banner,
        "cron_slice": f"{current_slice + 1} of {total_slices} ({start_idx + 1}-{start_idx + len(slice_syms)} of {len(all_syms)})",
        "news_channels_active": len(active_channels),
        "symbols_checked_gate1_news": len(pending_syms),
        "gate1_event_news_matches": len(gate1_news_passed),
        "stocks_with_valid_data": stocks_with_data,
        "gates_2_3_4_matches": len(all_gates_candidates),
        "new_alerts_sent": triggered,
        "total_alerted_today": len(alerted_list),
    }


def get_live_quote_24x7(symbol):
    """Helper endpoint function to fetch 24/7 live price for any single NSE symbol anytime."""
    clean_sym = symbol.replace(".NS", "").replace(".BO", "").strip().upper()
    tkr = yf.Ticker(f"{clean_sym}.NS")
    daily = tkr.history(period="5d", interval="1d", prepost=True)
    price, prev_close, pct, source = _get_24x7_live_quote(clean_sym, tkr=tkr, daily_df=daily)
    return {
        "symbol": clean_sym,
        "live_price": price,
        "previous_close": prev_close,
        "pct_change": pct,
        "source": source,
        "timestamp_ist": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
    }
