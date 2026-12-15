from flask import Flask, request
import requests
import os
from apscheduler.schedulers.background import BackgroundScheduler
from datetime import datetime, timezone, timedelta
import json
import xml.etree.ElementTree as ET
import threading
import time
import re
import math

app = Flask(__name__)

# ═══════════════════════════════════════════════
# ВРЕМЯ: сервер Railway живёт в UTC. Всё расписание и подписи в сообщениях —
# по времени Дубая (UTC+4, без перехода на летнее время → фиксированное смещение).
# ═══════════════════════════════════════════════
DUBAI_TZ = timezone(timedelta(hours=4))
DUBAI_LABEL = "(Дубай)"

def now_local():
    """Текущее время по Дубаю (для расписания и подписей в сообщениях)."""
    return datetime.now(DUBAI_TZ)

def dubai_to_utc_hour(h):
    """Час по Дубаю -> час по UTC (для cron-задач APScheduler, который работает в UTC)."""
    return (h - 4) % 24

# ═══════════════════════════════════════════════
# ПОСТОЯННОЕ ХРАНИЛИЩЕ (Railway Volume)
# ═══════════════════════════════════════════════
# Если к сервису подключён Volume, Railway сам передаёт путь в RAILWAY_VOLUME_MOUNT_PATH
# (у нас /data) — файлы там переживают редеплой. Без Volume пишем в рабочую папку, как раньше.
DATA_DIR = os.environ.get("RAILWAY_VOLUME_MOUNT_PATH") or "."
try:
    os.makedirs(DATA_DIR, exist_ok=True)
except:
    pass

def data_path(name):
    return os.path.join(DATA_DIR, name)

def load_json_file(name, default):
    path = data_path(name)
    if os.path.exists(path):
        try:
            with open(path, "r") as f:
                return json.load(f)
        except:
            pass
    return default

# ═══════════════════════════════════════════════
# ПУЛЬС ФОНОВЫХ ПОТОКОВ (видно на /health)
# ═══════════════════════════════════════════════
# Каждый фоновый цикл отмечается на каждом проходе. Если поток завис или умер,
# его отметка перестаёт обновляться — это видно сразу, без чтения логов Railway.
THREAD_BEAT = {}

def beat(name, note=None):
    THREAD_BEAT[name] = {"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "note": note}

def save_json_file(name, data):
    """Атомарная запись: сначала во временный файл, потом замена — чтобы при
    перезапуске посреди записи файл не оказался битым."""
    path = data_path(name)
    tmp = path + ".tmp"
    try:
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except:
        pass

BOT_TOKEN         = os.environ.get("BOT_TOKEN")
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY")

# ═══════════════════════════════════════════════
# CHAT ID и THREAD ID
# ═══════════════════════════════════════════════
GROUP_CHAT_ID   = "-1004230629656"   # Usoltsev Finance
THREAD_GENERAL  = None               # General — дайджест
THREAD_1H       = 118                # сигналы 1 час
THREAD_4H       = 580                # 4 часа сигналы
THREAD_12H      = 582                # 12 часов сигналы
THREAD_1D       = 584                # 1 день сигналы
THREAD_RU       = 15                 # RU Market
THREAD_US       = 18                 # US Market
THREAD_WHALE    = 591                # Whale Alerts (тема удалена 11.11.2026)
# Киты (биржевые и ончейн), журнал китов и алерты по всплескам объёма отключены полностью
# 11.11.2026 по решению владельца: потоки не запускаются, в анализ BTC данные не передаются.
# Код модулей оставлен; чтобы вернуть — поставить True и задеплоить.
WHALES_ENABLED  = False
VOLUME_ENABLED  = False
THREAD_VOLUME   = 1092               # Volume Alert (всплески среднего объёма по нашим тикерам)

# Таймфреймы → топики (для крипто)
TF_TO_THREAD = {
    "60":  THREAD_1H,
    "240": THREAD_4H,
    "720": THREAD_12H,
    "D":   THREAD_1D,
}

# Явная связка thread_id -> tf-ключ (как в TF_TO_THREAD), нужна чтобы фильтровать closed_trades по tf
THREAD_TO_TF = {
    THREAD_1H:  "60",
    THREAD_4H:  "240",
    THREAD_12H: "720",
    THREAD_1D:  "D",
}
TF_LABEL = {"30": "30м", "60": "1ч", "120": "2ч", "240": "4ч", "720": "12ч", "D": "1д", "15": "15м",
            "CF": "совпадение 1ч", "CF15": "совпадение 15м", "CF240": "совпадение 4ч", "CF720": "совпадение 12ч",
            "SV15": "связка 15м", "SV60": "связка 1ч", "SV240": "связка 4ч", "SV720": "связка 12ч",
            "ST15": "Strike 15м", "ST60": "Strike 1ч", "ST720": "Strike 12ч"}

# ═══════════════════════════════════════════════
# СИГНАЛЬНЫЕ ТЕМЫ UT BOT (30м / 1ч / 2ч / 4ч)
# ═══════════════════════════════════════════════
# ID новых тем создаются ботом через /setup_signal_topics и хранятся на Volume в
# signal_topics.json — при старте подменяют TF_TO_THREAD / THREAD_TO_TF выше.
SIGNAL_TOPICS_FILE = "signal_topics.json"
# 20.11.2026: ушли с 15 мин и 1 часа на 4 часа и 12 часов — на младших ТФ было слишком
# много шума (≈29 сигналов в день против ≈13 в месяц на старших).
# 07.12.2026: алерты переведены на Strike (src="ST") — 15м / 1ч / 12ч, у каждого ТФ своя тема.
# Старые темы связки/совпадения (5144–5147) удаляются через /delete_topics.
SIGNAL_TOPIC_NAMES = [("ST15", "Strike 15 мин"), ("ST60", "Strike 1 час"), ("ST720", "Strike 12 часов")]
OLD_SIGNAL_THREADS = [THREAD_1H, THREAD_4H, THREAD_12H, THREAD_1D]   # старые темы — на удаление

def apply_signal_topics():
    data = load_json_file(SIGNAL_TOPICS_FILE, {})
    if not data:
        return False
    TF_TO_THREAD.clear()
    THREAD_TO_TF.clear()
    for tf, tid in data.items():
        TF_TO_THREAD[str(tf)] = int(tid)
        THREAD_TO_TF[int(tid)] = str(tf)
    return True

apply_signal_topics()

# Источники крипто-сигналов, которые ПУБЛИКУЮТСЯ в сигнальные темы. Сигналы остальных
# источников (UT Bot, отбои индикатора) в чат не идут, но по-прежнему пишутся в журнал
# сделок под своим таймфреймом. Решение 10.11.2026 по итогам тестов на истории:
# публикуем только "CF" — полное совпадение UT Bot + SMA10 + EMA50 + MACD на 1ч.
# 07.12.2026: публикуем только Strike. Алерты CF/SV в TradingView удалены.
PUBLISH_SRC = {"ST"}   # ST — Strike (смена тренда канала, настройка «Средне»)
CF_JOURNAL_TF = "CF"     # ключ журнала для сигналов совпадения 1ч (отдельно от UT Bot 1ч)

def cf_journal_tf(tf):
    """Ключ журнала для сигнала совпадения: 1ч -> "CF" (как раньше), остальные ТФ -> "CF15" и т.п.,
    чтобы сделки разных таймфреймов не смешивались."""
    tf = str(tf)
    return CF_JOURNAL_TF if tf == "60" else CF_JOURNAL_TF + tf

def signal_src(s):
    return str(s.get("src", "")).upper()

signal_buffer = []
buffer_lock = threading.Lock()
buffer_timer = None
BUFFER_SECONDS = 60

# ═══════════════════════════════════════════════
# ИСТОРИЯ СДЕЛОК И СТАТИСТИКА
# ═══════════════════════════════════════════════
TRADES_FILE = data_path("trades.json")
DEPOSIT     = 100.0
LEVERAGE    = 50
BYBIT_FEE_PCT = 0.055   # средняя комиссия тейкера Bybit за одну сторону сделки, %

# Отслеживание цен: порог хода в плюс, после которого считаем
# что стоп был передвинут в безубыток, %
BREAKEVEN_THRESHOLD_PCT = 0.3
PRICE_POLL_SECONDS = 45   # период опроса цен Bybit

def to_bybit_symbol(ticker):
    """FARTCOINUSDT.P -> FARTCOINUSDT, BTCUSD -> BTCUSDT"""
    t = ticker.upper().replace(".P", "")
    if not t.endswith("USDT") and t.endswith("USD"):
        t = t[:-3] + "USDT"
    return t

def get_bybit_price(symbol):
    try:
        url = "https://api.bybit.com/v5/market/tickers?category=linear&symbol=" + symbol
        r = requests.get(url, timeout=8).json()
        lst = r.get("result", {}).get("list", [])
        if lst:
            return float(lst[0]["lastPrice"])
    except:
        pass
    return None

def price_tracker_loop():
    """Фоновый поток: обновляет max_price/min_price по всем открытым позициям."""
    while True:
        try:
            beat("price_tracker")
            with trades_lock:
                data = load_trades_data()
                positions = dict(data.get("open_positions", {}))

            if positions:
                # Уникальные тикеры
                tickers = {}
                for pos_key, pos in positions.items():
                    tk = pos_key.rsplit("_", 1)[0]
                    tickers.setdefault(tk, []).append(pos_key)

                prices = {}
                for tk in tickers:
                    p = get_bybit_price(to_bybit_symbol(tk))
                    if p is not None:
                        prices[tk] = p

                if prices:
                    with trades_lock:
                        data = load_trades_data()
                        changed = False
                        for tk, keys in tickers.items():
                            p = prices.get(tk)
                            if p is None:
                                continue
                            for pos_key in keys:
                                pos = data["open_positions"].get(pos_key)
                                if pos is None:
                                    continue
                                mx = pos.get("max_price", pos["price"])
                                mn = pos.get("min_price", pos["price"])
                                if p > mx:
                                    pos["max_price"] = p
                                    changed = True
                                if p < mn:
                                    pos["min_price"] = p
                                    changed = True
                        if changed:
                            save_trades_data(data)
        except:
            pass
        time.sleep(PRICE_POLL_SECONDS)

# ═══════════════════════════════════════════════
# КИТОВЫЕ СДЕЛКИ (Whale Alerts) — через публичный поток сделок Bybit
# ═══════════════════════════════════════════════
WHALE_COINS = ["BTC", "FARTCOIN", "ETH", "LINK", "SOL", "DOGE", "PEPE", "APT",
               "SUI", "HYPE", "WIF", "AVAX", "XLM", "PUMP", "LTC", "XRP",
               "ARB", "DOT", "ATOM", "WLD", "ONDO", "C98", "TRB", "MONK"]
WHALE_THRESHOLD_USD = 100000
WHALE_POLL_SECONDS  = 25

whale_symbol_cache = {}   # coin -> реальный тикер на Bybit (или None если не нашли)
whale_seen_trades  = {}   # symbol -> set() уже отправленных execId (защита от дублей)

def resolve_whale_symbol(coin):
    """Пробует несколько вариантов написания тикера на Bybit (обычные монеты
    и мелкие с приставкой 1000, например 1000PEPEUSDT)."""
    candidates = [coin + "USDT", "1000" + coin + "USDT", "1000000" + coin + "USDT"]
    for sym in candidates:
        try:
            url = "https://api.bybit.com/v5/market/tickers?category=linear&symbol=" + sym
            r = requests.get(url, timeout=6).json()
            lst = r.get("result", {}).get("list", [])
            if lst:
                return sym
        except:
            continue
    return None

def get_recent_trades(symbol, limit=50):
    try:
        url = "https://api.bybit.com/v5/market/recent-trade?category=linear&symbol=" + symbol + "&limit=" + str(limit)
        r = requests.get(url, timeout=8).json()
        return r.get("result", {}).get("list", [])
    except:
        return []

# Буфер для группировки китовых алертов (биржевых и ончейн) — отправляем одной сводкой раз в 30 минут.
# Каждая запись — структурированный словарь (не готовая строка), чтобы flush_whale_alerts
# мог сгруппировать по монете и категории перед отправкой.
whale_alert_lock = threading.Lock()
whale_alert_buffer = []   # список словарей {"coin":.., "category":.., "value":.., "chain":..}

# Категории движения:
#   "buy"      — накопление (приход с биржи на кошелёк / покупка на бирже)
#   "sell"     — продажа (уход на биржу / продажа на бирже)
#   "transfer" — кошелёк↔кошелёк, без привязки к бирже (собирается, но НЕ показывается в сводке — слишком шумно)
WHALE_CATEGORY_LABEL = {
    "buy":      "&#128994; Накопление",
    "sell":     "&#128308; Продажа",
    "transfer": "&#9898; Кошелёк↔кошелёк",
}

def send_whale_alert(coin, side, price, size, value):
    """Биржевая сделка Bybit: покупка на бирже = buy, продажа = sell."""
    is_buy = (side or "").lower() == "buy"
    category = "buy" if is_buy else "sell"
    with whale_alert_lock:
        whale_alert_buffer.append({"coin": coin, "category": category, "value": value, "chain": "ETH"})

def whale_tracker_loop():
    """Фоновый поток: опрашивает последние сделки по списку монет,
    шлёт алерт если одна сделка превышает WHALE_THRESHOLD_USD."""
    # один раз находим реальные тикеры Bybit для каждой монеты
    for coin in WHALE_COINS:
        whale_symbol_cache[coin] = resolve_whale_symbol(coin)
        time.sleep(0.3)

    while True:
        try:
            for coin in WHALE_COINS:
                sym = whale_symbol_cache.get(coin)
                if not sym:
                    continue
                trades = get_recent_trades(sym)
                seen = whale_seen_trades.setdefault(sym, set())
                for t in trades:
                    exec_id = t.get("execId") or t.get("i")
                    if not exec_id or exec_id in seen:
                        continue
                    seen.add(exec_id)
                    try:
                        price = float(t.get("price", 0))
                        size  = float(t.get("size", 0))
                    except:
                        continue
                    value = price * size
                    if value >= WHALE_THRESHOLD_USD:
                        send_whale_alert(coin, t.get("side", ""), price, size, value)
                if len(seen) > 500:
                    whale_seen_trades[sym] = set(list(seen)[-250:])
        except:
            pass
        time.sleep(WHALE_POLL_SECONDS)

trades_lock = threading.Lock()

def load_trades_data():
    if os.path.exists(TRADES_FILE):
        try:
            with open(TRADES_FILE, "r") as f:
                return json.load(f)
        except:
            pass
    return {"start_date": None, "open_positions": {}, "closed_trades": []}

def save_trades_data(data):
    save_json_file("trades.json", data)

def f_price(p):
    try:
        return float(p)
    except:
        return None

def is_non_tradable(ticker):
    """Индексы доминации (USDT.D, BTC.D и т.п.) — ими нельзя торговать, в журнал сделок не пишем."""
    return str(ticker).upper().endswith(".D")

def process_trade_signal(ticker, sig, price, tf="60"):
    if is_non_tradable(ticker):
        return
    """Обрабатывает LONG/SHORT сигнал: закрывает предыдущую позицию по тикеру+таймфрейму
    (если была) и открывает новую. Позиции 5м и 15м по одному тикеру независимы.
    Возвращает текст сравнения (используется только для внутреннего учёта / статистики,
    в чат в основном сообщении сигнала БОЛЬШЕ НЕ ВСТАВЛЯЕТСЯ — см. process_buffer)."""
    if sig not in ("LONG", "SHORT"):
        return None
    price_val = f_price(price)
    if price_val is None:
        return None

    pos_key = ticker + "_" + str(tf)

    with trades_lock:
        data = load_trades_data()
        if data["start_date"] is None:
            data["start_date"] = datetime.now().strftime("%d.%m.%Y")

        compare_text = None
        prev = data["open_positions"].get(pos_key)

        if prev is not None:
            prev_sig   = prev.get("signal")
            prev_price = prev.get("price")
            if prev_price:
                change_pct = (price_val - prev_price) / prev_price * 100
                if prev_sig == "LONG":
                    pnl_pct = change_pct
                else:
                    pnl_pct = -change_pct

                position_size = DEPOSIT * LEVERAGE
                fee_usd = position_size * (BYBIT_FEE_PCT / 100) * 2   # вход + выход
                is_same_direction = (prev_sig == sig)
                breakeven_note = ""

                # Реальный максимальный ход в пользу позиции (из отслеживания цен)
                mx = prev.get("max_price", prev_price)
                mn = prev.get("min_price", prev_price)
                if prev_sig == "LONG":
                    favorable_pct = (mx - prev_price) / prev_price * 100
                else:
                    favorable_pct = (prev_price - mn) / prev_price * 100

                if is_same_direction and favorable_pct >= BREAKEVEN_THRESHOLD_PCT:
                    # Цена реально ходила в плюс >= порога — стоп был в безубытке
                    pnl_usd = -fee_usd
                    breakeven_note = " (безубыток, макс ход +" + "{:.2f}".format(favorable_pct) + "%)"
                else:
                    pnl_usd = position_size * (pnl_pct / 100) - fee_usd
                    if favorable_pct > 0:
                        breakeven_note = " (макс ход +" + "{:.2f}".format(favorable_pct) + "%)"

                result_emoji = "&#9989;" if pnl_usd >= 0 else "&#10060;"
                reversal = " | &#128260; Разворот" if prev_sig != sig else ""

                compare_text = (
                    "&#8618; Пред: " + ("ЛОНГ" if prev_sig == "LONG" else "ШОРТ")
                    + " $" + str(prev_price)
                    + " (" + "{:+.2f}".format(pnl_pct) + "%, " + "{:+.2f}".format(pnl_usd) + "$ после комиссии" + breakeven_note + ") "
                    + result_emoji + reversal
                )

                data["closed_trades"].append({
                    "ticker": ticker,
                    "signal": prev_sig,
                    "open_price": prev_price,
                    "close_price": price_val,
                    "pnl_pct": pnl_pct,
                    "pnl_usd": pnl_usd,
                    "tf": str(tf),
                    "closed_at": datetime.now().isoformat()
                })
                # Ограничиваем историю последними 2000 сделками
                if len(data["closed_trades"]) > 2000:
                    data["closed_trades"] = data["closed_trades"][-2000:]

        data["open_positions"][pos_key] = {"signal": sig, "price": price_val, "tf": str(tf), "max_price": price_val, "min_price": price_val, "opened_at": datetime.now().isoformat()}
        save_trades_data(data)

    return compare_text

def process_return_signal(ticker, sig, price, tf="60"):
    if is_non_tradable(ticker):
        return
    """Возврат в канал как сигнал ЗАКРЫТИЯ противоположной позиции:
    RETURN_SHORT (импульс вверх выдохся) закрывает открытый LONG,
    RETURN_LONG (импульс вниз выдохся) закрывает открытый SHORT.
    Позиция закрывается с реальным P&L, новая не открывается.
    Работает в рамках того же таймфрейма (ключ ticker_tf).
    Возвращаемый текст используется только для внутреннего учёта / статистики,
    в чат в основном сообщении сигнала БОЛЬШЕ НЕ ВСТАВЛЯЕТСЯ — см. process_buffer."""
    if sig not in ("RETURN_LONG", "RETURN_SHORT"):
        return None
    price_val = f_price(price)
    if price_val is None:
        return None

    close_direction = "SHORT" if sig == "RETURN_LONG" else "LONG"
    pos_key = ticker + "_" + str(tf)

    with trades_lock:
        data = load_trades_data()
        prev = data["open_positions"].get(pos_key)
        if prev is None or prev.get("signal") != close_direction:
            return None

        prev_price = prev.get("price")
        if not prev_price:
            return None

        change_pct = (price_val - prev_price) / prev_price * 100
        pnl_pct = change_pct if close_direction == "LONG" else -change_pct

        position_size = DEPOSIT * LEVERAGE
        fee_usd = position_size * (BYBIT_FEE_PCT / 100) * 2
        pnl_usd = position_size * (pnl_pct / 100) - fee_usd

        result_emoji = "&#9989;" if pnl_usd >= 0 else "&#10060;"
        compare_text = (
            "&#128274; Закрыт " + ("ЛОНГ" if close_direction == "LONG" else "ШОРТ")
            + " $" + str(prev_price)
            + " (" + "{:+.2f}".format(pnl_pct) + "%, " + "{:+.2f}".format(pnl_usd) + "$ после комиссии) "
            + result_emoji
        )

        data["closed_trades"].append({
            "ticker": ticker,
            "signal": close_direction,
            "open_price": prev_price,
            "close_price": price_val,
            "pnl_pct": pnl_pct,
            "pnl_usd": pnl_usd,
            "closed_by": "return",
            "tf": str(tf),
            "closed_at": datetime.now().isoformat()
        })
        if len(data["closed_trades"]) > 2000:
            data["closed_trades"] = data["closed_trades"][-2000:]

        del data["open_positions"][pos_key]
        save_trades_data(data)

    return compare_text

def calc_stats(period_hours, tf_filter=None):
    with trades_lock:
        data = load_trades_data()
    trades = data.get("closed_trades", [])
    start_date = data.get("start_date", "—")

    cutoff = datetime.now().timestamp() - period_hours * 3600
    filtered = []
    for t in trades:
        try:
            ts = datetime.fromisoformat(t["closed_at"]).timestamp()
            if ts < cutoff:
                continue
            if tf_filter is not None and t.get("tf") != tf_filter:
                continue
            filtered.append(t)
        except:
            continue

    total = len(filtered)
    wins  = sum(1 for t in filtered if t["pnl_usd"] >= 0)
    losses = total - wins
    winrate = (wins / total * 100) if total > 0 else 0
    total_pnl = sum(t["pnl_usd"] for t in filtered)

    ret_trades = [t for t in filtered if t.get("closed_by") == "return"]
    ret_total  = len(ret_trades)
    ret_wins   = sum(1 for t in ret_trades if t["pnl_usd"] >= 0)
    ret_winrate = (ret_wins / ret_total * 100) if ret_total > 0 else 0
    ret_pnl    = sum(t["pnl_usd"] for t in ret_trades)

    return {
        "total": total,
        "wins": wins,
        "losses": losses,
        "winrate": winrate,
        "total_pnl": total_pnl,
        "ret_total": ret_total,
        "ret_winrate": ret_winrate,
        "ret_pnl": ret_pnl,
        "start_date": start_date
    }

def format_stats(period_name, period_hours, tf_filter=None):
    s = calc_stats(period_hours, tf_filter)
    line = "------------------------------"
    pnl_emoji = "&#128200;" if s["total_pnl"] >= 0 else "&#128201;"
    tf_note = " (" + TF_LABEL.get(tf_filter, tf_filter) + ")" if tf_filter else " (все ТФ)"
    text = (
        "&#128202; <b>СТАТИСТИКА — " + period_name + tf_note + "</b>\n"
        + line + "\n"
        + "Сделок: " + str(s["total"]) + "\n"
        + "&#9989; Профит: " + str(s["wins"]) + "  &#10060; Убыток: " + str(s["losses"]) + "\n"
        + "Винрейт: " + "{:.1f}".format(s["winrate"]) + "%\n"
        + pnl_emoji + " P&amp;L: " + "{:+.2f}".format(s["total_pnl"]) + "$\n"
        + "&#128274; Закрыто по возврату: " + str(s["ret_total"]) + " (винрейт " + "{:.1f}".format(s["ret_winrate"]) + "%, " + "{:+.2f}".format(s["ret_pnl"]) + "$)\n"
        + line + "\n"
        + "Депозит: $" + str(int(DEPOSIT)) + " | Плечо: x" + str(LEVERAGE) + " | Комиссия Bybit учтена (0.055% x2)\n"
        + "Статистика ведётся с: " + s["start_date"] + "\n"
        + line + "\n"
        + "<i>Usoltsev Signals</i>"
    )
    return text

# ═══════════════════════════════════════════════
# ТИКЕРЫ
# ═══════════════════════════════════════════════
RUSSIAN_TICKERS = ["LKOH", "SBER", "GAZP", "ROSN", "NVTK", "GMKN", "YNDX",
                   "TATN", "MAGN", "CHMF", "ALRS", "MTSS", "POLY", "PLZL"]

US_TICKERS = ["AAPL", "TSLA", "NVDA", "MSFT", "AMZN", "GOOGL", "META",
              "NFLX", "AMD", "INTC", "SPY", "QQQ", "BABA"]

def is_market_ticker(ticker):
    """Тикер российского или американского рынка (не крипта)."""
    t = str(ticker).upper()
    return any(t.startswith(r) for r in RUSSIAN_TICKERS) or any(t.startswith(u) for u in US_TICKERS)

def get_ticker_thread(ticker, tf="60"):
    t = ticker.upper()
    # Темы RU Market / US Market удалены 12.11.2026: сигналы по этим тикерам идут в General
    if any(t.startswith(r) for r in RUSSIAN_TICKERS) or any(t.startswith(u) for u in US_TICKERS):
        return THREAD_GENERAL
    return TF_TO_THREAD.get(str(tf))   # ТФ без своей темы -> General

# ═══════════════════════════════════════════════
# КРИПТО ДАННЫЕ
# ═══════════════════════════════════════════════
def get_crypto_prices():
    # Основной источник: CryptoCompare
    try:
        url = "https://min-api.cryptocompare.com/data/pricemultifull?fsyms=BTC&tsyms=USD"
        r = requests.get(url, timeout=10).json()
        raw = r["RAW"]
        price = raw["BTC"]["USD"]["PRICE"]
        change = raw["BTC"]["USD"]["CHANGEPCT24HOUR"]
        if price and price > 0:
            return {"price": price, "change": change}
    except:
        pass
    # Резерв: CoinGecko simple/price
    try:
        url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd&include_24hr_change=true"
        r = requests.get(url, timeout=10).json()
        btc = r.get("bitcoin", {})
        price = btc.get("usd", 0)
        change = btc.get("usd_24h_change", 0) or 0
        if price and price > 0:
            return {"price": price, "change": change}
    except:
        pass
    # Резерв 2: Bybit (у нас уже есть функция)
    try:
        p = get_bybit_price("BTCUSDT")
        if p:
            return {"price": p, "change": 0}
    except:
        pass
    return {"price": 0, "change": 0}

def get_btc_dominance():
    try:
        r = requests.get("https://api.coingecko.com/api/v3/global", timeout=10).json()
        time.sleep(2)
        return round(r["data"]["market_cap_percentage"]["btc"], 2)
    except:
        return 0

def get_altseason_index():
    try:
        time.sleep(3)
        url = "https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=50&page=1&price_change_percentage=7d"
        r = requests.get(url, timeout=15).json()
        btc_change = None
        for coin in r:
            if coin["id"] == "bitcoin":
                btc_change = coin.get("price_change_percentage_7d_in_currency", 0) or 0
                break
        if btc_change is None:
            return None
        count = 0
        total = 0
        for coin in r:
            if coin["id"] == "bitcoin":
                continue
            change = coin.get("price_change_percentage_7d_in_currency", None)
            if change is not None:
                total += 1
                if change > btc_change:
                    count += 1
        if total == 0:
            return None
        return round(count / total * 100)
    except:
        return None

def get_total3():
    try:
        time.sleep(2)
        r = requests.get("https://api.coingecko.com/api/v3/global", timeout=10).json()
        total = r["data"]["total_market_cap"]["usd"]
        btc_pct = r["data"]["market_cap_percentage"]["btc"] / 100
        eth_pct = r["data"]["market_cap_percentage"]["eth"] / 100
        total3 = total * (1 - btc_pct - eth_pct)
        total_change = r["data"]["market_cap_change_percentage_24h_usd"]
        return {"value": total3, "change": total_change}
    except:
        return {"value": 0, "change": 0}

# ═══════════════════════════════════════════════
# МАКРО ДАННЫЕ
# ═══════════════════════════════════════════════
def get_imoex():
    """Индекс Мосбиржи через официальный ISS API (Yahoo нестабилен с IMOEX.ME).
    Не гадаем имена колонок заранее — запрашиваем блок целиком и находим
    нужные поля по фактическому списку columns, который вернул MOEX."""
    try:
        url = "https://iss.moex.com/iss/engines/stock/markets/index/securities/IMOEX.json?iss.meta=off&iss.only=marketdata"
        r = requests.get(url, timeout=8).json()
        md = r.get("marketdata", {})
        cols = md.get("columns", [])
        rows = md.get("data", [])
        if not rows or not cols:
            return {"price": 0, "change": 0}

        row = rows[0]

        def col_idx(*names):
            for n in names:
                if n in cols:
                    return cols.index(n)
            return None

        price_i  = col_idx("CURRENTVALUE", "LASTVALUE")
        change_i = col_idx("LASTCHANGEPRC", "LASTCHANGEPRCNT", "CHANGE", "LASTTOPREVPRICE")

        price  = float(row[price_i])  if price_i  is not None and row[price_i]  is not None else 0
        change = float(row[change_i]) if change_i is not None and row[change_i] is not None else 0

        return {"price": round(price, 2), "change": round(change, 2)}
    except:
        return {"price": 0, "change": 0}

def get_traditional_prices():
    results = {}
    pairs = {
        "GC=F":      "gold",
        "BZ=F":      "brent",
        "DX-Y.NYB":  "dxy",
        "USDRUB=X":  "usdrub",
        "AED=X":     "aedusd",   # USD→AED (~3.6725). Было "AEDUSД=X" с кириллической Д — не работало
        "ES=F":      "es",
    }
    for symbol, key in pairs.items():
        try:
            url = "https://query1.finance.yahoo.com/v8/finance/chart/" + symbol + "?interval=1d&range=5d"
            headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
            r = requests.get(url, headers=headers, timeout=8).json()
            closes = r["chart"]["result"][0]["indicators"]["quote"][0]["close"]
            closes = [x for x in closes if x is not None]
            if len(closes) >= 2:
                price = closes[-1]
                prev = closes[-2]
                change = (price - prev) / prev * 100
            elif len(closes) == 1:
                price = closes[-1]
                change = 0
            else:
                price = 0
                change = 0
            results[key] = {"price": round(price, 4), "change": round(change, 2)}
        except:
            results[key] = {"price": 0, "change": 0}
    return results

def get_fear_greed():
    try:
        r = requests.get("https://api.alternative.me/fng/?limit=1", timeout=5).json()
        value = r["data"][0]["value"]
        label = r["data"][0]["value_classification"]
        return value + " - " + label
    except:
        return "N/A"

def get_news():
    sources = [
        "https://www.coindesk.com/arc/outboundfeeds/rss/",
        "https://cointelegraph.com/rss",
        "https://decrypt.co/feed",
    ]
    headlines = []
    for url in sources:
        if len(headlines) >= 3:
            break
        try:
            headers = {"User-Agent": "Mozilla/5.0"}
            r = requests.get(url, headers=headers, timeout=6)
            root = ET.fromstring(r.content)
            items = root.findall(".//item")
            for item in items[:2]:
                title = item.find("title")
                if title is not None and title.text:
                    text = title.text.strip()
                    if len(text) > 80:
                        text = text[:80] + "..."
                    headlines.append("- " + text)
                    if len(headlines) >= 3:
                        break
        except:
            continue
    return "\n".join(headlines) if headlines else "Новости временно недоступны"

# ═══════════════════════════════════════════════
# ОТПРАВКА В TELEGRAM
# ═══════════════════════════════════════════════
def send_telegram_long(text, thread_id=None, limit=3900):
    """Длинный текст — несколькими сообщениями, режем по пустым строкам (HTML-теги внутри
    абзацев не рвутся). Лимит Telegram — 4096 символов."""
    if len(text) <= limit:
        return send_telegram(text, thread_id)
    parts, cur = [], ""
    for block in text.split("\n\n"):
        cand = (cur + "\n\n" + block) if cur else block
        if len(cand) <= limit:
            cur = cand
            continue
        if cur:
            parts.append(cur)
        while len(block) > limit:
            cut = block.rfind("\n", 0, limit)
            cut = cut if cut > 0 else limit
            parts.append(block[:cut])
            block = block[cut:].lstrip("\n")
        cur = block
    if cur:
        parts.append(cur)
    ok = True
    for part in parts:
        ok = send_telegram(part, thread_id) and ok
    return ok

def send_telegram(text, thread_id=None):
    """Отправка сообщения в группу. Возвращает True/False.

    Таймаут здесь обязателен: без него зависший запрос к Telegram блокирует вызвавший
    фоновый поток НАВСЕГДА — и расписание замолкает целиком, без единой ошибки в чате.
    Ответ тоже разбираем: удалённая тема или вылетевший бот раньше просто не замечались."""
    url = "https://api.telegram.org/bot" + BOT_TOKEN + "/sendMessage"
    payload = {
        "chat_id": GROUP_CHAT_ID,
        "text": text,
        "parse_mode": "HTML"
    }
    if thread_id is not None:
        payload["message_thread_id"] = thread_id
    last = ""
    for attempt in (1, 2, 3):
        try:
            r = requests.post(url, json=payload, timeout=15)
            try:
                j = r.json()
            except:
                j = {}
            if j.get("ok"):
                return True
            last = str(j.get("description") or ("HTTP " + str(r.status_code)))[:200]
            # 400 — тема удалена или битая разметка, 403 — бота выгнали: повтор не поможет
            if r.status_code in (400, 403):
                break
        except Exception as e:
            last = type(e).__name__ + ": " + str(e)[:160]
        if attempt < 3:
            time.sleep(2 * attempt)
    print("[send_telegram] НЕ отправлено (thread_id=" + str(thread_id) + "): " + last, flush=True)
    beat("telegram_last_error", last)
    return False

def send_telegram_ex(text, thread_id=None, reply_to=None):
    """То же, что send_telegram, но возвращает message_id отправленного сообщения
    и умеет отвечать на сообщение (reply_to) — нужно для уведомлений о закрытии сигнала."""
    url = "https://api.telegram.org/bot" + BOT_TOKEN + "/sendMessage"
    payload = {"chat_id": GROUP_CHAT_ID, "text": text, "parse_mode": "HTML"}
    if thread_id is not None:
        payload["message_thread_id"] = thread_id
    if reply_to:
        payload["reply_parameters"] = {"message_id": reply_to, "allow_sending_without_reply": True}
    try:
        r = requests.post(url, json=payload, timeout=15).json()
        return r.get("result", {}).get("message_id")
    except:
        return None

# ═══════════════════════════════════════════════
# БУФЕР СИГНАЛОВ
# ═══════════════════════════════════════════════
def process_buffer():
    global signal_buffer, buffer_timer

    with buffer_lock:
        if not signal_buffer:
            return
        signals = signal_buffer.copy()
        signal_buffer = []
        buffer_timer = None

    # Пробои не публикуем в Telegram (решили по итогам 3 недель наблюдений) —
    # индикатор их по-прежнему считает, просто не шлём в чат
    SKIP_SIGNALS = ("BREAKOUT_UP", "BREAKOUT_DOWN")
    signals = [s for s in signals if s.get("signal", "") not in SKIP_SIGNALS]

    if not signals:
        return

    # Сигналы разных таймфреймов приходят одновременно (закрытие 4ч совпадает с 2ч/1ч/30м),
    # поэтому раскладываем их по темам и шлём отдельным сообщением в каждую.
    groups = {}
    for s in signals:
        s_ticker = s.get("ticker", "")
        s_tf     = str(s.get("tf", "60"))
        tid = get_ticker_thread(s_ticker, s_tf)
        # Сигналы связки идут в свою тему ("SV" + ТФ), чтобы не смешиваться с сигналами совпадения
        if signal_src(s) == "SV" and not is_market_ticker(s_ticker):
            tid = TF_TO_THREAD.get("SV" + s_tf)
        # Сигналы Strike — в тему "ST" + ТФ (нет темы -> General)
        if signal_src(s) == "ST" and not is_market_ticker(s_ticker):
            tid = TF_TO_THREAD.get("ST" + s_tf)
        # Крипто-сигнал не из PUBLISH_SRC: только в журнал, без сообщения в чат
        if not is_market_ticker(s_ticker) and signal_src(s) not in PUBLISH_SRC:
            try:
                process_trade_signal(s_ticker, s.get("signal", ""), s.get("price", ""), s_tf)
                process_return_signal(s_ticker, s.get("signal", ""), s.get("price", ""), s_tf)
            except:
                pass
            continue
        groups.setdefault(tid, []).append(s)
    for tid, group in groups.items():
        try:
            send_signal_group(group, tid)
        except:
            pass

def send_signal_group(signals, thread_id):
    line = "------------------------------"
    signals_header = ""
    # Анализ пакета Strike: общая картина (BTC, синхронность, новости) + по 2–3 строки на монету + Claude
    try:
        pack = analyze_pack(signals)
    except Exception as e:
        print("analyze_pack error:", e)
        pack = {"head": [], "per": {}}
    analyses = pack["per"]
    for s_idx, s in enumerate(signals):
        sig    = s.get("signal", "")
        ticker = s.get("ticker", "")
        price  = s.get("price", "")

        if sig == "LONG":
            emoji    = "&#128994;"   # 🟢
            sig_text = "ЛОНГ"
        elif sig == "SHORT":
            emoji    = "&#128308;"   # 🔴
            sig_text = "ШОРТ"
        elif sig == "BREAKOUT_UP":
            emoji    = "&#128640;"   # 🚀
            sig_text = "ПРОБОЙ ВВЕРХ"
        elif sig == "BREAKOUT_DOWN":
            emoji    = "&#128315;"   # 🔻
            sig_text = "ПРОБОЙ ВНИЗ"
        elif sig == "RETURN_LONG":
            emoji    = "&#128260;"   # 🔄
            sig_text = "ВОЗВРАТ ЛОНГ"
        elif sig == "RETURN_SHORT":
            emoji    = "&#128260;"   # 🔄
            sig_text = "ВОЗВРАТ ШОРТ"
        else:
            emoji    = "&#9898;"     # ⚪
            sig_text = sig or "СИГНАЛ"

        sig_tf = str(s.get("tf", "60"))
        src_txt = ""
        is_cf = signal_src(s) == "CF"
        is_sv = signal_src(s) == "SV"
        is_st = signal_src(s) == "ST"
        if signal_src(s) in ("UT", "UTBOT", "UT_BOT"):
            src_txt = "  · UT Bot " + TF_LABEL.get(sig_tf, sig_tf)
        elif is_cf:
            src_txt = "  · Совпадение " + TF_LABEL.get(sig_tf, sig_tf)
        elif is_sv:
            src_txt = "  · Связка " + TF_LABEL.get(sig_tf, sig_tf)
        elif is_st:
            src_txt = "  · Strike " + TF_LABEL.get(sig_tf, sig_tf)
        signals_header += emoji + " <b>" + sig_text + " - " + ticker + "</b>  $" + str(price) + src_txt + "\n"
        if is_cf:
            signals_header += ("UT Bot + SMA10 + EMA50 + MACD в одну сторону.\n"
                               "Держать до совпадения в обратную сторону; противоположная позиция закрывается.\n")
        if is_sv:
            signals_header += "Отбой от канала + UT Bot + MACD + разворот RSI.\n"
        if is_st:
            an_text, an_data = analyses.get(s_idx, (None, None))
            if an_text:
                signals_header += an_text
                log_signal_score(ticker, sig, sig_tf, price, {k: v for k, v in an_data.items() if k != "claude_ctx"})
            if len(signals) > 1 and s_idx < len(signals) - 1:
                signals_header += "\n"

        # USDT.D — инверсный индикатор: рост доминации стейблов = давление на крипту
        if "USDT.D" in ticker.upper():
            if sig == "LONG":
                signals_header += "&#9888; инверсия: рост USDT.D = давление на крипту\n"
            elif sig == "SHORT":
                signals_header += "&#9888; инверсия: падение USDT.D = поддержка крипты\n"

        target = s.get("target", "")
        stop   = s.get("stop", "")
        if target and stop:
            try:
                target_f = float(target)
                stop_f   = float(stop)
                signals_header += (
                    "&#127919; Цель: $" + "{:.6g}".format(target_f)
                    + "  &#128721; Стоп: $" + "{:.6g}".format(stop_f) + "\n"
                )
            except:
                pass

        # Пишут в trades.json (для /stats24h, /statsweek, /statsmonth) — в чат не выводится
        journal_tf = (cf_journal_tf(sig_tf) if is_cf else
                      "SV" + sig_tf if is_sv else
                      "ST" + sig_tf if is_st else sig_tf)
        process_trade_signal(ticker, sig, price, journal_tf)
        process_return_signal(ticker, sig, price, journal_tf)

    signal_count = len(signals)
    head_txt = ("\n".join(pack["head"]) + "\n" + line + "\n") if pack.get("head") else ""
    if signal_count > 1:
        text = (
            "&#9889; <b>ПАКЕТ СИГНАЛОВ (" + str(signal_count) + ")</b>\n"
            + line + "\n"
            + head_txt
            + signals_header
            + line + "\n"
            + "<i>Usoltsev Signals</i>"
        )
    else:
        text = (
            signals_header
            + (line + "\n" + "\n".join(pack["head"]) + "\n" if pack.get("head") else "")
            + line + "\n"
            + "<i>Usoltsev Signals</i>"
        )
    # пакет — всегда ОДНО сообщение (при перерасходе лимита убираем второстепенные строки)
    send_telegram(fit_telegram(text), thread_id)

# ═══════════════════════════════════════════════
# ФОРМАТИРОВАНИЕ
# ═══════════════════════════════════════════════
def format_total3(value):
    if value >= 1_000_000_000_000:
        return "{:.2f}T".format(value / 1_000_000_000_000)
    elif value >= 1_000_000_000:
        return "{:.2f}B".format(value / 1_000_000_000)
    else:
        return "{:.2f}M".format(value / 1_000_000)

def format_altseason(value):
    if value is None:
        return "N/A"
    if value >= 75:
        return str(value) + " - Альтсезон"
    elif value >= 50:
        return str(value) + " - Нейтрально"
    elif value >= 25:
        return str(value) + " - Ближе к BTC"
    else:
        return str(value) + " - Сезон BTC"

# ═══════════════════════════════════════════════
# ДАЙДЖЕСТ
# ═══════════════════════════════════════════════
def daily_report():
    btc    = get_crypto_prices()
    btc_d  = get_btc_dominance()
    total3 = get_total3()
    altseason = get_altseason_index()
    trad   = get_traditional_prices()
    fg     = get_fear_greed()
    news   = get_news()

    btc_price  = btc.get("price", 0) or 0
    btc_change = btc.get("change", 0) or 0

    gold   = trad.get("gold",   {})
    brent  = trad.get("brent",  {})
    dxy    = trad.get("dxy",    {})
    usdrub = trad.get("usdrub", {})
    aedusd = trad.get("aedusd", {})
    es     = trad.get("es",     {})
    imoex  = get_imoex()

    gold_price   = gold.get("price", 0) or 0
    gold_change  = gold.get("change", 0) or 0
    brent_price  = brent.get("price", 0) or 0
    brent_change = brent.get("change", 0) or 0
    dxy_price    = dxy.get("price", 0) or 0
    dxy_change   = dxy.get("change", 0) or 0
    rub_price    = usdrub.get("price", 0) or 0
    rub_change   = usdrub.get("change", 0) or 0
    aed_price    = aedusd.get("price", 3.6725) or 3.6725
    aed_change   = aedusd.get("change", 0) or 0
    es_price     = es.get("price", 0) or 0
    es_change    = es.get("change", 0) or 0
    imoex_price  = imoex.get("price", 0) or 0
    imoex_change = imoex.get("change", 0) or 0
    rub_aed      = round(rub_price / aed_price, 2) if aed_price > 0 else 0
    total3_val    = total3.get("value", 0) or 0
    total3_change = total3.get("change", 0) or 0

    now = now_local()
    hour = now.hour
    if hour < 12:
        greeting = "&#9728; <b>УТРЕННИЙ ДАЙДЖЕСТ</b>"
    elif hour < 17:
        greeting = "&#127774; <b>ДНЕВНОЙ ДАЙДЖЕСТ</b>"
    else:
        greeting = "&#127762; <b>ВЕЧЕРНИЙ ДАЙДЖЕСТ</b>"

    line = "------------------------------"
    text = (
        greeting + "\n"
        + now.strftime("%d.%m.%Y  %H:%M") + " " + DUBAI_LABEL + "\n"
        + line + "\n"
        + "&#129377; <b>КРИПТО</b>\n"
        + "BTC: $" + "{:,.0f}".format(btc_price) + " (" + "{:+.2f}".format(btc_change) + "%)\n"
        + "BTC.D: " + "{:.2f}".format(btc_d) + "%\n"
        + "Total3: " + format_total3(total3_val) + " (" + "{:+.2f}".format(total3_change) + "%)\n"
        + "Альтсезон (7d): " + format_altseason(altseason) + "\n"
        + line + "\n"
        + "&#127758; <b>МАКРО</b>\n"
        + "DXY: " + "{:.2f}".format(dxy_price) + " (" + "{:+.2f}".format(dxy_change) + "%)\n"
        + "&#129351; Золото: $" + "{:,.2f}".format(gold_price) + " (" + "{:+.2f}".format(gold_change) + "%)\n"
        + "&#128738; Нефть Brent: $" + "{:.2f}".format(brent_price) + " (" + "{:+.2f}".format(brent_change) + "%)\n"
        + "&#127950; ES1!: $" + "{:,.2f}".format(es_price) + " (" + "{:+.2f}".format(es_change) + "%)\n"
        + "&#127479;&#127482; IMOEX: " + "{:,.2f}".format(imoex_price) + " (" + "{:+.2f}".format(imoex_change) + "%)\n"
        + line + "\n"
        + "&#128178; <b>ВАЛЮТЫ</b>\n"
        + "USD/RUB: " + "{:.2f}".format(rub_price) + " (" + "{:+.2f}".format(rub_change) + "%)\n"
        + "USD/AED: " + "{:.4f}".format(aed_price) + " (" + "{:+.2f}".format(aed_change) + "%)\n"
        + "AED/RUB: " + "{:.2f}".format(rub_aed) + "\n"
        + line + "\n"
        + "&#128240; <b>НОВОСТИ</b>\n"
        + news + "\n"
        + line + "\n"
        + "&#128561; <b>Индекс страха/жадности:</b> " + fg + "\n"
        + line + "\n"
        + "<i>Usoltsev Signals</i>"
    )
    send_telegram(text, THREAD_GENERAL)

# ═══════════════════════════════════════════════
# РОУТЫ
# ═══════════════════════════════════════════════
@app.route("/test_morning")
def test_morning():
    daily_report()
    return "Дайджест отправлен!", 200

@app.route("/test_signal")
def test_signal():
    with buffer_lock:
        signal_buffer.append({"signal": "LONG", "ticker": "BTCUSD", "price": "75000", "tf": "60"})
    process_buffer()
    return "Тестовый сигнал отправлен!", 200

@app.route("/test_whale")
def test_whale():
    send_whale_alert("BTC", "Buy", 65000, 1.5, 97500)
    flush_whale_alerts()
    return "Тестовый китовый алерт отправлен (сводкой)!", 200

@app.route("/test_bybit_raw")
def test_bybit_raw():
    """Честная диагностика связи с Bybit: ОДИН запрос на тикер BTCUSDT (без резолвера,
    без цикла по 24 монетам, без try/except-заглушек). Показывает точный HTTP-статус,
    заголовки ответа и тело — чтобы отличить geo-block, rate-limit, таймаут или
    настоящую пустоту в ответе."""
    report = {}

    # 1) Тикеры (тот же эндпоинт, что использует resolve_whale_symbol)
    try:
        url = "https://api.bybit.com/v5/market/tickers?category=linear&symbol=BTCUSDT"
        resp = requests.get(url, timeout=10)
        report["tickers_http_status"] = resp.status_code
        report["tickers_headers_sample"] = {
            "content-type": resp.headers.get("content-type"),
            "cf-ray": resp.headers.get("cf-ray"),          # если есть — запрос дошёл до Cloudflare Bybit
            "x-bapi-limit": resp.headers.get("x-bapi-limit"),
        }
        report["tickers_raw_text_first_500"] = resp.text[:500]
        try:
            report["tickers_json"] = resp.json()
        except Exception as e:
            report["tickers_json_parse_error"] = str(e)
    except requests.exceptions.Timeout:
        report["tickers_error"] = "TIMEOUT — запрос не получил ответ за 10 секунд (похоже на geo-block/фаервол)"
    except requests.exceptions.ConnectionError as e:
        report["tickers_error"] = "CONNECTION ERROR: " + str(e)
    except Exception as e:
        report["tickers_error"] = "OTHER: " + type(e).__name__ + ": " + str(e)

    # 2) Kline (тот же эндпоинт, что использует get_hourly_klines)
    try:
        url2 = "https://api.bybit.com/v5/market/kline?category=linear&symbol=BTCUSDT&interval=60&limit=3"
        resp2 = requests.get(url2, timeout=10)
        report["kline_http_status"] = resp2.status_code
        report["kline_raw_text_first_500"] = resp2.text[:500]
        try:
            report["kline_json"] = resp2.json()
        except Exception as e:
            report["kline_json_parse_error"] = str(e)
    except requests.exceptions.Timeout:
        report["kline_error"] = "TIMEOUT — запрос не получил ответ за 10 секунд (похоже на geo-block/фаервол)"
    except requests.exceptions.ConnectionError as e:
        report["kline_error"] = "CONNECTION ERROR: " + str(e)
    except Exception as e:
        report["kline_error"] = "OTHER: " + type(e).__name__ + ": " + str(e)

    # 3) Внешний IP контейнера Railway — если Bybit блокирует по гео, полезно знать откуда вообще стучимся
    try:
        ip_resp = requests.get("https://api.ipify.org?format=json", timeout=6)
        report["outbound_ip"] = ip_resp.json().get("ip")
    except Exception as e:
        report["outbound_ip_error"] = str(e)

    return json.dumps(report, indent=2, ensure_ascii=False, default=str), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/test_volume")
def test_volume():
    """Разовый принудительный проход по всем монетам без ожидания и БЕЗ учёта
    гистерезиса — полезно для проверки что запрос к Bybit kline работает."""
    report = []
    for coin in WHALE_COINS:
        sym = whale_symbol_cache.get(coin) or resolve_whale_symbol(coin)
        whale_symbol_cache[coin] = sym
        if not sym:
            report.append({"coin": coin, "error": "symbol not resolved"})
            continue
        rows = get_hourly_klines(sym, VOL_AVG_BARS + 2)
        if len(rows) < VOL_AVG_BARS + 2:
            report.append({"coin": coin, "symbol": sym, "error": "not enough klines", "got": len(rows)})
            continue
        last_closed = rows[1]
        avg_rows = rows[2:2 + VOL_AVG_BARS]
        try:
            cur_vol = float(last_closed[5])
            avg_vol = sum(float(r[5]) for r in avg_rows) / len(avg_rows) if avg_rows else 0
            ratio = cur_vol / avg_vol if avg_vol > 0 else 0
        except Exception as e:
            report.append({"coin": coin, "symbol": sym, "error": str(e)})
            continue
        report.append({"coin": coin, "symbol": sym, "ratio": round(ratio, 2)})
    return json.dumps(report, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/test_volume_loop_once")
def test_volume_loop_once():
    """Выполняет РОВНО ту же логику, что один проход volume_alert_loop —
    но синхронно, БЕЗ try/except, и с реальной отправкой в Telegram (THREAD_VOLUME),
    полностью игнорируя гистерезис (для теста считаем все монеты 'armed').
    Если тут будет исключение — оно вылезет прямо в браузер как traceback,
    а не потеряется в фоновом потоке."""
    hits = []
    debug_rows = []
    for coin in WHALE_COINS:
        sym = whale_symbol_cache.get(coin) or resolve_whale_symbol(coin)
        whale_symbol_cache[coin] = sym
        if not sym:
            debug_rows.append({"coin": coin, "skip": "symbol not resolved"})
            continue
        rows = get_hourly_klines(sym, VOL_AVG_BARS + 2)
        if len(rows) < VOL_AVG_BARS + 2:
            debug_rows.append({"coin": coin, "symbol": sym, "skip": "not enough klines", "got": len(rows)})
            continue
        last_closed = rows[1]
        avg_rows = rows[2:2 + VOL_AVG_BARS]
        if len(avg_rows) < VOL_AVG_BARS:
            debug_rows.append({"coin": coin, "symbol": sym, "skip": "not enough avg_rows"})
            continue
        cur_vol = float(last_closed[5])
        cur_close = float(last_closed[4])
        cur_open = float(last_closed[1])
        avg_vol = sum(float(r[5]) for r in avg_rows) / len(avg_rows)
        if avg_vol <= 0:
            debug_rows.append({"coin": coin, "symbol": sym, "skip": "avg_vol <= 0"})
            continue
        ratio = cur_vol / avg_vol
        debug_rows.append({"coin": coin, "symbol": sym, "ratio": round(ratio, 2)})
        if ratio >= VOL_ALERT_RATIO:
            cur_vol_usd = cur_vol * cur_close
            avg_vol_usd = avg_vol * cur_close
            is_green = cur_close >= cur_open
            hits.append((coin, ratio, cur_vol_usd, avg_vol_usd, is_green))

    sent = False
    if hits:
        hits.sort(key=lambda h: h[1], reverse=True)
        lines = []
        for coin, ratio, cur_usd, avg_usd, is_green in hits:
            dir_emoji = "&#128994;" if is_green else "&#128308;"
            lines.append(
                dir_emoji + " <b>" + coin + "</b>: объём ×" + "{:.1f}".format(ratio) + " к среднему\n"
                + "   Текущий: $" + "{:,.0f}".format(cur_usd) + " | Средний: $" + "{:,.0f}".format(avg_usd)
            )
        line = "------------------------------"
        text = (
            "&#128202; <b>ВСПЛЕСК ОБЪЁМА (1ч) [ТЕСТ]</b>\n"
            + line + "\n"
            + "\n".join(lines) + "\n"
            + line + "\n"
            + "<i>Usoltsev Signals</i>"
        )
        send_telegram(text, THREAD_VOLUME)
        sent = True

    return json.dumps({
        "sent_to_telegram": sent,
        "hits_count": len(hits),
        "thread_id_used": THREAD_VOLUME,
        "per_coin": debug_rows
    }, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/test_claude_key")
def test_claude_key():
    """Честная диагностика ключа Anthropic: минимальный вызов API (без свечей, без
    промпта анализа) — только чтобы проверить, что ключ авторизуется и модель отвечает."""
    text, error = call_claude_opus(
        "Ты — тестовый ассистент.",
        "Ответь одним словом: 'работает'.",
        max_tokens=20
    )
    return json.dumps({
        "key_is_set": bool(ANTHROPIC_API_KEY),
        "model": CLAUDE_MODEL,
        "success": error is None,
        "response_text": text,
        "error": error
    }, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/test_btc_analysis")
def test_btc_analysis():
    """Разовый принудительный запуск полного BTC-анализа с реальной отправкой в
    Telegram (тема General) — не дожидаясь 8 часов. Полезно для проверки всего
    пайплайна целиком: свечи -> метрики -> промпт -> Opus -> отправка."""
    do_send = request.args.get("send") == "1"
    slot = request.args.get("slot")   # tokyo | london | ny
    text, error = run_btc_analysis(send=do_send, slot=slot)
    return json.dumps({
        "sent_to_telegram": do_send and error is None,
        "error": error,
        "preview": text if text else None
    }, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/send_ticker_list")
def send_ticker_list():
    """Отправляет в тему Ask Analysis столбиком список доступных для запроса
    тикеров: крипто (WHALE_COINS — те же 24 монеты, что и в whale/volume модулях,
    в теории можно запросить и любой другой перпетуал Bybit, но эти проверенно
    резолвятся) отдельной группой, акции xStocks отдельной группой."""
    lines = []
    lines.append("&#128203; <b>Доступные тикеры для Ask Analysis</b>")
    lines.append("------------------------------")
    lines.append("&#129377; <b>Крипто (Bybit перпетуалы):</b>")
    for coin in WHALE_COINS:
        lines.append("• " + coin)
    lines.append("")
    lines.append("&#128200; <b>Акции (xStocks, спот):</b>")
    for stock in sorted(XSTOCKS_TICKERS):
        lines.append("• " + stock)
    lines.append("------------------------------")
    lines.append("<i>Можно запросить и другие крипто-тикеры, которых нет в списке "
                  "выше — если они торгуются на Bybit как перпетуал, бот попробует "
                  "их найти автоматически. Формат: ТИКЕР ТАЙМФРЕЙМ, например "
                  "'fartcoinusdt 4h' или 'aapl 1d'.</i>")
    text = "\n".join(lines)
    send_telegram(text, THREAD_ASK_ANALYSIS)
    return "Список отправлен в тему Ask Analysis", 200

@app.route("/test_ask_analysis")
def test_ask_analysis():
    """Разовый ручной тест модуля Ask Analysis через query-параметр ?q=,
    например /test_ask_analysis?q=fartcoinusdt 4h — обходит cooldown и шлёт
    результат прямо в тему Ask Analysis."""
    q = request.args.get("q", "fartcoinusdt 4h")
    global _ask_analysis_last_ts
    with _ask_analysis_lock:
        _ask_analysis_last_ts = 0   # обход cooldown для ручного теста
    ok, error = run_ask_analysis(q)
    return json.dumps({"query": q, "ok": ok, "error": error}, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/test_flush_whale")
def test_flush_whale():
    """Принудительно сбросить накопленный буфер прямо сейчас, не дожидаясь запланированного времени."""
    n = len(whale_alert_buffer)
    flush_whale_alerts()
    return "Сброшено записей: " + str(n), 200

@app.route("/test_onchain")
def test_onchain():
    """Диагностика: запускает один цикл сканирования сразу и показывает что реально
    произошло (без try/except pass — чтобы увидеть настоящие ошибки, если они есть)."""
    report = {}

    report["etherscan_key_set"] = bool(ETHERSCAN_API_KEY)
    report["solscan_key_set"] = bool(SOLSCAN_API_KEY)

    try:
        refresh_onchain_universe()
        report["universe_eth_count"] = len(onchain_universe.get("eth", {}))
        report["universe_sol_count"] = len(onchain_universe.get("sol", {}))
        report["universe_eth_sample"] = list(onchain_universe.get("eth", {}).items())[:3]
        report["universe_sol_sample"] = list(onchain_universe.get("sol", {}).items())[:3]
    except Exception as e:
        report["universe_error"] = str(e)

    # Пробуем один реальный запрос к Etherscan (WBTC — стабильный, всегда есть в FIXED_ETH_TOKENS)
    try:
        wbtc_addr, wbtc_dec = FIXED_ETH_TOKENS["WBTC"]
        url = ("https://api.etherscan.io/v2/api?chainid=" + str(ETH_CHAIN_ID)
               + "&module=account&action=tokentx&contractaddress=" + wbtc_addr
               + "&sort=desc&page=1&offset=3&apikey=" + str(ETHERSCAN_API_KEY))
        r = requests.get(url, timeout=10).json()
        report["etherscan_test_status"] = r.get("status")
        report["etherscan_test_message"] = r.get("message")
        result = r.get("result")
        report["etherscan_test_result_sample"] = result[:1] if isinstance(result, list) else result
    except Exception as e:
        report["etherscan_test_error"] = str(e)

    # Пробуем один реальный запрос к Solscan
    try:
        sol_sample = list(onchain_universe.get("sol", {}).items())
        if sol_sample:
            sym, info = sol_sample[0]
            url = ("https://pro-api.solscan.io/v2.0/token/transfer?address=" + info["contract"]
                   + "&page=1&page_size=3&sort_by=block_time&sort_order=desc")
            headers = {"token": SOLSCAN_API_KEY}
            r = requests.get(url, headers=headers, timeout=10).json()
            report["solscan_test_symbol"] = sym
            report["solscan_test_response"] = r
        else:
            report["solscan_test_note"] = "нет ни одного Solana-токена в universe для теста"
    except Exception as e:
        report["solscan_test_error"] = str(e)

    return json.dumps(report, indent=2, ensure_ascii=False, default=str), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/webhook", methods=["POST"])
def webhook():
    global signal_buffer, buffer_timer

    try:
        if request.content_type and "application/json" in request.content_type:
            data = request.json or {}
        else:
            raw = request.data.decode("utf-8")
            try:
                data = json.loads(raw)
            except:
                data = {"signal": raw, "ticker": "", "price": "", "tf": "60"}
    except:
        data = {}

    with buffer_lock:
        signal_buffer.append(data)
        if buffer_timer is None:
            t = threading.Timer(BUFFER_SECONDS, process_buffer)
            t.daemon = True
            t.start()
            buffer_timer = t

    return "OK", 200

# ═══════════════════════════════════════════════
# TELEGRAM BOT COMMANDS (webhook на входящие сообщения)
# ═══════════════════════════════════════════════
# Дедупликация апдейтов Telegram: если webhook не успевает ответить достаточно
# быстро (например, пока в фоне рисуется график), Telegram может повторно
# прислать ТОТ ЖЕ update_id — без защиты это приводило к цепочке дублирующихся
# ответов (в т.ч. дублей "слишком частые запросы"). Небольшой set с капом —
# этого достаточно, повторы приходят в течение секунд-минут, не часов.
_seen_update_ids = set()
_seen_update_ids_lock = threading.Lock()

@app.route("/telegram_updates", methods=["POST"])
def telegram_updates():
    try:
        update = request.json or {}
    except:
        update = {}

    update_id = update.get("update_id")
    if update_id is not None:
        with _seen_update_ids_lock:
            if update_id in _seen_update_ids:
                return "OK", 200   # уже обработан — тихо игнорируем повтор
            _seen_update_ids.add(update_id)
            if len(_seen_update_ids) > 2000:
                _seen_update_ids.clear()

    msg = update.get("message") or update.get("channel_post")
    if not msg:
        return "OK", 200

    text      = (msg.get("text") or "").strip()
    thread_id = msg.get("message_thread_id")
    tf_filter = THREAD_TO_TF.get(thread_id)  # None если тема не привязана к ТФ (например General)
    # "/statsmonth cf" — статистика только по сигналам совпадения, "/statsmonth ut" — только UT Bot этой темы
    _stat_args = [a.lower() for a in text.split()[1:]]
    if text.startswith("/stats") and "ut" not in _stat_args:
        if tf_filter in ("240", "720"):
            tf_filter = cf_journal_tf(tf_filter)   # в темах 4ч и 12ч по умолчанию — опубликованные сигналы совпадения
        elif "cf" in _stat_args:
            tf_filter = CF_JOURNAL_TF

    if text.startswith("/stats24h"):
        send_telegram(format_stats("24 ЧАСА", 24, tf_filter), thread_id)
    elif text.startswith("/statsweek"):
        send_telegram(format_stats("НЕДЕЛЯ", 24 * 7, tf_filter), thread_id)
    elif text.startswith("/statsmonth"):
        send_telegram(format_stats("МЕСЯЦ", 24 * 30, tf_filter), thread_id)
    elif text.startswith("/forecaststats"):
        parts = text.split()
        days = 30
        if len(parts) > 1 and parts[1].isdigit():
            days = max(1, min(int(parts[1]), 180))
        send_telegram(format_forecast_report(days), thread_id)
    elif text.startswith("/whalestats"):
        if not WHALES_ENABLED:
            send_telegram("Отслеживание китов отключено.", thread_id)
            return "ok", 200
        parts = text.split()
        days = 30
        if len(parts) > 1 and parts[1].isdigit():
            days = max(1, min(int(parts[1]), 90))
        send_telegram(format_whale_journal_report(days), thread_id)
    elif thread_id == THREAD_ASK_ANALYSIS and not text.startswith("/"):
        # Любое сообщение (не команда) в теме Ask Analysis трактуется как запрос
        # на анализ. Запускаем в отдельном потоке, чтобы не блокировать webhook
        # Telegram (рисование графика + вызов API может занять несколько секунд).
        def _run():
            ok, err = run_ask_analysis(text)
            if not ok and err:
                send_telegram("&#9888; " + err, THREAD_ASK_ANALYSIS)
        threading.Thread(target=_run, daemon=True).start()

    return "OK", 200

@app.route("/set_telegram_webhook")
def set_telegram_webhook():
    webhook_url = "https://usoltsev-webhook-production.up.railway.app/telegram_updates"
    tg_url = "https://api.telegram.org/bot" + BOT_TOKEN + "/setWebhook"
    r = requests.post(tg_url, json={"url": webhook_url})
    return r.text, 200

@app.route("/")
def index():
    return "Webhook работает!", 200

def flush_whale_alerts():
    """Раз в 30 минут: группируем накопленные записи по монете и считаем net-баланс
    (накопление - продажа) в один компактный вывод на строку — вариант А форматирования.
    transfer (кошелёк-кошелёк) не входит ни в net, ни в счётчики сделок — слишком шумный
    и не несёт сигнала покупки/продажи, но продолжает учитываться в coin_total,
    чтобы сортировка монет по общему объёму не менялась резко.
    Без привязки к конкретной бирже — данные идут из сети Ethereum по контракту токена,
    не по конкретному известному адресу."""
    with whale_alert_lock:
        entries = whale_alert_buffer.copy()
        whale_alert_buffer.clear()

    # Журнал китов: замер по всем монетам за окно (в фоне — там запросы цен)
    threading.Thread(target=whale_journal_record, args=(entries,), daemon=True).start()
    if not entries:
        return

    # coin -> {"buy": [value,...], "sell": [...], "transfer": [...], "chain": "ETH"}
    grouped = {}
    for e in entries:
        coin = e.get("coin", "?")
        cat  = e.get("category", "transfer")
        val  = e.get("value", 0) or 0
        chain = e.get("chain", "ETH")
        g = grouped.setdefault(coin, {"buy": [], "sell": [], "transfer": [], "chain": chain})
        if cat not in ("buy", "sell", "transfer"):
            cat = "transfer"
        g[cat].append(val)

    # сортировка монет по суммарному объёму (buy+sell+transfer), по убыванию
    def coin_total(coin):
        g = grouped[coin]
        return sum(g["buy"]) + sum(g["sell"]) + sum(g["transfer"])

    coins_sorted = sorted(grouped.keys(), key=coin_total, reverse=True)

    # Вариант А: одна компактная строка на монету с net-балансом (накопление - продажа).
    # transfer (кошелёк-кошелёк) по-прежнему не входит в net и в счётчики — слишком шумный
    # и не несёт сигнала покупки/продажи, но участвует в coin_total для сортировки монет.
    # Эмодзи в начале строки — какая сторона перевесила, в скобках — счётчик сделок
    # с каждой стороны (buyN🟢/sellN🔴).
    lines = []
    for coin in coins_sorted:
        g = grouped[coin]
        buy_vals  = g["buy"]
        sell_vals = g["sell"]
        if not buy_vals and not sell_vals:
            continue   # у монеты были только transfer-события — в сводке не показываем вообще

        buy_sum  = sum(buy_vals)
        sell_sum = sum(sell_vals)
        buy_cnt  = len(buy_vals)
        sell_cnt = len(sell_vals)
        net = buy_sum - sell_sum

        if net > 0:
            net_emoji = "&#128994;"   # 🟢 накопление перевесило
        elif net < 0:
            net_emoji = "&#128308;"   # 🔴 продажа перевесила
        else:
            net_emoji = "&#128993;"   # 🟡 равновесие

        parts = []
        if buy_cnt:
            parts.append(str(buy_cnt) + "&#128994;")
        if sell_cnt:
            parts.append(str(sell_cnt) + "&#128308;")
        counts_str = " / ".join(parts)

        lines.append(
            net_emoji + " <b>" + coin + "</b>: " + "{:+,.0f}".format(net) + "$"
            + "  (" + counts_str + ")"
        )

    line = "------------------------------"
    total_events = sum(1 for e in entries if e.get("category") in ("buy", "sell"))
    if total_events == 0:
        return   # все события за это окно оказались transfer — сводку не шлём вообще
    event_word = "событие" if total_events == 1 else ("событий" if total_events == 1 or total_events >= 5 or (11 <= total_events % 100 <= 14) else "события")
    text = (
        "&#128011; <b>КИТОВАЯ СВОДКА</b> (" + str(total_events) + " " + event_word + ")\n"
        + line + "\n"
        + "\n".join(lines) + "\n"
        + line + "\n"
        + "<i>Usoltsev Signals</i>"
    )
    send_telegram(text, THREAD_WHALE)

# Дайджест (daily_report) снят с расписания 11.11.2026 — его функции закрывает анализ BTC
# с макрофоном. Функция и /test_morning оставлены на случай ручного запуска.
scheduler = BackgroundScheduler(timezone="UTC")
if WHALES_ENABLED:
    scheduler.add_job(flush_whale_alerts, "interval", hours=4)
scheduler.start()

# ═══════════════════════════════════════════════
# ОНЧЕЙН КИТЫ (спотовые закупки, Ethereum + Solana)
# ═══════════════════════════════════════════════
ETHERSCAN_API_KEY = os.environ.get("ETHERSCAN_API_KEY")
SOLSCAN_API_KEY   = os.environ.get("SOLSCAN_API_KEY")
# Онлайн-киты идут в ту же тему, что и биржевые киты — THREAD_WHALE (591), уже объявлена выше

ONCHAIN_USD_THRESHOLD        = 100000
ONCHAIN_TOP_N                = 120     # сколько топ-монет по объёму брать с CoinGecko
ONCHAIN_UNIVERSE_REFRESH_SEC = 3600    # как часто обновлять список топ-монет
ONCHAIN_POLL_SEC             = 180     # как часто сканировать на предмет крупных переводов

ETH_CHAIN_ID  = 1
AVAX_CHAIN_ID = 43114
HYPE_CHAIN_ID = 999

# Фиксированные токены, которые мы уже торгуем — добавлены всегда, независимо от топ-N
FIXED_ETH_TOKENS = {
    # symbol: (contract_address, decimals)
    "LINK": ("0x514910771af9ca656af840dff83e8264ecf986ca", 18),
    "PEPE": ("0x6982508145454ce325ddbe47a25d4ec3d2311933", 18),
    "ARB":  ("0xb50721bcf8d664c30412cfbc6cf7a15145234ad1", 18),
    "WLD":  ("0x163f8c2467924be0ae7b5347228d17d92f5cfffd", 18),
    "ONDO": ("0xfaba6f8e4a5e8ab82f62fe7c39859fa577269be3", 18),
    "TRB":  ("0x88df592f8eb5d7bd38bfef7deb0fbc02cf3778a0", 18),
    "C98":  ("0xaec945e04baf28b135fa7c640f624f8d90f1c3a6", 18),
    "WBTC": ("0x2260fac5e5542a773aa44fbcfedf7c193bc2c599", 8),
}

# Известные адреса крупных бирж — НАМЕРЕННО короткий список, только те что уверенно проверены.
# Расширять только реально сверенными адресами (например через label на Etherscan/Solscan),
# неправильный адрес тут исказит сигнал купли/продажи.
KNOWN_EXCHANGE_ETH = {
    "0x28c6c06298d514db089934071355e5743bf21d60": "Binance",
}
KNOWN_EXCHANGE_SOL = {}   # пока пусто — добавим когда появятся проверенные адреса

onchain_universe = {"eth": {}, "sol": {}, "updated": 0}   # symbol -> {"contract":.., "decimals":.., "price":..}
onchain_seen = set()   # уже отправленные tx hash, с капом

def refresh_onchain_universe():
    """Раз в час: топ-N монет по объёму с CoinGecko + их адреса контрактов на Ethereum/Solana.
    Фильтруем мусорные/накрученные токены (нулевая или отсутствующая капитализация,
    нулевое циркулирующее предложение — классика wash-trading схем типа MPRA), а также
    стейблкоины — их переводы это расчёты/ребалансировка бирж, не сигнал накопления актива.
    Стейблы отсекаем ДВУМЯ способами: по официальной категории CoinGecko (надёжнее, ловит
    любые стейблы независимо от тикера) + запасной жёстко заданный список на случай сбоя категории."""
    MIN_MARKET_CAP = 5_000_000   # $5M — ниже считаем токен подозрительным для трекинга
    STABLECOINS = {
        "USDT", "USDC", "USDS", "USDG", "USD1", "DAI", "TUSD", "USDP", "FDUSD",
        "PYUSD", "USDE", "GUSD", "FRAX", "LUSD", "USDD", "CRVUSD", "SUSD", "USDK"
    }
    stablecoin_ids = set()
    try:
        cat_url = "https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&category=stablecoins&per_page=250&page=1"
        cat_coins = requests.get(cat_url, timeout=15).json()
        if isinstance(cat_coins, list):
            stablecoin_ids = {c.get("id") for c in cat_coins if c.get("id")}
    except:
        pass

    try:
        list_url = "https://api.coingecko.com/api/v3/coins/list?include_platform=true"
        platforms = requests.get(list_url, timeout=20).json()
        plat_by_id = {c["id"]: c.get("platforms", {}) for c in platforms if "id" in c}

        mkt_url = ("https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd"
                   "&order=volume_desc&per_page=" + str(ONCHAIN_TOP_N) + "&page=1")
        markets = requests.get(mkt_url, timeout=20).json()

        eth_map = {}
        sol_map = {}
        for coin in markets:
            cid = coin.get("id")
            price = coin.get("current_price", 0) or 0
            market_cap = coin.get("market_cap", 0) or 0
            circ_supply = coin.get("circulating_supply", 0) or 0
            symbol = (coin.get("symbol") or "").upper()

            # отсекаем мусорные/накрученные токены: нет реальной капитализации
            # или нулевое циркулирующее предложение (типичный признак фейкового объёма)
            if market_cap < MIN_MARKET_CAP or circ_supply <= 0:
                continue
            # отсекаем стейблкоины — по категории CoinGecko (основной способ) + список тикеров (запасной)
            if cid in stablecoin_ids or symbol in STABLECOINS:
                continue

            plats = plat_by_id.get(cid, {})
            eth_addr = plats.get("ethereum")
            sol_addr = plats.get("solana")
            if eth_addr:
                eth_map[symbol] = {"contract": eth_addr.lower(), "price": price}
            if sol_addr:
                sol_map[symbol] = {"contract": sol_addr, "price": price}

        # добавляем фиксированные токены (цену возьмём отдельно при сканировании, если не нашлась выше)
        for sym, (addr, dec) in FIXED_ETH_TOKENS.items():
            if sym not in eth_map:
                eth_map[sym] = {"contract": addr, "price": 0}

        onchain_universe["eth"] = eth_map
        onchain_universe["sol"] = sol_map
        onchain_universe["updated"] = time.time()
    except:
        pass

def get_token_price_fallback(symbol):
    try:
        url = "https://api.coingecko.com/api/v3/simple/price?ids=" + symbol.lower() + "&vs_currencies=usd"
        r = requests.get(url, timeout=8).json()
        for v in r.values():
            return v.get("usd", 0)
    except:
        pass
    return 0

def send_onchain_alert(symbol, chain_name, tx_hash, amount, usd_value, from_addr, to_addr):
    """Категория определяется по известным адресам бирж, если они есть (buy/sell),
    иначе это перевод между обычными кошельками (transfer). Данные всегда берутся
    из сети (Ethereum), привязка к конкретной бирже — не обязательна для категории."""
    from_tag = KNOWN_EXCHANGE_ETH.get(from_addr, KNOWN_EXCHANGE_SOL.get(from_addr, ""))
    to_tag   = KNOWN_EXCHANGE_ETH.get(to_addr,   KNOWN_EXCHANGE_SOL.get(to_addr, ""))

    if to_tag:
        category = "sell"       # уход на биржу — возможная продажа
    elif from_tag:
        category = "buy"        # приход с биржи на кошелёк — возможное накопление
    else:
        category = "transfer"   # кошелёк ↔ кошелёк

    with whale_alert_lock:
        whale_alert_buffer.append({"coin": symbol, "category": category, "value": usd_value, "chain": chain_name})

def scan_eth_token(symbol, contract, chainid=ETH_CHAIN_ID, price=0):
    if not ETHERSCAN_API_KEY:
        return
    try:
        url = ("https://api.etherscan.io/v2/api?chainid=" + str(chainid)
               + "&module=account&action=tokentx&contractaddress=" + contract
               + "&sort=desc&page=1&offset=20&apikey=" + ETHERSCAN_API_KEY)
        r = requests.get(url, timeout=10).json()
        rows = r.get("result", [])
        if not isinstance(rows, list):
            return
        px = price if price and price > 0 else get_token_price_fallback(symbol)
        if not px:
            return
        for row in rows:
            tx_hash = row.get("hash")
            if not tx_hash or tx_hash in onchain_seen:
                continue
            try:
                dec = int(row.get("tokenDecimal", 18))
                raw_val = float(row.get("value", 0))
                amount = raw_val / (10 ** dec)
            except:
                continue
            usd_value = amount * px
            if usd_value >= ONCHAIN_USD_THRESHOLD:
                onchain_seen.add(tx_hash)
                send_onchain_alert(symbol, "ETH", tx_hash, amount, usd_value,
                                    (row.get("from") or "").lower(), (row.get("to") or "").lower())
    except:
        pass

def scan_sol_token(symbol, mint, price=0):
    if not SOLSCAN_API_KEY:
        return
    try:
        url = "https://pro-api.solscan.io/v2.0/token/transfer?address=" + mint + "&page=1&page_size=20&sort_by=block_time&sort_order=desc"
        headers = {"token": SOLSCAN_API_KEY}
        r = requests.get(url, headers=headers, timeout=10).json()
        rows = r.get("data", [])
        if not isinstance(rows, list):
            return
        px = price if price and price > 0 else get_token_price_fallback(symbol)
        if not px:
            return
        for row in rows:
            tx_hash = row.get("trans_id") or row.get("tx_hash")
            if not tx_hash or tx_hash in onchain_seen:
                continue
            try:
                amount = float(row.get("amount", 0)) / (10 ** int(row.get("token_decimal", 0)))
            except:
                continue
            usd_value = amount * px
            if usd_value >= ONCHAIN_USD_THRESHOLD:
                onchain_seen.add(tx_hash)
                send_onchain_alert(symbol, "SOL", tx_hash, amount, usd_value,
                                    row.get("from_address", ""), row.get("to_address", ""))
    except:
        pass

def scan_known_exchange_native(chainid, chain_name, symbol):
    """Для нативных монет (ETH/AVAX/HYPE) — только известные адреса бирж, а не вся сеть."""
    if not ETHERSCAN_API_KEY or not KNOWN_EXCHANGE_ETH:
        return
    px = get_token_price_fallback(symbol)
    if not px:
        return
    for addr, tag in KNOWN_EXCHANGE_ETH.items():
        try:
            url = ("https://api.etherscan.io/v2/api?chainid=" + str(chainid)
                   + "&module=account&action=txlist&address=" + addr
                   + "&sort=desc&page=1&offset=10&apikey=" + ETHERSCAN_API_KEY)
            r = requests.get(url, timeout=10).json()
            rows = r.get("result", [])
            if not isinstance(rows, list):
                continue
            for row in rows:
                tx_hash = row.get("hash")
                if not tx_hash or tx_hash in onchain_seen:
                    continue
                try:
                    amount = float(row.get("value", 0)) / (10 ** 18)
                except:
                    continue
                usd_value = amount * px
                if usd_value >= ONCHAIN_USD_THRESHOLD:
                    onchain_seen.add(tx_hash)
                    send_onchain_alert(symbol, chain_name, tx_hash, amount, usd_value,
                                        (row.get("from") or "").lower(), (row.get("to") or "").lower())
        except:
            continue

def onchain_whale_loop():
    refresh_onchain_universe()
    last_universe_refresh = time.time()
    while True:
        try:
            if time.time() - last_universe_refresh >= ONCHAIN_UNIVERSE_REFRESH_SEC:
                refresh_onchain_universe()
                last_universe_refresh = time.time()

            for sym, info in list(onchain_universe.get("eth", {}).items()):
                scan_eth_token(sym, info["contract"], ETH_CHAIN_ID, info.get("price", 0))

            for sym, info in list(onchain_universe.get("sol", {}).items()):
                scan_sol_token(sym, info["contract"], info.get("price", 0))

            scan_known_exchange_native(ETH_CHAIN_ID, "ETH", "ETH")
            scan_known_exchange_native(AVAX_CHAIN_ID, "AVAX", "AVAX")
            scan_known_exchange_native(HYPE_CHAIN_ID, "HYPE", "HYPE")

            # ограничиваем множество уже отправленных tx, чтобы не росло бесконечно
            if len(onchain_seen) > 5000:
                onchain_seen.clear()
        except:
            pass
        time.sleep(ONCHAIN_POLL_SEC)

# ═══════════════════════════════════════════════
# ВСПЛЕСКИ ОБЪЁМА (наши тикеры, проверка раз в 2 часа, порог x2.5, гистерезис x1.2)
# ═══════════════════════════════════════════════
# Логика: раз в VOL_POLL_SECONDS берём последние часовые свечи по каждой монете из
# WHALE_COINS, считаем средний объём предыдущих 20 ЗАКРЫТЫХ часовых свечей и
# сравниваем с объёмом последней закрытой свечи. Если отношение >= VOL_ALERT_RATIO —
# кандидат на алерт. Гистерезис против дребезга: после срабатывания монета "молчит",
# пока отношение не опустится ниже VOL_RESET_RATIO (реально успокоилось), и только
# тогда снова может сработать. Все монеты, всплывшие за один проход, идут одной сводкой.
VOL_ALERT_RATIO   = 2.5      # было 1.5 — поднято по итогам ~2 недель наблюдений
VOL_RESET_RATIO   = 1.2
VOL_AVG_BARS      = 20     # сколько предыдущих закрытых часовых свечей берём для среднего
VOL_POLL_SECONDS  = 7200   # было 900 (15 минут) — теперь раз в 2 часа, для общего обзора

# coin -> "armed" (может сработать) | "cooldown" (ждём остывания ниже VOL_RESET_RATIO)
# Сохраняется на Volume — гистерезис больше не сбрасывается при редеплое.
VOLUME_STATE_FILE = "volume_alert_state.json"
volume_alert_state = load_json_file(VOLUME_STATE_FILE, {})

def get_hourly_klines(symbol, limit=21):
    """limit по умолчанию не используется явно — вызывающий код передаёт VOL_AVG_BARS+2:
    1 текущая (возможно незакрытая) + 1 последняя закрытая + 20 баров для среднего.
    Bybit kline интервал '60' = 1ч."""
    try:
        url = ("https://api.bybit.com/v5/market/kline?category=linear&symbol=" + symbol
               + "&interval=60&limit=" + str(limit))
        r = requests.get(url, timeout=10).json()
        rows = r.get("result", {}).get("list", [])
        # Bybit отдаёт от новых к старым, каждая строка: [start, open, high, low, close, volume, turnover]
        return rows
    except:
        return []

def volume_alert_loop():
    # один раз находим реальные тикеры Bybit для монет (переиспользуем тот же
    # резолвер и кэш, что и биржевые whale-алерты — тикеры те же самые)
    for coin in WHALE_COINS:
        if coin not in whale_symbol_cache:
            whale_symbol_cache[coin] = resolve_whale_symbol(coin)
            time.sleep(0.3)

    while True:
        try:
            hits = []   # список (coin, ratio, cur_vol_usd, avg_vol_usd, is_green)
            for coin in WHALE_COINS:
                sym = whale_symbol_cache.get(coin)
                if not sym:
                    continue
                rows = get_hourly_klines(sym, VOL_AVG_BARS + 2)
                if len(rows) < VOL_AVG_BARS + 2:
                    continue

                # rows[0] — последняя свеча. Если она ещё не закрылась (текущий час в процессе),
                # Bybit всё равно её отдаёт первой — пропускаем самую свежую и берём следующую
                # как "последнюю закрытую", а под неё — VOL_AVG_BARS свечей для среднего.
                last_closed = rows[1]
                avg_rows = rows[2:2 + VOL_AVG_BARS]
                if len(avg_rows) < VOL_AVG_BARS:
                    continue

                try:
                    cur_vol = float(last_closed[5])
                    cur_close = float(last_closed[4])
                    cur_open = float(last_closed[1])
                    avg_vol = sum(float(r[5]) for r in avg_rows) / len(avg_rows)
                except:
                    continue

                if avg_vol <= 0:
                    continue

                ratio = cur_vol / avg_vol
                state = volume_alert_state.get(coin, "armed")

                if state == "armed" and ratio >= VOL_ALERT_RATIO:
                    cur_vol_usd = cur_vol * cur_close
                    avg_vol_usd = avg_vol * cur_close
                    is_green = cur_close >= cur_open
                    hits.append((coin, ratio, cur_vol_usd, avg_vol_usd, is_green))
                    volume_alert_state[coin] = "cooldown"
                elif state == "cooldown" and ratio < VOL_RESET_RATIO:
                    volume_alert_state[coin] = "armed"

            save_json_file(VOLUME_STATE_FILE, volume_alert_state)

            if hits:
                hits.sort(key=lambda h: h[1], reverse=True)
                lines = []
                for coin, ratio, cur_usd, avg_usd, is_green in hits:
                    dir_emoji = "&#128994;" if is_green else "&#128308;"
                    lines.append(
                        dir_emoji + " <b>" + coin + "</b>: объём ×" + "{:.1f}".format(ratio) + " к среднему\n"
                        + "   Текущий: $" + "{:,.0f}".format(cur_usd) + " | Средний: $" + "{:,.0f}".format(avg_usd)
                    )
                line = "------------------------------"
                text = (
                    "&#128202; <b>ВСПЛЕСК ОБЪЁМА (1ч)</b>\n"
                    + line + "\n"
                    + "\n".join(lines) + "\n"
                    + line + "\n"
                    + "<i>Usoltsev Signals</i>"
                )
                send_telegram(text, THREAD_VOLUME)
        except:
            pass
        time.sleep(VOL_POLL_SECONDS)

# ═══════════════════════════════════════════════
# АНАЛИЗ BTC (Claude Opus 5, раз в 8 часов, тема General)
# ═══════════════════════════════════════════════
# Разделение труда: Python точно считает EMA50/EMA200/RSI/объём/уровни по формулам
# на реальных свечах Bybit — эти цифры гарантированно верны, никакой арифметики
# на откуп модели. Opus 5 получает уже готовые цифры + сырые свечи (для контекста
# истории) + свежие новости (переиспользуем те же RSS, что и daily_report) + наши
# собственные данные (китовая активность, объёмный сканер) и пишет ТОЛЬКО текст:
# сценарии с вероятностями, риски, триггеры, резюме дня — по образцу, который
# прислал пользователь (скриншот канала "Лев и Киса").
CLAUDE_MODEL   = "claude-opus-5-5"
# Анализ BTC выходит на открытии сессий: Токио, Лондон и перед Нью-Йорком (см. btc_analysis_loop)

def get_btc_klines(interval, limit):
    """Свечи BTCUSDT с Bybit. interval: '240' = 4ч, 'D' = дневные.
    Возвращает список от старых к новым (разворачиваем, Bybit отдаёт от новых к старым)."""
    try:
        url = ("https://api.bybit.com/v5/market/kline?category=linear&symbol=BTCUSDT"
               + "&interval=" + str(interval) + "&limit=" + str(limit))
        r = requests.get(url, timeout=15).json()
        rows = r.get("result", {}).get("list", [])
        rows = list(reversed(rows))  # от старых к новым
        return rows
    except:
        return []

def calc_ema(closes, period):
    """EMA по списку цен закрытия (от старых к новым). Возвращает значение на последнем баре."""
    if len(closes) < period:
        return None
    k = 2.0 / (period + 1)
    ema = sum(closes[:period]) / period   # старт — простое среднее первых period значений
    for price in closes[period:]:
        ema = price * k + ema * (1 - k)
    return ema

def calc_rsi(closes, period=14):
    """RSI по стандартной формуле Wilder's smoothing на списке цен закрытия."""
    if len(closes) < period + 1:
        return None
    gains = []
    losses = []
    for i in range(1, len(closes)):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0))
        losses.append(max(-diff, 0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))

def fmt_price(value):
    """Форматирует цену в ОБЫЧНОЙ десятичной записи (никогда не в экспоненциальной,
    как это делал прежний "{:,.4g}" на больших числах вроде цены BTC — там 4
    значащие цифры на 5-значном числе переключали Python на запись вида
    "6.313e+04"). Число знаков после запятой подбирается под порядок величины,
    чтобы одинаково хорошо выглядели и BTC (~$63,000), и LINK (~$8.7), и мелкие
    дробные тикеры вроде мемкоинов (~$0.0001423)."""
    v = abs(value)
    if v >= 1000:
        return "{:,.0f}".format(value)
    elif v >= 1:
        return "{:,.2f}".format(value)
    elif v >= 0.01:
        return "{:,.4f}".format(value)
    else:
        s = "{:,.8f}".format(value).rstrip("0").rstrip(".")
        return s

def find_support_resistance(rows, lookback=60):
    """Простой поиск ближайших уровней: локальные хаи/лоу за последние lookback баров
    (пивот = экстремум среди 2 соседей с каждой стороны), берём ближайший снизу и сверху
    от текущей цены."""
    if len(rows) < lookback:
        lookback = len(rows)
    recent = rows[-lookback:]
    highs = [float(r[2]) for r in recent]
    lows  = [float(r[3]) for r in recent]
    cur_price = float(rows[-1][4])

    pivot_highs = []
    pivot_lows = []
    for i in range(2, len(recent) - 2):
        if highs[i] == max(highs[i-2:i+3]):
            pivot_highs.append(highs[i])
        if lows[i] == min(lows[i-2:i+3]):
            pivot_lows.append(lows[i])

    resistance = min([h for h in pivot_highs if h > cur_price], default=None)
    support = max([l for l in pivot_lows if l < cur_price], default=None)
    return support, resistance, cur_price

def calc_atr(rows, period=14):
    """ATR по списку свечей [start, open, high, low, close, volume, turnover] —
    True Range усредняется простым SMA за period баров (последнее значение)."""
    if len(rows) < period + 1:
        return None
    trs = []
    for i in range(1, len(rows)):
        high = float(rows[i][2])
        low  = float(rows[i][3])
        prev_close = float(rows[i - 1][4])
        tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
        trs.append(tr)
    if len(trs) < period:
        return None
    return sum(trs[-period:]) / period

def calc_ema_series(closes, period):
    """EMA по всему списку (от старых к новым). Первые period-1 значений = None."""
    if len(closes) < period:
        return [None] * len(closes)
    k = 2.0 / (period + 1)
    out = [None] * (period - 1)
    ema = sum(closes[:period]) / period
    out.append(ema)
    for price in closes[period:]:
        ema = price * k + ema * (1 - k)
        out.append(ema)
    return out

def build_btc_trend(rows_4h, rows_1d, price, ema50_4h, ema200_4h):
    """Готовая картина тренда для модели: изменения за 3/7/30 дней, средние на дневке и их
    наклон, диапазон 7 дней, ATR дневки и итоговая метка тренда по 5 признакам."""
    closes_1d = [float(r[4]) for r in rows_1d]
    closes_4h = [float(r[4]) for r in rows_4h]

    def chg(days):
        if len(closes_1d) > days:
            base = closes_1d[-1 - days]
            return (price - base) / base * 100 if base else 0
        return None
    chg_3d, chg_7d, chg_30d = chg(3), chg(7), chg(30)

    ema20_d_s = calc_ema_series(closes_1d, 20)
    ema50_d_s = calc_ema_series(closes_1d, 50)
    ema20_d = ema20_d_s[-1]
    ema50_d = ema50_d_s[-1]
    ema20_slope = None
    if ema20_d is not None and len(ema20_d_s) > 6 and ema20_d_s[-6]:
        ema20_slope = (ema20_d - ema20_d_s[-6]) / ema20_d_s[-6] * 100   # за 5 дней, %
    ema50_4h_s = calc_ema_series(closes_4h, 50)
    ema50_4h_slope = None
    if ema50_4h_s[-1] is not None and len(ema50_4h_s) > 7 and ema50_4h_s[-7]:
        ema50_4h_slope = (ema50_4h_s[-1] - ema50_4h_s[-7]) / ema50_4h_s[-7] * 100   # за 24ч, %

    atr_d = calc_atr(rows_1d, 14)
    atr_pct = atr_d / price * 100 if atr_d and price else None

    last7 = rows_4h[-42:]
    hi7 = max(float(r[2]) for r in last7)
    lo7 = min(float(r[3]) for r in last7)
    pos7 = (price - lo7) / (hi7 - lo7) * 100 if hi7 > lo7 else 50

    # Метка тренда: 5 признаков по +1/-1, сумма >= 3 — тренд, иначе диапазон/смешанно
    score = 0
    if ema50_4h:
        score += 1 if price > ema50_4h else -1
    if ema50_4h and ema200_4h:
        score += 1 if ema50_4h > ema200_4h else -1
    if ema20_d:
        score += 1 if price > ema20_d else -1
    if ema20_slope is not None:
        score += 1 if ema20_slope > 0 else -1
    if chg_7d is not None and atr_pct:
        if chg_7d >= atr_pct:
            score += 1
        elif chg_7d <= -atr_pct:
            score -= 1
    if score >= 3:
        label = "ВОСХОДЯЩИЙ"
    elif score <= -3:
        label = "НИСХОДЯЩИЙ"
    else:
        label = "ДИАПАЗОН / СМЕШАННЫЙ"

    # Короткое движение против старшего тренда (отскок или откат)
    # (цена ушла от экстремума 7 дней против тренда больше чем на дневной ATR)
    counter = None
    if atr_pct:
        from_lo = (price - lo7) / lo7 * 100 if lo7 else 0
        from_hi = (hi7 - price) / hi7 * 100 if hi7 else 0
        if label == "НИСХОДЯЩИЙ" and from_lo >= atr_pct:
            counter = ("отскок вверх внутри нисходящего тренда: +" + "{:.1f}".format(from_lo)
                       + "% от минимума 7 дней")
        elif label == "ВОСХОДЯЩИЙ" and from_hi >= atr_pct:
            counter = ("откат вниз внутри восходящего тренда: -" + "{:.1f}".format(from_hi)
                       + "% от максимума 7 дней")

    return {
        "chg_3d": chg_3d, "chg_7d": chg_7d, "chg_30d": chg_30d,
        "ema20_d": ema20_d, "ema50_d": ema50_d, "ema20_d_slope": ema20_slope,
        "ema50_4h_slope": ema50_4h_slope, "atr_d_pct": atr_pct,
        "hi7": hi7, "lo7": lo7, "pos7": pos7,
        "score": score, "label": label, "counter": counter,
    }

def build_btc_metrics():
    """Считает все числовые метрики по BTC: EMA/RSI на 4ч, объём к среднему,
    ближайшие уровни поддержки/сопротивления. Возвращает словарь с готовыми цифрами
    и сырыми свечами (для передачи модели как контекст истории)."""
    rows_4h  = get_btc_klines("240", 200)   # ~33 дня по 4ч барам
    rows_1d  = get_btc_klines("D", 90)      # 90 дней дневных

    if len(rows_4h) < 60 or len(rows_1d) < 30:
        return None

    closes_4h = [float(r[4]) for r in rows_4h]
    vols_4h   = [float(r[5]) for r in rows_4h]

    ema50  = calc_ema(closes_4h, 50)
    ema200 = calc_ema(closes_4h, 200) if len(closes_4h) >= 200 else calc_ema(closes_4h, min(200, len(closes_4h) - 1))
    rsi14  = calc_rsi(closes_4h, 14)

    # Последняя 4ч свеча ещё не закрыта — объём берём по последней ЗАКРЫТОЙ (предпоследней)
    cur_vol = vols_4h[-2]
    avg_vol_4h = sum(vols_4h[-22:-2]) / 20 if len(vols_4h) >= 22 else sum(vols_4h[:-1]) / max(1, len(vols_4h) - 1)
    vol_ratio = cur_vol / avg_vol_4h if avg_vol_4h > 0 else 0

    support, resistance, cur_price = find_support_resistance(rows_4h, lookback=60)

    change_24h_4h_bars = 6  # 6 баров по 4ч = 24 часа
    price_24h_ago = closes_4h[-1 - change_24h_4h_bars] if len(closes_4h) > change_24h_4h_bars else closes_4h[0]
    change_24h_pct = (cur_price - price_24h_ago) / price_24h_ago * 100 if price_24h_ago else 0

    trend = build_btc_trend(rows_4h, rows_1d, cur_price, ema50, ema200)

    return {
        "price": cur_price,
        "change_24h_pct": change_24h_pct,
        "trend": trend,
        "ema50": ema50,
        "ema200": ema200,
        "rsi14": rsi14,
        "vol_ratio": vol_ratio,
        "support": support,
        "resistance": resistance,
        "rows_4h_tail": rows_4h[-42:],   # последние ~7 дней 4ч баров для контекста модели
        "rows_1d_tail": rows_1d[-30:],   # последний месяц дневных баров
    }

# ----- Новостной фон для анализа BTC -----
# У каждого источника — основной адрес ленты и запасные: берётся первый, что отдал новости
NEWS_CRYPTO_SOURCES = [
    ("CoinDesk",         ["https://www.coindesk.com/arc/outboundfeeds/rss/",
                          "https://www.coindesk.com/arc/outboundfeeds/rss/?outputType=xml",
                          "https://feeds.feedburner.com/CoinDesk"]),
    ("Cointelegraph",    ["https://cointelegraph.com/rss"]),
    ("Decrypt",          ["https://decrypt.co/feed"]),
    ("The Block",        ["https://www.theblock.co/rss.xml"]),
    ("Bitcoin Magazine", ["https://bitcoinmagazine.com/.rss/full/",
                          "https://bitcoinmagazine.com/feed"]),
]
NEWS_MACRO_SOURCES = [
    ("CNBC",          ["https://www.cnbc.com/id/20910258/device/rss/rss.html",
                       "https://www.cnbc.com/id/100003114/device/rss/rss.html"]),
    ("Yahoo Finance", ["https://finance.yahoo.com/news/rssindex",
                       "https://feeds.finance.yahoo.com/rss/2.0/headline?s=%5EGSPC,%5EIXIC,BTC-USD&region=US&lang=en-US"]),
    ("Investing.com", ["https://www.investing.com/rss/news_14.rss",     # экономика и рынки
                       "https://www.investing.com/rss/news_95.rss"]),    # экономические данные
    # MarketWatch: «Top Stories» полна светской хроники, берём ленту срочных рыночных новостей
    ("MarketWatch",   ["https://feeds.content.dowjones.io/public/rss/mw_bulletins"]),
]
NEWS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
}
NEWS_MAX_AGE_H   = 24
NEWS_MAX_CRYPTO  = 20
NEWS_MAX_MACRO   = 8
NEWS_MACRO_PER_SOURCE = 3   # не больше 3 макроновостей с одной ленты
NEWS_PER_SOURCE  = 8

def _strip_html(text):
    text = re.sub(r"<[^>]+>", " ", text or "")
    text = (text.replace("&nbsp;", " ").replace("&amp;", "&").replace("&quot;", '"')
                .replace("&#39;", "'").replace("&#8217;", "'").replace("&lt;", "<").replace("&gt;", ">"))
    return re.sub(r"\s+", " ", text).strip()

def _parse_feed_date(text):
    """RSS pubDate (RFC 822) или Atom (ISO 8601) -> datetime UTC или None."""
    if not text:
        return None
    text = text.strip()
    try:
        from email.utils import parsedate_to_datetime
        dt = parsedate_to_datetime(text)
        if dt is not None:
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
    except:
        pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except:
        return None

def fetch_feed_items(name, url, per_source=NEWS_PER_SOURCE):
    """Материалы одной RSS/Atom-ленты: ([{src, title, summary, dt}], ошибка или None)."""
    out = []
    try:
        r = requests.get(url, headers=NEWS_HEADERS, timeout=10)
        if r.status_code != 200:
            return [], "HTTP " + str(r.status_code)
        body = r.content.lstrip(b"\xef\xbb\xbf \t\r\n")
        try:
            root = ET.fromstring(body)
        except Exception as e:
            return [], "не XML (" + type(e).__name__ + "): " + body[:60].decode("utf-8", "replace")
        items = root.findall(".//item")
        atom = False
        if not items:
            items = root.findall(".//{http://www.w3.org/2005/Atom}entry")
            atom = True
        for it in items[:per_source * 2]:
            if atom:
                ns = "{http://www.w3.org/2005/Atom}"
                title = it.findtext(ns + "title") or ""
                summary = it.findtext(ns + "summary") or it.findtext(ns + "content") or ""
                dt = _parse_feed_date(it.findtext(ns + "published") or it.findtext(ns + "updated"))
            else:
                title = it.findtext("title") or ""
                summary = it.findtext("description") or ""
                dt = _parse_feed_date(it.findtext("pubDate")
                                      or it.findtext("{http://purl.org/dc/elements/1.1/}date"))
            title = _strip_html(title)
            if not title:
                continue
            summary = _strip_html(summary)
            if summary.lower().startswith(title.lower()[:40]):
                summary = summary[len(title):].strip(" .-–—:")
            if len(summary) > 240:
                summary = summary[:240].rsplit(" ", 1)[0] + "…"
            out.append({"src": name, "title": title[:160], "summary": summary, "dt": dt})
            if len(out) >= per_source:
                break
    except Exception as e:
        return out, type(e).__name__ + ": " + str(e)[:120]
    return out, (None if out else "лента пустая")

def _collect_news(sources, max_items, max_per_source=None):
    now = datetime.now(timezone.utc)
    items, per_src = [], {}
    for name, urls in sources:
        got, errs = [], []
        for url in urls:
            got, err = fetch_feed_items(name, url)
            if got:
                break
            errs.append(url.split("/")[2] + ": " + str(err))
        per_src[name] = len(got) if got else "0 — " + "; ".join(errs)
        items.extend(got)
    fresh, seen = [], set()
    for it in items:
        if it["dt"] is not None and (now - it["dt"]).total_seconds() > NEWS_MAX_AGE_H * 3600:
            continue
        key = re.sub(r"[^a-z0-9]", "", it["title"].lower())[:50]
        if key in seen:
            continue
        seen.add(key)
        fresh.append(it)
    # свежие сверху, без даты — в конец
    fresh.sort(key=lambda x: x["dt"] or datetime(1970, 1, 1, tzinfo=timezone.utc), reverse=True)
    if max_per_source:
        # не даём одной ленте забить весь блок
        capped, cnt = [], {}
        for it in fresh:
            cnt[it["src"]] = cnt.get(it["src"], 0) + 1
            if cnt[it["src"]] <= max_per_source:
                capped.append(it)
        fresh = capped
    lines = []
    for it in fresh[:max_items]:
        if it["dt"] is not None:
            age_h = (now - it["dt"]).total_seconds() / 3600
            age = "<1ч назад" if age_h < 1 else "{:.0f}ч назад".format(age_h)
        else:
            age = "время н/д"
        ln = "[" + age + ", " + it["src"] + "] " + it["title"]
        if it["summary"]:
            ln += " — " + it["summary"]
        lines.append(ln)
    return lines, per_src

def get_fear_greed_line():
    """Индекс страха и жадности: сегодня и неделю назад."""
    try:
        d = requests.get("https://api.alternative.me/fng/?limit=8", timeout=6).json()["data"]
        line = "Индекс страха и жадности: " + d[0]["value"] + " (" + d[0]["value_classification"] + ")"
        if len(d) >= 8:
            line += ", неделю назад " + d[7]["value"] + " (" + d[7]["value_classification"] + ")"
        return line
    except:
        return None

def get_btc_news_context():
    """Всё для новостного блока анализа: крипто- и макроновости за 24ч + индекс страха/жадности."""
    crypto, src_c = _collect_news(NEWS_CRYPTO_SOURCES, NEWS_MAX_CRYPTO)
    macro, src_m = _collect_news(NEWS_MACRO_SOURCES, NEWS_MAX_MACRO, NEWS_MACRO_PER_SOURCE)
    src_c.update(src_m)
    return {"crypto": crypto, "macro": macro, "fng": get_fear_greed_line(), "sources": src_c}

def get_crypto_news_headlines():
    """Переиспользует те же RSS-источники, что и daily_report, но берёт чуть больше
    заголовков специально для BTC-анализа (до 6 вместо 3)."""
    sources = [
        "https://www.coindesk.com/arc/outboundfeeds/rss/",
        "https://cointelegraph.com/rss",
        "https://decrypt.co/feed",
    ]
    headlines = []
    for url in sources:
        if len(headlines) >= 6:
            break
        try:
            headers = {"User-Agent": "Mozilla/5.0"}
            r = requests.get(url, headers=headers, timeout=6)
            root = ET.fromstring(r.content)
            items = root.findall(".//item")
            for item in items[:3]:
                title = item.find("title")
                if title is not None and title.text:
                    text = title.text.strip()
                    if len(text) > 120:
                        text = text[:120] + "..."
                    headlines.append(text)
                    if len(headlines) >= 6:
                        break
        except:
            continue
    return headlines

def call_claude_opus(system_prompt, user_prompt, max_tokens=1500):
    """Один вызов Anthropic API. Возвращает (text, error) — error=None при успехе,
    иначе строка с описанием проблемы (для диагностики через /test_claude_key)."""
    if not ANTHROPIC_API_KEY:
        return None, "ANTHROPIC_API_KEY не задан в переменных окружения"
    try:
        url = "https://api.anthropic.com/v1/messages"
        headers = {
            "x-api-key": ANTHROPIC_API_KEY,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        }
        payload = {
            "model": CLAUDE_MODEL,
            "max_tokens": max_tokens,
            "system": system_prompt,
            "messages": [{"role": "user", "content": user_prompt}],
        }
        r = requests.post(url, headers=headers, json=payload, timeout=60)
        if r.status_code != 200:
            return None, "HTTP " + str(r.status_code) + ": " + r.text[:500]
        data = r.json()
        blocks = data.get("content", [])
        text_parts = [b.get("text", "") for b in blocks if b.get("type") == "text"]
        text = "\n".join(text_parts).strip()
        if not text:
            return None, "Пустой ответ от API: " + json.dumps(data)[:500]
        return text, None
    except requests.exceptions.Timeout:
        return None, "TIMEOUT — запрос к Anthropic API не получил ответ за 60 секунд"
    except Exception as e:
        return None, "OTHER: " + type(e).__name__ + ": " + str(e)

def build_btc_analysis_prompt(metrics, news, whale_summary, volume_summary,
                              macro_lines=None, deriv_lines=None, calendar_lines=None,
                              session_lines=None, extra_lines=None, want_mood=False, max_chars=3000):
    """Собирает system + user промпт для Opus на основе готовых Python-расчётов
    и сырого контекста (свечи/новости/наши собственные данные)."""
    system_prompt = (
        "Ты — опытный крипто-аналитик, пишущий короткие структурированные обзоры BTC "
        "для приватного Telegram-канала трейдера. Стиль: по делу, без воды, конкретные "
        "уровни и цифры. Структура ответа СТРОГО такая (используй HTML-теги Telegram: "
        "<b>жирный</b>, обычный перенос строки — НЕ используй markdown ** или #):\n\n"
        "1) Заголовок одной фразой, отражающий суть текущей картины.\n"
        "2) Блок 'Где мы:' — 2-4 предложения: текущая цена, старший тренд (метка из блока ТРЕНД "
        "и изменения за 7 и 30 дней), RSI, объём, куда давит рынок.\n"
        "3) 2-3 сценария, каждый назван по направлению движения цены, с оценкой вероятности в % "
        "(сумма всех сценариев = 100%), кратким описанием, конкретным триггером (что должно "
        "произойти технически) и целевым уровнем. Первым пиши самый вероятный.\n"
        "4) Блок 'Макрофон и деривативы:' — 2-4 предложения: что показывают доходности, "
        "доллар, иена, золото, нефть, VIX и фьючерсы на индексы, что показывают ставка "
        "финансирования, открытый интерес и соотношение лонгов/шортов, какие события "
        "календаря впереди. Отдельной фразой скажи, ПОДДЕРЖИВАЕТ этот фон основной "
        "сценарий или ПРОТИВОРЕЧИТ ему. Если макроданные помечены как устаревшие "
        "(рынок закрыт) — скажи об этом и не делай из них сильных выводов.\n"
        "5) Блок 'Новостной фон:' — 2-3 предложения: главные темы новостей за сутки (по блоку "
        "НОВОСТИ ниже), бычьи они для BTC или медвежьи, отыграла ли их уже цена, и индекс страха "
        "и жадности. Новость может изменить основной сценарий, только если это сильный повод: "
        "потоки в ETF, решения и риторика ФРС, регуляторы и законы, взломы бирж, банкротства, "
        "крупные ликвидации, действия крупных держателей. Обычный шум и мнения аналитиков "
        "не перевешивают тренд. Если сильных новостей нет — так и скажи одной фразой.\n"
        "6) Блок 'Сессия:' — 2-3 предложения: какая торговая сессия открывается, что сделала "
        "предыдущая (направление, размах), какие уровни от неё остались (максимум и минимум, "
        "границы азиатского диапазона), какого размаха ждать от предстоящей сессии по статистике. "
        "Не выводи направление предстоящей сессии из направления предыдущей — статистически "
        "связи нет; используй сессии для оценки уровней и ожидаемого размаха движения.\n"
        "7) Блок 'Суть дня:' — 2-3 предложения итогового вывода и на что смотреть, "
        "с учётом и техники, и новостного фона.\n\n"
        "Как читать макро: рост доходности US10Y и DXY — давление на рисковые активы и BTC; "
        "резкое падение USDJPY (укрепление иены) — риск сворачивания кэрри-трейда и распродаж; "
        "рост золота при падающем DXY — уход от доллара, для BTC скорее плюс; рост VIX — уход "
        "от риска; сильные фьючерсы Nasdaq/S&P — аппетит к риску. Как читать деривативы: "
        "высокая положительная ставка финансирования при растущем открытом интересе — "
        "перегретые лонги, риск каскада ликвидаций вниз; отрицательная ставка при росте "
        "интереса — перегретые шорты, риск шорт-сквиза; падение открытого интереса вместе "
        "с ценой — закрытие позиций, а не новый тренд.\n\n"
        "Как определять основной сценарий: опирайся на блок ТРЕНД (он посчитан по формулам). "
        "Если метка ВОСХОДЯЩИЙ или НИСХОДЯЩИЙ — основной сценарий идёт по тренду, если в данных "
        "нет явного сигнала разворота (слом структуры, закрепление за EMA200 4ч, расхождение RSI). "
        "Если отмечено движение против тренда (отскок или откат) — прямо скажи, что это отскок/откат, "
        "и оцени, продолжится он или тренд возобновится. Боковик делай основным сценарием и FLAT "
        "в машинной строке ставь ТОЛЬКО когда метка тренда ДИАПАЗОН / СМЕШАННЫЙ и цена внутри "
        "диапазона 7 дней. Не прячься в боковик из осторожности: читатель торгует направление, "
        "нужен ясный перевес в одну сторону. Небольшой или незакрытый объём — не повод называть рынок боковиком.\n\n"
        "Проценты вероятности — твоя экспертная оценка на основе предоставленных цифр, "
        "истории свечей и новостного фона. Не выдумывай технические цифры (EMA, RSI, "
        "уровни) — используй ТОЛЬКО те, что даны тебе явно ниже, они посчитаны точно "
        "по формулам. Свечи и новости — это твой контекст для оценки вероятностей и "
        "рассуждения, не источник для новых числовых расчётов.\n\n"
        "Весь обзор — не длиннее " + str(max_chars) + " символов (ограничение Telegram), пиши плотно.\n\n"
        "В САМОМ КОНЦЕ ответа, отдельной последней строкой, без пояснений, выведи "
        "машинную строку основного (самого вероятного) сценария на ближайшие 24 часа в формате:\n"
        "FORECAST|<UP или DOWN или FLAT>|<вероятность, целое число %>|<целевой уровень, число>|<уровень отмены сценария, число>\n"
        "Пример: FORECAST|DOWN|55|71500|75200"
    )
    if want_mood:
        system_prompt += (
            "\n\nКроме того, САМОЙ ПЕРВОЙ строкой ответа (до заголовка) выведи общий настрой рынка "
            "перед открытием США в формате: НАСТРОЙ: RISK-ON или НАСТРОЙ: RISK-OFF или НАСТРОЙ: НЕЙТРАЛЬНО. "
            "В блоке 'Макрофон и деривативы' учти данные перед открытием США (фьючерсы, акции, новости), "
            "если они даны ниже."
        )

    lines = []
    lines.append("ТЕКУЩИЕ ДАННЫЕ ПО BTC (посчитаны точно, используй как есть):")
    lines.append("Цена: $" + "{:,.0f}".format(metrics["price"]))
    lines.append("Изменение за 24ч: " + "{:+.2f}".format(metrics["change_24h_pct"]) + "%")
    if metrics["ema50"]:
        lines.append("EMA50 (4ч): $" + "{:,.0f}".format(metrics["ema50"]))
    if metrics["ema200"]:
        lines.append("EMA200 (4ч): $" + "{:,.0f}".format(metrics["ema200"]))
    if metrics["rsi14"] is not None:
        lines.append("RSI(14) на 4ч: " + "{:.1f}".format(metrics["rsi14"]))
    lines.append("Объём последнего закрытого 4ч бара к среднему за 20 баров: ×" + "{:.2f}".format(metrics["vol_ratio"]))
    if metrics["support"]:
        lines.append("Ближайшая поддержка: $" + "{:,.0f}".format(metrics["support"]))
    if metrics["resistance"]:
        lines.append("Ближайшее сопротивление: $" + "{:,.0f}".format(metrics["resistance"]))

    t = metrics.get("trend")
    if t:
        def _pct(v):
            return "н/д" if v is None else "{:+.2f}".format(v) + "%"
        lines.append("")
        lines.append("ТРЕНД (посчитан по формулам, используй как основу для основного сценария):")
        lines.append("Метка старшего тренда: " + t["label"] + " (баллы " + "{:+d}".format(t["score"])
                     + " из ±5: цена vs EMA50 4ч, EMA50 vs EMA200 4ч, цена vs EMA20 дневки, наклон EMA20 дневки, изменение за 7 дней)")
        if t["counter"]:
            lines.append("Сейчас: " + t["counter"])
        lines.append("Изменение цены: за 3 дня " + _pct(t["chg_3d"]) + ", за 7 дней " + _pct(t["chg_7d"])
                     + ", за 30 дней " + _pct(t["chg_30d"]))
        if t["ema20_d"]:
            lines.append("EMA20 (дневка): $" + "{:,.0f}".format(t["ema20_d"]) + ", наклон за 5 дней " + _pct(t["ema20_d_slope"]))
        if t["ema50_d"]:
            lines.append("EMA50 (дневка): $" + "{:,.0f}".format(t["ema50_d"]))
        if t["ema50_4h_slope"] is not None:
            lines.append("Наклон EMA50 (4ч) за 24ч: " + _pct(t["ema50_4h_slope"]))
        lines.append("Диапазон 7 дней: $" + "{:,.0f}".format(t["lo7"]) + " – $" + "{:,.0f}".format(t["hi7"])
                     + ", цена на " + "{:.0f}".format(t["pos7"]) + "% диапазона (0 = минимум, 100 = максимум)")
        if t["atr_d_pct"]:
            lines.append("Средний дневной размах (ATR14 дневки): " + "{:.2f}".format(t["atr_d_pct"]) + "% от цены")

    lines.append("")
    if isinstance(news, dict):
        lines.append("НОВОСТИ ЗА ПОСЛЕДНИЕ 24 ЧАСА (для новостного фона, не для технических расчётов; "
                     "в скобках — сколько часов назад и источник):")
        if news.get("fng"):
            lines.append(news["fng"])
        lines.append("Крипто:")
        if news.get("crypto"):
            for h in news["crypto"]:
                lines.append("- " + h)
        else:
            lines.append("(крипто-новости недоступны в этот раз)")
        lines.append("Макро и рынки США:")
        if news.get("macro"):
            for h in news["macro"]:
                lines.append("- " + h)
        else:
            lines.append("(макроновости недоступны в этот раз)")
    else:
        lines.append("СВЕЖИЕ НОВОСТИ (для оценки фона, не для технических расчётов):")
        if news:
            for h in news:
                lines.append("- " + h)
        else:
            lines.append("(новости недоступны в этот раз)")

    if session_lines:
        lines.append("")
        lines.append("ТОРГОВЫЕ СЕССИИ (BTC, часовые свечи Bybit; время UTC):")
        lines.extend(session_lines)

    if extra_lines:
        lines.append("")
        lines.append("ПЕРЕД ОТКРЫТИЕМ США (фьючерсы, фон риска, токенизированные акции, события, новости):")
        lines.extend(extra_lines)

    if macro_lines:
        lines.append("")
        lines.append("МАКРОФОН (Yahoo; значение, изменение за день и за ~неделю):")
        lines.extend(macro_lines)

    if deriv_lines:
        lines.append("")
        lines.append("ДЕРИВАТИВЫ BTC (Bybit, бессрочный контракт BTCUSDT):")
        lines.extend(deriv_lines)

    if calendar_lines is not None:
        lines.append("")
        lines.append("КАЛЕНДАРЬ США, БЛИЖАЙШИЕ 48 ЧАСОВ (время Дубая, важность High/Medium):")
        if calendar_lines:
            lines.extend(calendar_lines)
        else:
            lines.append("(значимых событий нет)")

    if whale_summary:
        lines.append("")
        lines.append("НАША КИТОВАЯ АКТИВНОСТЬ (последние данные из системы):")
        lines.append(whale_summary)

    if volume_summary:
        lines.append("")
        lines.append("НАШИ ДАННЫЕ ПО ВСПЛЕСКАМ ОБЪЁМА (последние данные из системы):")
        lines.append(volume_summary)

    lines.append("")
    lines.append("ИСТОРИЯ СВЕЧЕЙ ДЛЯ КОНТЕКСТА (4ч, последние ~7 дней, "
                  "формат: время UTC, open, high, low, close, volume; последняя свеча не закрыта):")
    for row in metrics["rows_4h_tail"]:
        lines.append(fmt_kline_row(row, "%d.%m %H:%M"))

    lines.append("")
    lines.append("ИСТОРИЯ СВЕЧЕЙ ДЛЯ КОНТЕКСТА (дневные, последний месяц, "
                  "формат: дата, open, high, low, close, volume; последняя свеча не закрыта):")
    for row in metrics["rows_1d_tail"]:
        lines.append(fmt_kline_row(row, "%d.%m"))

    user_prompt = "\n".join(lines)
    return system_prompt, user_prompt

def fmt_kline_row(row, date_fmt):
    """Свеча Bybit -> читаемая строка: дата UTC, O H L C V."""
    try:
        dt = datetime.fromtimestamp(int(row[0]) / 1000, tz=timezone.utc).strftime(date_fmt)
        return (dt + "  " + " ".join("{:.0f}".format(float(x)) for x in row[1:5])
                + "  " + "{:.0f}".format(float(row[5])))
    except:
        return str(row[:6])

def get_last_whale_summary_text(coin="BTC"):
    """Короткая сводка последних китовых данных из буфера для указанной монеты —
    не отправка, просто текстовый снимок для контекста промпта анализа."""
    with whale_alert_lock:
        entries = list(whale_alert_buffer)
    if not entries:
        return None
    coin_entries = [e for e in entries if e.get("coin") == coin and e.get("category") in ("buy", "sell")]
    if not coin_entries:
        return None
    buy_sum = sum(e["value"] for e in coin_entries if e["category"] == "buy")
    sell_sum = sum(e["value"] for e in coin_entries if e["category"] == "sell")
    return coin + " накопление: $" + "{:,.0f}".format(buy_sum) + " | " + coin + " продажа: $" + "{:,.0f}".format(sell_sum)

def get_last_volume_summary_text(coin="BTC"):
    """Текущий коэффициент объёма указанной монеты (из того же расчёта, что и
    volume_alert_loop) — короткий снимок для контекста промпта."""
    sym = whale_symbol_cache.get(coin)
    if not sym:
        return None
    rows = get_hourly_klines(sym, VOL_AVG_BARS + 2)
    if len(rows) < VOL_AVG_BARS + 2:
        return None
    last_closed = rows[1]
    avg_rows = rows[2:2 + VOL_AVG_BARS]
    try:
        cur_vol = float(last_closed[5])
        avg_vol = sum(float(r[5]) for r in avg_rows) / len(avg_rows)
        ratio = cur_vol / avg_vol if avg_vol > 0 else 0
        return "Часовой объём " + coin + " сейчас: ×" + "{:.2f}".format(ratio) + " к среднему"
    except:
        return None

SESSION_NAMES = {"tokyo": "Азия (Токио)", "london": "Европа (Лондон)", "ny": "США (Нью-Йорк)"}
# Типичные значения по BTC за 773 будних дня (11.2023–11.2026), часовые свечи Bybit
SESSION_TYPICAL = {"asia": (2.0, 0.9), "europe": (1.7, 0.8), "us": (2.9, 1.4)}   # (средний размах %, среднее движение %)

def _last_sunday(year, month):
    nxt = datetime(year + (month // 12), (month % 12) + 1, 1)
    last = nxt - timedelta(days=1)
    return last.day - (last.weekday() + 1) % 7

def london_open_utc_hour(dt_utc):
    """Час открытия Лондона (08:00 местного) в UTC: 7 летом (BST), 8 зимой."""
    y = dt_utc.year
    start = datetime(y, 3, _last_sunday(y, 3), 1, tzinfo=timezone.utc)
    end = datetime(y, 10, _last_sunday(y, 10), 1, tzinfo=timezone.utc)
    return 7 if start <= dt_utc < end else 8

def ny_open_utc_hour(dt_utc):
    """Час, в который попадает открытие NYSE (9:30 Нью-Йорка), в UTC: 13 летом, 14 зимой."""
    return 9 - ny_utc_offset_hours(dt_utc)

def _session_stats(rows_by_ts, start_utc, end_utc):
    """Статистика по часовым свечам в окне [start, end). None, если свечей нет."""
    seg = []
    t = start_utc
    while t < end_utc:
        r = rows_by_ts.get(int(t.timestamp() * 1000))
        if r:
            seg.append(r)
        t += timedelta(hours=1)
    if not seg:
        return None
    o = float(seg[0][1]); c = float(seg[-1][4])
    hi = max(float(r[2]) for r in seg); lo = min(float(r[3]) for r in seg)
    return {"open": o, "close": c, "high": hi, "low": lo, "chg": (c - o) / o * 100, "range": (hi - lo) / o * 100,
            "bars": len(seg), "full": len(seg) >= int((end_utc - start_utc).total_seconds() // 3600)}

def _fmt_session(name, st):
    if not st:
        return name + ": нет данных"
    return (name + ": изменение " + "{:+.2f}".format(st["chg"]) + "%, максимум $" + "{:,.0f}".format(st["high"])
            + ", минимум $" + "{:,.0f}".format(st["low"]) + ", размах " + "{:.2f}".format(st["range"]) + "%"
            + ("" if st["full"] else " (сессия ещё идёт или данные неполные)"))

def get_session_lines(slot=None):
    """Блок данных о торговых сессиях для промпта анализа BTC."""
    try:
        rows = get_btc_klines("60", 60)
        if len(rows) < 30:
            return []
        by_ts = {int(r[0]): r for r in rows}
        now_utc = datetime.now(timezone.utc)
        day = datetime(now_utc.year, now_utc.month, now_utc.day, tzinfo=timezone.utc)
        prev = day - timedelta(days=1)
        def windows(d):
            lo_h = london_open_utc_hour(d); ny_h = ny_open_utc_hour(d)
            return {"asia": (d, d + timedelta(hours=lo_h)),
                    "europe": (d + timedelta(hours=lo_h), d + timedelta(hours=ny_h)),
                    "us": (d + timedelta(hours=ny_h), d + timedelta(hours=ny_h + 7))}
        wt, wp = windows(day), windows(prev)
        out = []
        if slot in SESSION_NAMES:
            out.append("Сейчас открывается сессия: " + SESSION_NAMES[slot])
        if now_utc.weekday() >= 5:
            out.append("Сегодня выходной: традиционные биржи закрыты, ликвидность в крипте ниже обычной.")
        out.append(_fmt_session("Вчера, сессия США", _session_stats(by_ts, *wp["us"])))
        a = _session_stats(by_ts, *wt["asia"])
        if a:
            out.append(_fmt_session("Сегодня, Азия", a))
            out.append("Азиатский диапазон дня: $" + "{:,.0f}".format(a["low"]) + " – $" + "{:,.0f}".format(a["high"])
                       + " (выход из него случается почти каждый день; сам пробой направление дня не гарантирует)")
        e = _session_stats(by_ts, *wt["europe"])
        if e:
            out.append(_fmt_session("Сегодня, Европа", e))
        u = _session_stats(by_ts, *wt["us"])
        if u:
            out.append(_fmt_session("Сегодня, США", u))
        out.append("Типичные значения по статистике за 3 года (будни): Азия — размах " + str(SESSION_TYPICAL["asia"][0])
                   + "%, движение " + str(SESSION_TYPICAL["asia"][1]) + "%; Европа — " + str(SESSION_TYPICAL["europe"][0])
                   + "% и " + str(SESSION_TYPICAL["europe"][1]) + "%; США — " + str(SESSION_TYPICAL["us"][0]) + "% и "
                   + str(SESSION_TYPICAL["us"][1]) + "%. Самые активные часы — вокруг открытия Нью-Йорка.")
        out.append("Проверено на истории: направление предыдущей сессии НЕ предсказывает направление следующей (совпадает в 48–54% дней).")
        return out
    except:
        return []

def generate_btc_analysis(slot=None, extra_lines=None, want_mood=False, record=True, max_chars=3000):
    """Собирает все данные, вызывает Opus. Возвращает (text, error, mood). При record=True пишет прогноз в журнал."""
    metrics = build_btc_metrics()
    if metrics is None:
        return None, "Не удалось получить достаточно свечей BTC с Bybit", None

    news = get_btc_news_context()
    whale_summary = get_last_whale_summary_text() if WHALES_ENABLED else None
    volume_summary = get_last_volume_summary_text() if VOLUME_ENABLED else None

    macro_lines = get_macro_lines()
    deriv_lines = get_btc_derivatives_lines()
    calendar_lines = get_us_calendar_upcoming(48)
    session_lines = get_session_lines(slot)

    system_prompt, user_prompt = build_btc_analysis_prompt(metrics, news, whale_summary, volume_summary,
                                                            macro_lines, deriv_lines, calendar_lines,
                                                            session_lines, extra_lines, want_mood, max_chars)
    text, error = call_claude_opus(system_prompt, user_prompt, max_tokens=4000)
    if error:
        return None, error, None

    # Машинная строка прогноза: вырезаем из текста и пишем в журнал
    text, forecast = extract_forecast_line(text)
    if record and forecast:
        forecast_journal_record(forecast, metrics["price"])

    mood = None
    if want_mood:
        ls = text.split("\n")
        for i, l in enumerate(ls[:3]):
            if l.strip().upper().startswith("НАСТРОЙ"):
                mood = l.split(":", 1)[1].strip().upper() if ":" in l else ""
                text = "\n".join(ls[:i] + ls[i + 1:]).strip()
                break
    return text, None, mood

def run_btc_analysis(send=True, slot=None):
    """Отдельное сообщение с анализом BTC. Возвращает (text, error) для диагностики."""
    text, error, _ = generate_btc_analysis(slot=slot, record=send)
    if error:
        return None, error

    line = "------------------------------"
    title = "&#8383; <b>АНАЛИЗ BTC</b>"
    if slot in SESSION_NAMES:
        title += " · открытие сессии: " + SESSION_NAMES[slot]
    full_text = (
        title + "\n"
        + now_local().strftime("%d.%m.%Y  %H:%M") + " " + DUBAI_LABEL + "\n"
        + line + "\n"
        + text + "\n"
        + line + "\n"
        + "<i>Usoltsev Signals · " + CLAUDE_MODEL + "</i>"
    )

    if send and not send_telegram_long(full_text, THREAD_GENERAL):
        return None, "сообщение не ушло в Telegram"

    return full_text, None

# ═══════════════════════════════════════════════
# ЖУРНАЛ ОТПРАВЛЕННЫХ СЛОТОВ (переживает редеплой)
# ═══════════════════════════════════════════════
# Раньше слот ловился ровно в минуту HH:00 и жил только в памяти процесса. Если
# Railway в этот момент передеплоился или поток был занят — сообщение терялось молча
# и навсегда. Теперь факт отправки лежит на диске, а пропущенный слот досылается.
SLOTS_FILE       = "sent_slots.json"
SLOT_CATCHUP_MIN = 120      # насколько поздно ещё имеет смысл досылать пропущенный слот
SLOT_RETRY_SEC   = 600      # пауза между попытками, если анализ не собрался
SLOT_MAX_TRIES   = 3

_slot_fail = {}             # key -> (попыток, время последней); в памяти: после рестарта пробуем заново

def _slot_log():
    d = load_json_file(SLOTS_FILE, {})
    return d if isinstance(d, dict) else {}

def _slot_done(key):
    return key in _slot_log()

def _slot_mark(key):
    d = _slot_log()
    d[key] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    for k in sorted(d.keys())[:-40]:        # храним последние 40 записей
        d.pop(k, None)
    save_json_file(SLOTS_FILE, d)

def _slot_try(key, slot_name, runner):
    """Общая обвязка для слотов расписания: отправить, при ошибке — повторить,
    после SLOT_MAX_TRIES неудач сдаться и сказать об этом в чат, а не молчать.
    runner() -> (ok: bool, error: str|None)."""
    if _slot_done(key):
        return
    tries, last_try = _slot_fail.get(key, (0, 0.0))
    if tries and time.time() - last_try < SLOT_RETRY_SEC:
        return
    try:
        ok, error = runner()
    except Exception as e:
        ok, error = False, type(e).__name__ + ": " + str(e)[:200]
    if ok:
        _slot_mark(key)
        _slot_fail.pop(key, None)
        return
    tries += 1
    _slot_fail[key] = (tries, time.time())
    print("[slot] " + key + " попытка " + str(tries) + " неудачна: " + str(error)[:200], flush=True)
    if tries == 1:
        safe = str(error or "неизвестная ошибка")[:300].replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        send_telegram("&#9888; <b>" + slot_name + "</b>: сообщение не собралось.\n"
                      + safe + "\nПробую ещё.", THREAD_GENERAL)
    elif tries >= SLOT_MAX_TRIES:
        _slot_mark(key)
        send_telegram("&#9888; <b>" + slot_name + "</b>: не вышло за " + str(SLOT_MAX_TRIES)
                      + " попытки, слот пропущен.", THREAD_GENERAL)

def btc_due_slots(now_utc):
    """Слоты сегодняшнего дня, время которых уже наступило и ещё не просрочено."""
    out = []
    day = now_utc.strftime("%Y-%m-%d")
    for slot, h in (("tokyo", 0), ("london", london_open_utc_hour(now_utc))):
        sched = now_utc.replace(hour=h, minute=0, second=0, microsecond=0)
        if sched <= now_utc <= sched + timedelta(minutes=SLOT_CATCHUP_MIN):
            out.append((day + "-" + slot, slot, sched))
    return out

def btc_analysis_loop():
    """Фоновый поток: анализ BTC на открытии Токио (04:00 Дубая) и Лондона (08:00 Лондона =
    12:00 Дубая зимой, 11:00 летом). Слот перед открытием Нью-Йорка ведёт us_premarket_loop:
    там анализ объединён с брифингом перед открытием США.
    Отправленные слоты пишутся на диск; пропущенный досылается в течение 2 часов."""
    while True:
        try:
            now_utc = datetime.now(timezone.utc)
            beat("btc_analysis")
            for key, slot, sched in btc_due_slots(now_utc):
                late = int((now_utc - sched).total_seconds() // 60)

                def runner(slot=slot):
                    text, error = run_btc_analysis(send=True, slot=slot)
                    return (text is not None and not error), error

                before = _slot_done(key)
                _slot_try(key, "Анализ BTC · " + SESSION_NAMES.get(slot, slot), runner)
                if not before and _slot_done(key) and late >= 5:
                    print("[btc] слот " + key + " отправлен с опозданием " + str(late) + " мин", flush=True)
        except Exception as e:
            print("[btc_analysis_loop] " + type(e).__name__ + ": " + str(e)[:200], flush=True)
        time.sleep(30)

# ═══════════════════════════════════════════════
# ASK ANALYSIS — анализ любого тикера по запросу (Claude Sonnet 5)
# ═══════════════════════════════════════════════
# Тема Telegram: THREAD_ASK_ANALYSIS. Любое сообщение в этой теме трактуется как
# запрос "ТИКЕР ТАЙМФРЕЙМ" (гибкий парсинг). Поддерживает крипто-перпетуалы Bybit
# (category=linear) и токенизированные акции xStocks (category=spot, суффикс x).
# Ответ: картинка (свечи + Volume Profile сбоку с POC/VAH/VAL) через mplfinance +
# короткий текстовый анализ от Sonnet 5 под подписью к фото.
THREAD_ASK_ANALYSIS = 2866

# Известные тикеры xStocks на Bybit (спот, суффикс x к тикеру: AAPL -> AAPLx)
XSTOCKS_TICKERS = {"AAPL", "TSLA", "NVDA", "AMZN", "META", "GOOGL", "GOOG",
                    "COIN", "MCD", "HOOD", "CRCL"}

# Таймфреймы: пользовательский ввод -> код интервала Bybit + подпись
TF_ALIASES = {
    "1m": "1", "1м": "1", "1min": "1",
    "5m": "5", "5м": "5",
    "15m": "15", "15м": "15",
    "30m": "30", "30м": "30",
    "1h": "60", "1ч": "60", "60": "60", "60m": "60",
    "2h": "120", "2ч": "120",
    "4h": "240", "4ч": "240", "240": "240",
    "8h": "480", "8ч": "480",
    "12h": "720", "12ч": "720",
    "1d": "D", "1д": "D", "d": "D", "day": "D", "дн": "D",
    "1w": "W", "1н": "W", "w": "W", "неделя": "W",
}
TF_CODE_LABEL = {
    "1": "1м", "5": "5м", "15": "15м", "30": "30м",
    "60": "1ч", "120": "2ч", "240": "4ч", "480": "8ч", "720": "12ч",
    "D": "1д", "W": "1нед",
}

def parse_analysis_request(text):
    """Парсит свободный текст вида "fartcoinusdt 4h", "HYPE - 4ч", "aapl, 1d" на
    (тикер_raw, tf_code). Разделитель — ЛЮБОЙ пробельный символ (включая
    неразрывный пробел U+00A0 и подобные, которые часто прилетают при копировании
    с телефона) плюс дефис/запятая, регистр не важен. Возвращает None, если не
    удалось распознать структуру."""
    if not text:
        return None
    cleaned = text.strip().lower()
    for sep in ["-", ",", "\u00a0", "\u200b", "\t"]:
        cleaned = cleaned.replace(sep, " ")
    # split() без аргумента разбивает по ЛЮБЫМ пробельным символам и схлопывает
    # повторы — надёжнее, чем split(" ") с ручной фильтрацией пустых элементов
    parts = cleaned.split()
    if len(parts) < 2:
        return None
    tf_raw = parts[-1]
    ticker_raw = "".join(parts[:-1])
    tf_code = TF_ALIASES.get(tf_raw)
    if not tf_code:
        return None
    if not ticker_raw or not ticker_raw.isalnum():
        return None
    return ticker_raw.upper(), tf_code

def debug_text_repr(text):
    """Для диагностики нераспознанных запросов — показывает точный код каждого
    символа сообщения, чтобы отличить обычный пробел от невидимых символов
    (неразрывный пробел, zero-width space и т.п.), которые ломают парсинг."""
    if not text:
        return "(пустая строка)"
    return " ".join("U+%04X(%r)" % (ord(ch), ch) for ch in text[:60])

def resolve_symbol_and_category(ticker_raw):
    """Определяет реальный тикер Bybit и category (linear для крипто-перпетуалов,
    spot для токенизированных акций xStocks). Реальный формат xStocks на Bybit —
    ЗАГЛАВНЫЙ суффикс X слитно с тикером, например TSLAXUSDT (не TSLAxUSDT) —
    подтверждено официальными объявлениями Bybit и live-тикером на TradingView.
    Как и для крипты, результат ПРОВЕРЯЕТСЯ реальным запросом к Bybit API, а не
    просто конструируется вслепую по шаблону — чтобы не наступить на ту же
    ошибку с регистром ещё раз, если формат для какого-то конкретного тикера
    вдруг будет отличаться."""
    base = ticker_raw.replace("USDT", "").replace("USD", "")
    # Пользователь может написать как короткое имя ("AAPL"), так и полный
    # реальный тикер xStocks с суффиксом ("AAPLXUSDT" -> после снятия USDT
    # остаётся "AAPLX") — проверяем оба варианта.
    base_no_x = base[:-1] if base.endswith("X") and base[:-1] in XSTOCKS_TICKERS else base

    if base_no_x in XSTOCKS_TICKERS:
        base = base_no_x
    if base in XSTOCKS_TICKERS:
        stock_candidate = base + "X" + "USDT"
        try:
            url = "https://api.bybit.com/v5/market/tickers?category=spot&symbol=" + stock_candidate
            r = requests.get(url, timeout=6).json()
            if r.get("result", {}).get("list"):
                return stock_candidate, "spot"
        except:
            pass
        # если по каким-то причинам не нашли даже с правильным регистром —
        # не падаем сразу, ниже всё равно попробуем как крипто-перпетуал

    # крипто: пробуем как обычный перпетуал
    for candidate in [ticker_raw, ticker_raw + "USDT" if not ticker_raw.endswith("USDT") else ticker_raw]:
        try:
            url = "https://api.bybit.com/v5/market/tickers?category=linear&symbol=" + candidate
            r = requests.get(url, timeout=6).json()
            if r.get("result", {}).get("list"):
                return candidate, "linear"
        except:
            continue
    return None, None

def get_klines_universal(symbol, category, interval, limit=200):
    """Свечи Bybit для произвольной категории (linear/spot). Возвращает список
    от старых к новым, как и get_btc_klines."""
    try:
        url = ("https://api.bybit.com/v5/market/kline?category=" + category
               + "&symbol=" + symbol + "&interval=" + str(interval) + "&limit=" + str(limit))
        r = requests.get(url, timeout=15).json()
        rows = r.get("result", {}).get("list", [])
        return list(reversed(rows))
    except:
        return []

def build_universal_metrics(rows):
    """Обобщённая версия build_btc_metrics для произвольного тикера/ТФ. Считает
    EMA50/EMA200 (если хватает баров), RSI14, объём к среднему, ближайшие уровни."""
    if len(rows) < 30:
        return None
    closes = [float(r[4]) for r in rows]
    vols   = [float(r[5]) for r in rows]

    ema50  = calc_ema(closes, min(50, len(closes) - 1))
    ema200 = calc_ema(closes, min(200, len(closes) - 1)) if len(closes) >= 60 else None
    rsi14  = calc_rsi(closes, 14)

    cur_vol = vols[-1]
    avg_vol = sum(vols[-21:-1]) / 20 if len(vols) >= 21 else sum(vols[:-1]) / max(len(vols) - 1, 1)
    vol_ratio = cur_vol / avg_vol if avg_vol > 0 else 0

    support, resistance, cur_price = find_support_resistance(rows, lookback=min(60, len(rows)))
    atr = calc_atr(rows, 14)

    return {
        "price": cur_price, "ema50": ema50, "ema200": ema200, "rsi14": rsi14,
        "vol_ratio": vol_ratio, "support": support, "resistance": resistance, "atr": atr,
    }

def find_key_order_blocks(rows, pivot_len=5):
    """Ищет ОДИН самый значимый (по объёму пивота) неотработанный Order Block
    с каждой стороны (bullish/bearish). Логика перенесена с Pine-версии:
    структура рынка определяется по пивотам ЦЕНЫ (highest/lowest за pivot_len),
    смена структуры вниз после серии хаёв формирует bullish OB на последнем
    "бычьем" баре перед разворотом, смена вверх после серии лоу — bearish OB.
    Митигирование: блок считается отработанным, если цена после его формирования
    уже прошла его целиком (закрытие ниже нижней границы для bullish, выше верхней
    для bearish) — такие блоки в отбор не попадают."""
    if len(rows) < pivot_len * 3:
        return None, None

    highs = [float(r[2]) for r in rows]
    lows  = [float(r[3]) for r in rows]
    opens = [float(r[1]) for r in rows]
    closes = [float(r[4]) for r in rows]
    vols  = [float(r[5]) for r in rows]
    n = len(rows)

    candidates_bull = []   # список (top, bottom, volume, bar_idx)
    candidates_bear = []

    for i in range(pivot_len, n - pivot_len):
        window_high = max(highs[i - pivot_len:i])
        window_low  = min(lows[i - pivot_len:i])
        # Смена структуры вниз: текущий хай пробивает недавний минимум window —
        # разворот вниз, ищем последний бычий (close > open) бар перед этим как OB
        if lows[i] < window_low:
            for j in range(i - 1, max(i - pivot_len - 1, -1), -1):
                if closes[j] > opens[j]:
                    # Bull OB зона: [low пивота, hl2 пивота] — как в оригинале Pine.
                    # Митигирование по close < low (не по середине — так было
                    # слишком хрупко, блоки пробивались почти сразу же).
                    top = (highs[j] + lows[j]) / 2
                    bottom = lows[j]
                    candidates_bull.append((top, bottom, vols[j], j))
                    break
        # Смена структуры вверх: текущий лоу пробивает недавний максимум window —
        # разворот вверх, ищем последний медвежий бар перед этим как OB
        if highs[i] > window_high:
            for j in range(i - 1, max(i - pivot_len - 1, -1), -1):
                if closes[j] < opens[j]:
                    # Bear OB зона: [hl2 пивота, high пивота]. Митигирование по
                    # close > high.
                    top = highs[j]
                    bottom = (highs[j] + lows[j]) / 2
                    candidates_bear.append((top, bottom, vols[j], j))
                    break

    def pick_best_unmitigated(candidates, is_bull):
        best = None
        for top, bottom, vol, j in candidates:
            mitigated = False
            for k in range(j + 1, n):
                if is_bull and closes[k] < bottom:
                    mitigated = True
                    break
                if not is_bull and closes[k] > top:
                    mitigated = True
                    break
            if mitigated:
                continue
            if best is None or vol > best[2]:
                best = (top, bottom, vol, j)
        return best

    best_bull = pick_best_unmitigated(candidates_bull, True)
    best_bear = pick_best_unmitigated(candidates_bear, False)

    bull_zone = {"top": best_bull[0], "bottom": best_bull[1]} if best_bull else None
    bear_zone = {"top": best_bear[0], "bottom": best_bear[1]} if best_bear else None
    return bull_zone, bear_zone

def calc_volume_profile(rows, bins=40):
    """Volume Profile на Python: распределяет объём каждого бара пропорционально
    по ценовым бинам между его low и high (упрощённая версия — без раздельного
    веса тела/теней, аналог weightBody=False в Pine). Возвращает (poc, vah, val,
    bin_edges, bin_volumes) для отрисовки боковой гистограммы."""
    highs = [float(r[2]) for r in rows]
    lows  = [float(r[3]) for r in rows]
    vols  = [float(r[5]) for r in rows]

    top = max(highs)
    btm = min(lows)
    if top <= btm:
        return None
    step = (top - btm) / bins
    bin_vols = [0.0] * bins

    for h, l, v in zip(highs, lows, vols):
        r1 = max(0, min(bins - 1, int((l - btm) / step)))
        r2 = max(0, min(bins - 1, int((h - btm) / step)))
        per = v / (r2 - r1 + 1)
        for i in range(r1, r2 + 1):
            bin_vols[i] += per

    total_v = sum(bin_vols)
    if total_v <= 0:
        return None
    poc_idx = bin_vols.index(max(bin_vols))
    poc = btm + step * (poc_idx + 0.5)

    up_i, dn_i = poc_idx, poc_idx
    va = bin_vols[poc_idx]
    while va < total_v * 0.7 and (up_i < bins - 1 or dn_i > 0):
        v_up = bin_vols[up_i + 1] if up_i < bins - 1 else -1
        v_dn = bin_vols[dn_i - 1] if dn_i > 0 else -1
        if v_up >= v_dn:
            up_i += 1
            va += max(v_up, 0)
        else:
            dn_i -= 1
            va += max(v_dn, 0)
    vah = btm + step * (up_i + 1)
    val = btm + step * dn_i

    bin_edges = [btm + step * i for i in range(bins + 1)]
    return {"poc": poc, "vah": vah, "val": val, "bin_edges": bin_edges, "bin_volumes": bin_vols}

def plot_analysis_chart(rows, metrics, profile, ticker_label, tf_label, order_blocks=None):
    """Рисует свечной график (mplfinance) с EMA50/200, горизонтальными POC/VAH/VAL,
    боковой гистограммой Volume Profile справа, и (если найдены) зонами Order
    Blocks — по одной самой значимой неотработанной зоне с каждой стороны.
    Сохраняет PNG во временный файл и возвращает путь к нему."""
    import mplfinance as mpf
    import pandas as pd
    import matplotlib.pyplot as plt
    import matplotlib.gridspec as gridspec

    df = pd.DataFrame(rows, columns=["time", "open", "high", "low", "close", "volume", "turnover"])
    df["time"] = pd.to_datetime(df["time"].astype(float), unit="ms")
    df = df.set_index("time")
    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = df[col].astype(float)

    fig = plt.figure(figsize=(11, 6), facecolor="#0d1117")
    gs = gridspec.GridSpec(1, 5, figure=fig, wspace=0.02)
    ax_chart = fig.add_subplot(gs[0, 0:4])
    ax_profile = fig.add_subplot(gs[0, 4], sharey=ax_chart)

    # При использовании внешних осей (наш случай — свечи + отдельная боковая
    # панель профиля) каждый addplot ОБЯЗАН явно указывать свою ось через ax=,
    # иначе mplfinance выбрасывает ValueError при попытке смешать внешний ax
    # у mpf.plot() с addplot без собственной оси.
    addplots = []
    closes = df["close"].tolist()
    if metrics.get("ema50"):
        ema50_series = pd.Series(pd.Series(closes).ewm(span=min(50, len(closes) - 1), adjust=False).mean().values, index=df.index)
        addplots.append(mpf.make_addplot(ema50_series, ax=ax_chart, color="orange", width=1))
    if metrics.get("ema200") and len(closes) >= 60:
        ema200_series = pd.Series(pd.Series(closes).ewm(span=min(200, len(closes) - 1), adjust=False).mean().values, index=df.index)
        addplots.append(mpf.make_addplot(ema200_series, ax=ax_chart, color="purple", width=1))

    mc = mpf.make_marketcolors(up="#26a69a", down="#f23645", inherit=True)
    style = mpf.make_mpf_style(base_mpf_style="nightclouds", marketcolors=mc, facecolor="#0d1117", edgecolor="#0d1117", gridcolor="#222")

    mpf.plot(df, type="candle", ax=ax_chart, style=style, addplot=addplots, warn_too_much_data=1000)

    if profile:
        bin_centers = [(profile["bin_edges"][i] + profile["bin_edges"][i+1]) / 2 for i in range(len(profile["bin_volumes"]))]
        bin_height = profile["bin_edges"][1] - profile["bin_edges"][0]
        ax_profile.barh(bin_centers, profile["bin_volumes"], height=bin_height, color="#3b5ba5", alpha=0.85)
        ax_profile.set_facecolor("#0d1117")
        ax_profile.axis("off")

        for lvl, color, label in [(profile["poc"], "#ffeb3b", "POC"), (profile["vah"], "#ff5252", "VAH"), (profile["val"], "#ff5252", "VAL")]:
            ax_chart.axhline(lvl, color=color, linewidth=1, linestyle="--", alpha=0.8)

    if order_blocks:
        import matplotlib.patches as patches
        x_left = df.index[0]
        x_right = df.index[-1]
        bull_ob, bear_ob = order_blocks
        if bull_ob:
            # x в координатах осей (0..1 = вся ширина графика), y — реальные цены
            rect = patches.Rectangle(
                (0, bull_ob["bottom"]), 1, bull_ob["top"] - bull_ob["bottom"],
                facecolor="#2962ff", alpha=0.18, edgecolor="#2962ff", linewidth=1, zorder=0
            )
            rect.set_transform(ax_chart.get_yaxis_transform())
            ax_chart.add_patch(rect)
        if bear_ob:
            rect = patches.Rectangle(
                (0, bear_ob["bottom"]), 1, bear_ob["top"] - bear_ob["bottom"],
                facecolor="#f23645", alpha=0.18, edgecolor="#f23645", linewidth=1, zorder=0
            )
            rect.set_transform(ax_chart.get_yaxis_transform())
            ax_chart.add_patch(rect)

    ax_chart.set_title(ticker_label + " · " + tf_label, color="white", fontsize=13, loc="left")
    fig.patch.set_facecolor("#0d1117")

    path = "/tmp/ask_analysis_" + str(int(time.time())) + ".png"
    fig.savefig(path, facecolor=fig.get_facecolor(), bbox_inches="tight", dpi=110)
    plt.close(fig)
    return path

TELEGRAM_CAPTION_LIMIT = 1024   # жёсткий лимит Telegram на длину caption к фото

def send_telegram_photo(photo_path, caption, thread_id=None):
    """Отправка изображения в Telegram (sendPhoto). В отличие от прежней версии,
    ПРОВЕРЯЕТ ответ Telegram и возвращает (ok, error) — раньше ошибка (например
    превышение лимита в 1024 символа на caption) проглатывалась молча, и бот
    просто ничего не отправлял без единого следа в логах."""
    url = "https://api.telegram.org/bot" + BOT_TOKEN + "/sendPhoto"
    try:
        with open(photo_path, "rb") as f:
            files = {"photo": f}
            data = {"chat_id": GROUP_CHAT_ID, "caption": caption, "parse_mode": "HTML"}
            if thread_id is not None:
                data["message_thread_id"] = thread_id
            r = requests.post(url, data=data, files=files, timeout=30)
        if r.status_code != 200:
            return False, "Telegram sendPhoto HTTP " + str(r.status_code) + ": " + r.text[:300]
        return True, None
    except Exception as e:
        return False, "Ошибка отправки фото: " + type(e).__name__ + ": " + str(e)

def build_ask_analysis_prompt(ticker_label, tf_label, metrics, profile, bull_ob=None, bear_ob=None):
    """Промпт для короткого текстового анализа (Sonnet 5) на основе точных цифр,
    посчитанных Python — без картинки, картинка формируется отдельно кодом."""
    system_prompt = (
        "Ты — крипто/фондовый аналитик, дающий краткий комментарий по запрошенному "
        "инструменту для приватного Telegram-канала. Используй ТОЛЬКО данные, "
        "переданные ниже, не выдумывай цифры. Формат ответа: 3-5 коротких "
        "предложений простым текстом (без HTML, без markdown) — текущая структура "
        "тренда, что говорит объём, где ключевые уровни (POC/VAH/VAL, "
        "поддержка/сопротивление, и Order Block если есть — это зона, где стоит "
        "ожидать реакции цены), и краткий вывод о том, на что смотреть дальше. "
        "Без гарантий и рекомендаций 'покупай/продавай' — только описание картины."
    )
    lines = []
    lines.append(ticker_label + " · " + tf_label)
    lines.append("Цена: " + fmt_price(metrics["price"]))
    if metrics.get("ema50"):
        lines.append("EMA50: " + fmt_price(metrics["ema50"]))
    if metrics.get("ema200"):
        lines.append("EMA200: " + fmt_price(metrics["ema200"]))
    if metrics.get("rsi14") is not None:
        lines.append("RSI(14): " + "{:.1f}".format(metrics["rsi14"]))
    lines.append("Объём текущего бара к среднему: ×" + "{:.2f}".format(metrics["vol_ratio"]))
    if metrics.get("support"):
        lines.append("Ближайшая поддержка: " + fmt_price(metrics["support"]))
    if metrics.get("resistance"):
        lines.append("Ближайшее сопротивление: " + fmt_price(metrics["resistance"]))
    if profile:
        lines.append("POC: " + fmt_price(profile["poc"]))
        lines.append("VAH: " + fmt_price(profile["vah"]) + " / VAL: " + fmt_price(profile["val"]))
    if bull_ob:
        lines.append("Order Block (бычий, зона спроса): " + fmt_price(bull_ob["bottom"]) + "-" + fmt_price(bull_ob["top"]))
    if bear_ob:
        lines.append("Order Block (медвежий, зона предложения): " + fmt_price(bear_ob["bottom"]) + "-" + fmt_price(bear_ob["top"]))
    user_prompt = "\n".join(lines)
    return system_prompt, user_prompt

def call_claude_sonnet(system_prompt, user_prompt, max_tokens=500):
    """Вызов Anthropic API с моделью Sonnet 5 (дешевле Opus, используется только
    для интерактивного модуля Ask Analysis — расписанные модули остаются на Opus)."""
    if not ANTHROPIC_API_KEY:
        return None, "ANTHROPIC_API_KEY не задан"
    try:
        url = "https://api.anthropic.com/v1/messages"
        headers = {
            "x-api-key": ANTHROPIC_API_KEY,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        }
        payload = {
            "model": "claude-sonnet-5",
            "max_tokens": max_tokens,
            "system": system_prompt,
            "messages": [{"role": "user", "content": user_prompt}],
        }
        r = requests.post(url, headers=headers, json=payload, timeout=60)
        if r.status_code != 200:
            return None, "HTTP " + str(r.status_code) + ": " + r.text[:500]
        data = r.json()
        blocks = data.get("content", [])
        text = "\n".join(b.get("text", "") for b in blocks if b.get("type") == "text").strip()
        if not text:
            return None, "Пустой ответ от API"
        return text, None
    except requests.exceptions.Timeout:
        return None, "TIMEOUT"
    except Exception as e:
        return None, "OTHER: " + type(e).__name__ + ": " + str(e)

# Простая защита от спама: не чаще 1 запроса раз в 20 секунд от всей группы суммарно
_ask_analysis_lock = threading.Lock()
_ask_analysis_last_ts = 0
ASK_ANALYSIS_COOLDOWN_SEC = 20

def run_ask_analysis(raw_text):
    """Полный проход: парсинг запроса -> резолв тикера -> свечи -> метрики ->
    Volume Profile -> картинка -> текст от Sonnet -> отправка фото с подписью.
    Возвращает (ok, error) для диагностики."""
    global _ask_analysis_last_ts
    with _ask_analysis_lock:
        now_ts = time.time()
        if now_ts - _ask_analysis_last_ts < ASK_ANALYSIS_COOLDOWN_SEC:
            return False, "Слишком частые запросы, подождите немного"
        _ask_analysis_last_ts = now_ts

    parsed = parse_analysis_request(raw_text)
    if not parsed:
        return False, ("Не удалось распознать запрос. Формат: ТИКЕР ТАЙМФРЕЙМ, "
                        "например 'fartcoinusdt 4h' или 'aapl 1d'.\n"
                        "Диагностика символов: " + debug_text_repr(raw_text))

    ticker_raw, tf_code = parsed
    symbol, category = resolve_symbol_and_category(ticker_raw)
    if not symbol:
        return False, "Тикер '" + ticker_raw + "' не найден на Bybit"

    rows = get_klines_universal(symbol, category, tf_code, limit=200)
    if len(rows) < 30:
        return False, "Недостаточно данных по свечам для " + symbol

    metrics = build_universal_metrics(rows)
    if metrics is None:
        return False, "Не удалось посчитать метрики"

    profile = calc_volume_profile(rows, bins=40)
    bull_ob, bear_ob = find_key_order_blocks(rows, pivot_len=5)

    tf_label = TF_CODE_LABEL.get(tf_code, tf_code)
    ticker_label = ticker_raw

    try:
        chart_path = plot_analysis_chart(rows, metrics, profile, ticker_label, tf_label, order_blocks=(bull_ob, bear_ob))
    except Exception as e:
        return False, "Ошибка отрисовки графика: " + str(e)

    system_prompt, user_prompt = build_ask_analysis_prompt(ticker_label, tf_label, metrics, profile, bull_ob, bear_ob)
    text, error = call_claude_sonnet(system_prompt, user_prompt)
    if error:
        text = "(текстовый анализ недоступен: " + error + ")"

    line = "------------------------------"
    # Короткая подпись — только факты, всегда идёт вместе с фото
    short_caption_parts = [
        "<b>" + ticker_label + " · " + tf_label + "</b>",
        "Цена: " + fmt_price(metrics["price"]),
    ]
    if profile:
        short_caption_parts.append("POC " + fmt_price(profile["poc"])
                              + " · область " + fmt_price(profile["val"])
                              + "–" + fmt_price(profile["vah"]))
    if bull_ob:
        short_caption_parts.append("&#128994; OB (спрос): " + fmt_price(bull_ob["bottom"]) + "–" + fmt_price(bull_ob["top"]))
    if bear_ob:
        short_caption_parts.append("&#128308; OB (предложение): " + fmt_price(bear_ob["bottom"]) + "–" + fmt_price(bear_ob["top"]))
    short_caption = "\n".join(short_caption_parts)

    # Полная подпись с текстом анализа — используется, только если укладывается
    # в лимит Telegram (1024 символа на caption к фото). Если текст анализа
    # слишком длинный (частый случай для более "многословных" ответов Sonnet,
    # например по BTC) — фото уходит с короткой подписью, а полный текст
    # отправляется следующим отдельным сообщением через send_telegram.
    full_caption = short_caption + "\n" + line + "\n" + text
    if len(full_caption) <= TELEGRAM_CAPTION_LIMIT:
        caption_to_send = full_caption
        send_text_separately = None
    else:
        caption_to_send = short_caption
        send_text_separately = line + "\n" + text

    photo_ok, photo_error = send_telegram_photo(chart_path, caption_to_send, THREAD_ASK_ANALYSIS)
    try:
        os.remove(chart_path)
    except:
        pass

    if not photo_ok:
        return False, photo_error

    if send_text_separately:
        send_telegram(send_text_separately, THREAD_ASK_ANALYSIS)

    return True, None


# Фоновый поток отслеживания цен Bybit
price_thread = threading.Thread(target=price_tracker_loop, daemon=True)
price_thread.start()

# Фоновый поток отслеживания китовых сделок (крупные сделки на бирже)
if WHALES_ENABLED:
    whale_thread = threading.Thread(target=whale_tracker_loop, daemon=True)
    whale_thread.start()

# Фоновый поток ончейн-китов (спотовые закупки Ethereum + Solana)
if WHALES_ENABLED:
    onchain_thread = threading.Thread(target=onchain_whale_loop, daemon=True)
    onchain_thread.start()

# Фоновый поток алертов по всплескам объёма (наши тикеры)
if VOLUME_ENABLED:
    volume_thread = threading.Thread(target=volume_alert_loop, daemon=True)
    volume_thread.start()

# Фоновый поток анализа BTC (Claude Opus 5, 06:00 / 14:00 / 22:00 по Дубаю)
btc_analysis_thread = threading.Thread(target=btc_analysis_loop, daemon=True)
btc_analysis_thread.start()

# ═══════════════════════════════════════════════
# АНАЛИЗ ПЕРЕД ОТКРЫТИЕМ БИРЖИ США (Claude Opus, тема General)
# ═══════════════════════════════════════════════
# NYSE открывается в 9:30 по Нью-Йорку. Летнее время в США считаем сами (без внешних
# библиотек часовых поясов): с 2-го воскресенья марта по 1-е воскресенье ноября — UTC-4,
# иначе UTC-5. Только будни, праздники NYSE пропускаем.
US_PREMARKET_LEAD_MIN = 30          # за сколько минут до открытия отправлять
US_PREMARKET_MODEL    = None   # берётся CLAUDE_MODEL (Opus) — см. run_us_premarket
NYSE_HOLIDAYS = {
    # 2026
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19",
    "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    # 2027
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18",
    "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
}

def _nth_sunday(year, month, n):
    d = datetime(year, month, 1)
    first_sun = 1 + (6 - d.weekday()) % 7
    return first_sun + 7 * (n - 1)

def ny_utc_offset_hours(dt_utc):
    """-4 летом (EDT), -5 зимой (EST). Переход в 2:00 по местному времени."""
    y = dt_utc.year
    start = datetime(y, 3, _nth_sunday(y, 3, 2), 7, tzinfo=timezone.utc)    # 2:00 EST = 7:00 UTC
    end = datetime(y, 11, _nth_sunday(y, 11, 1), 6, tzinfo=timezone.utc)   # 2:00 EDT = 6:00 UTC
    return -4 if start <= dt_utc < end else -5

def next_us_open_info(now_utc=None):
    """Возвращает (open_dt_dubai, is_trading_day) для сегодняшней даты Нью-Йорка."""
    now_utc = now_utc or datetime.now(timezone.utc)
    off = ny_utc_offset_hours(now_utc)
    ny_now = now_utc + timedelta(hours=off)
    open_utc = datetime(ny_now.year, ny_now.month, ny_now.day, 9, 30, tzinfo=timezone.utc) - timedelta(hours=off)
    is_trading = ny_now.weekday() < 5 and ny_now.strftime("%Y-%m-%d") not in NYSE_HOLIDAYS
    return open_utc.astimezone(DUBAI_TZ), is_trading

def yahoo_quote(symbol):
    """Последняя цена и изменение к предыдущему закрытию (%) по Yahoo. (price, change) или (None, None)."""
    try:
        url = "https://query1.finance.yahoo.com/v8/finance/chart/" + symbol + "?interval=1d&range=5d"
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        r = requests.get(url, headers=headers, timeout=8).json()
        res = r["chart"]["result"][0]
        meta = res.get("meta", {})
        price = meta.get("regularMarketPrice")
        closes = [x for x in res["indicators"]["quote"][0]["close"] if x is not None]
        if price is None and closes:
            price = closes[-1]
        prev = closes[-2] if len(closes) >= 2 else None
        if price is None:
            return None, None
        change = (price - prev) / prev * 100 if prev else None
        return float(price), change
    except:
        return None, None

US_MACRO_SYMBOLS = [
    ("ES=F",      "S&P 500 (ES)",   "fut"),
    ("NQ=F",      "Nasdaq (NQ)",    "fut"),
    ("YM=F",      "Dow (YM)",       "fut"),
    ("^VIX",      "VIX",            "risk"),
    ("DX-Y.NYB",  "DXY",            "risk"),
    ("^TNX",      "US10Y, %",       "risk"),
    ("JPY=X",     "USDJPY",         "risk"),
    ("CL=F",      "Нефть WTI",      "risk"),
    ("GC=F",      "Золото",         "risk"),
]

def bybit_ticker(symbol, category):
    try:
        r = requests.get("https://api.bybit.com/v5/market/tickers?category=" + category + "&symbol=" + symbol,
                         timeout=8).json()
        lst = r.get("result", {}).get("list", [])
        if lst:
            return float(lst[0]["lastPrice"]), float(lst[0].get("price24hPcnt") or 0) * 100
    except:
        pass
    return None, None

def get_us_calendar_today():
    """Макро-события США на сегодня (High/Medium) из бесплатного календаря ForexFactory.
    Возвращает список строк 'HH:MM (Дубай) · событие · прогноз/пред.' или None, если недоступно."""
    try:
        r = requests.get("https://nfs.faireconomy.media/ff_calendar_thisweek.json",
                         headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
        events = r.json()
    except:
        return None
    today = now_local().date()
    out = []
    for e in events:
        try:
            if e.get("country") != "USD" or e.get("impact") not in ("High", "Medium"):
                continue
            dt = datetime.fromisoformat(e["date"]).astimezone(DUBAI_TZ)
            if dt.date() != today:
                continue
            mark = "&#128308;" if e.get("impact") == "High" else "&#128992;"
            extra = []
            if e.get("forecast"):
                extra.append("прогноз " + str(e["forecast"]))
            if e.get("previous"):
                extra.append("пред. " + str(e["previous"]))
            out.append((dt, mark + " " + dt.strftime("%H:%M") + " · " + html_escape(str(e.get("title", "")))
                        + (" (" + ", ".join(extra) + ")" if extra else "")))
        except:
            continue
    out.sort(key=lambda x: x[0])
    return [x[1] for x in out]

def get_us_market_headlines(limit=6):
    sources = [
        "https://www.cnbc.com/id/20910258/device/rss/rss.html",
        "https://finance.yahoo.com/news/rssindex",
    ]
    headlines = []
    for url in sources:
        try:
            r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=6)
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:4]:
                t = item.find("title")
                if t is not None and t.text:
                    headlines.append(t.text.strip()[:140])
                if len(headlines) >= limit:
                    return headlines
        except:
            continue
    return headlines

def html_escape(text):
    return (text or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

def fmt_chg(ch):
    return "н/д" if ch is None else "{:+.2f}".format(ch) + "%"

def run_us_premarket(send=True):
    now = now_local()
    open_dt, _ = next_us_open_info()
    line = "------------------------------"
    data_lines = []   # для промпта

    fut_block, risk_block = [], []
    for sym, label, kind in US_MACRO_SYMBOLS:
        price, ch = yahoo_quote(sym)
        if price is None:
            continue
        txt = label + ": " + fmt_price(price) + " (" + fmt_chg(ch) + ")"
        (fut_block if kind == "fut" else risk_block).append(txt)
        data_lines.append(txt)

    crypto_block = []
    for coin in ("BTC", "ETH"):
        p, ch = bybit_ticker(coin + "USDT", "linear")
        if p is not None:
            txt = coin + ": $" + fmt_price(p) + " (" + fmt_chg(ch) + " за 24ч)"
            crypto_block.append(txt)
            data_lines.append(txt)

    xs = []
    for t in sorted(XSTOCKS_TICKERS - {"GOOG"}):
        p, ch = bybit_ticker(t + "XUSDT", "spot")
        if p is not None:
            xs.append((t, p, ch))
        time.sleep(0.1)
    xs.sort(key=lambda x: abs(x[2] or 0), reverse=True)
    xs_lines = [t + " $" + fmt_price(p) + " (" + fmt_chg(ch) + ")" for t, p, ch in xs]
    if xs_lines:
        data_lines.append("xStocks на Bybit (24ч): " + "; ".join(xs_lines))

    calendar = get_us_calendar_today()
    if calendar:
        data_lines.append("События США сегодня: " + "; ".join(c.split(" ", 1)[1] for c in calendar))
    elif calendar is not None:
        data_lines.append("События США сегодня: значимых нет")

    news = get_us_market_headlines()
    if news:
        data_lines.append("Новости рынка США: " + " | ".join(news))

    # Вывод: анализ BTC (техника, макро, деривативы, сессии) с учётом данных перед открытием США.
    # Один вызов Opus вместо двух отдельных сообщений.
    analysis, err, mood = generate_btc_analysis(slot="ny", extra_lines=data_lines, want_mood=True,
                                                record=send, max_chars=2300)
    mood_line = ""
    if mood:
        emoji = "&#128994;" if "ON" in mood else ("&#128308;" if "OFF" in mood else "&#9898;")
        mood_line = emoji + " <b>" + html_escape(mood) + "</b>"
    if analysis:
        summary = analysis
    else:
        summary = "&#9888; Анализ недоступен: " + html_escape(err or "")

    parts = [
        "&#127482;&#127480; <b>ПЕРЕД ОТКРЫТИЕМ США</b>",
        now.strftime("%d.%m.%Y  %H:%M") + " " + DUBAI_LABEL + " · открытие NYSE в " + open_dt.strftime("%H:%M"),
        line,
    ]
    if fut_block:
        parts += ["&#128200; <b>ФЬЮЧЕРСЫ</b>"] + fut_block + [line]
    if risk_block:
        parts += ["&#127777; <b>ФОН РИСКА</b>"] + risk_block + [line]
    if crypto_block:
        parts += ["&#129377; <b>КРИПТА</b>"] + crypto_block + [line]
    if xs_lines:
        parts += ["&#127970; <b>xSTOCKS (Bybit, 24ч)</b>"] + xs_lines + [line]
    parts += ["&#128197; <b>СОБЫТИЯ ДНЯ (США)</b>"]
    if calendar is None:
        parts += ["календарь недоступен"]
    elif calendar:
        parts += calendar
    else:
        parts += ["значимых событий нет"]
    head = "\n".join(parts + [line])
    tail = "\n".join(["&#8383; <b>АНАЛИЗ BTC</b> · открытие сессии: США" + ((" · " + mood_line) if mood_line else ""),
                      summary, line, "<i>Usoltsev Signals · " + CLAUDE_MODEL + "</i>"])
    text = head + "\n" + tail
    sent = None
    if send:
        if len(text) <= 4000:
            sent = send_telegram(text, THREAD_GENERAL)
        else:
            # не влезает в лимит Telegram — два сообщения подряд
            sent = send_telegram(head, THREAD_GENERAL)
            sent = send_telegram_long(tail, THREAD_GENERAL) and sent
    return text, sent

def us_premarket_loop():
    """Брифинг перед открытием США за 30 минут (в торговый день — вместе с анализом BTC).
    Факт отправки лежит на диске: пропущенный из-за перезапуска брифинг досылается в
    течение 2 часов, а не теряется, как раньше, из-за двухминутного окна в памяти."""
    while True:
        try:
            now_utc = datetime.now(timezone.utc)
            beat("us_premarket")
            open_dubai, is_trading = next_us_open_info(now_utc)
            send_at = open_dubai - timedelta(minutes=US_PREMARKET_LEAD_MIN)
            now_d = now_utc.astimezone(DUBAI_TZ)
            if send_at <= now_d <= send_at + timedelta(minutes=SLOT_CATCHUP_MIN):
                key = "premarket-" + send_at.strftime("%Y-%m-%d")

                def runner(is_trading=is_trading):
                    if is_trading:
                        text, sent = run_us_premarket(send=True)   # брифинг + анализ BTC одним сообщением
                        return bool(sent), (None if sent else "сообщение не ушло в Telegram")
                    text, error = run_btc_analysis(send=True, slot="ny")   # выходной/праздник: только анализ BTC
                    return (text is not None and not error), error

                _slot_try(key, "Брифинг перед открытием США", runner)
        except Exception as e:
            print("[us_premarket_loop] " + type(e).__name__ + ": " + str(e)[:200], flush=True)
        time.sleep(30)

@app.route("/test_us_premarket")
def test_us_premarket():
    """Превью брифинга перед открытием США. ?send=1 — отправить в General."""
    text, sent = run_us_premarket(send=(request.args.get("send") == "1"))
    open_dt, is_trading = next_us_open_info()
    return ("Открытие NYSE сегодня: " + open_dt.strftime("%d.%m %H:%M") + " (Дубай), торговый день: "
            + str(is_trading) + "\nОтправлено в Telegram: " + str(sent)
            + "\n\n" + text), 200, {"Content-Type": "text/plain; charset=utf-8"}

# ═══════════════════════════════════════════════
# ЖУРНАЛ КИТОВ: предсказывает ли китовый поток движение цены?
# ═══════════════════════════════════════════════
# Каждую 4-часовую сводку пишем по ВСЕМ монетам WHALE_COINS (включая нулевой поток — это
# контрольная группа): net, покупки/продажи, цена. Потом дописываем цену через 4/12/24 часа.
# Отчёт /whalestats группирует замеры по силе потока и показывает, как часто цена шла
# в сторону потока и средний ход.
WHALE_JOURNAL_FILE      = "whale_journal.json"
WHALE_JOURNAL_KEEP_DAYS = 90
WHALE_HORIZONS_H        = [4, 12, 24]
WHALE_JOURNAL_CHECK_SEC = 600
WHALE_WEEKLY_HOUR_DUBAI = 20
WHALE_WEEKLY_MINUTE     = 5
whale_journal_lock = threading.Lock()

def whale_coin_symbol(coin):
    sym = whale_symbol_cache.get(coin)
    return sym or (coin + "USDT")

def get_all_linear_prices():
    """Один запрос — цены всех перпетуалов Bybit: {symbol: lastPrice}."""
    try:
        r = requests.get("https://api.bybit.com/v5/market/tickers?category=linear", timeout=15).json()
        return {x["symbol"]: float(x["lastPrice"]) for x in r.get("result", {}).get("list", [])
                if x.get("lastPrice")}
    except:
        return {}

def get_price_at(symbol, ts):
    """Цена закрытия 5-минутной свечи, в которую попадает момент ts (сек)."""
    try:
        start = int(ts // 300 * 300) * 1000
        r = requests.get("https://api.bybit.com/v5/market/kline?category=linear&symbol=" + symbol
                         + "&interval=5&start=" + str(start) + "&limit=1", timeout=10).json()
        lst = r.get("result", {}).get("list", [])
        if lst:
            return float(lst[0][4])
    except:
        pass
    return None

def whale_journal_record(entries):
    """Записывает замер по всем монетам за прошедшее 4-часовое окно."""
    try:
        prices = get_all_linear_prices()
        agg = {}
        for e in entries:
            cat = e.get("category")
            if cat not in ("buy", "sell"):
                continue
            a = agg.setdefault(e.get("coin", "?"), {"buy": 0.0, "sell": 0.0, "nb": 0, "ns": 0})
            v = float(e.get("value", 0) or 0)
            if cat == "buy":
                a["buy"] += v; a["nb"] += 1
            else:
                a["sell"] += v; a["ns"] += 1
        ts = int(time.time())
        rows = []
        for coin in WHALE_COINS:
            sym = whale_coin_symbol(coin)
            p0 = prices.get(sym)
            if not p0:
                continue
            a = agg.get(coin, {"buy": 0.0, "sell": 0.0, "nb": 0, "ns": 0})
            rows.append({"ts": ts, "coin": coin, "sym": sym, "net": round(a["buy"] - a["sell"]),
                         "buy": round(a["buy"]), "sell": round(a["sell"]), "nb": a["nb"], "ns": a["ns"],
                         "p0": p0, "p4": None, "p12": None, "p24": None})
        with whale_journal_lock:
            data = load_json_file(WHALE_JOURNAL_FILE, {"rows": []})
            data["rows"].extend(rows)
            cutoff = ts - WHALE_JOURNAL_KEEP_DAYS * 86400
            data["rows"] = [r for r in data["rows"] if r["ts"] >= cutoff]
            save_json_file(WHALE_JOURNAL_FILE, data)
    except:
        pass

def whale_journal_fill_once(max_fetch=300):
    """Дописывает цены через 4/12/24ч для созревших замеров."""
    now = time.time()
    fetched = 0
    with whale_journal_lock:
        data = load_json_file(WHALE_JOURNAL_FILE, {"rows": []})
        changed = False
        for r in data["rows"]:
            for h in WHALE_HORIZONS_H:
                key = "p" + str(h)
                if r.get(key) is None and now >= r["ts"] + h * 3600 + 300:
                    if fetched >= max_fetch:
                        break
                    p = get_price_at(r["sym"], r["ts"] + h * 3600)
                    fetched += 1
                    if p:
                        r[key] = p
                        changed = True
                    time.sleep(0.05)
        if changed:
            save_json_file(WHALE_JOURNAL_FILE, data)
    return fetched

def whale_journal_loop():
    time.sleep(120)
    while True:
        try:
            whale_journal_fill_once()
        except:
            pass
        time.sleep(WHALE_JOURNAL_CHECK_SEC)

WHALE_BUCKETS = [
    (">+$500k",     lambda n: n >= 500000,             1),
    ("+$100–500k",  lambda n: 100000 <= n < 500000,    1),
    ("слабо/нет",   lambda n: -100000 < n < 100000,    0),
    ("−$100–500k",  lambda n: -500000 < n <= -100000, -1),
    ("<−$500k",     lambda n: n <= -500000,           -1),
]

def _whale_bucket_stats(rows):
    """Строки таблицы для набора замеров."""
    out = []
    for label, cond, sign in WHALE_BUCKETS:
        rs = [r for r in rows if cond(r["net"])]
        cells = []
        for h in WHALE_HORIZONS_H:
            key = "p" + str(h)
            moves = [(r[key] - r["p0"]) / r["p0"] * 100 for r in rs if r.get(key) and r["p0"]]
            if not moves:
                cells.append("     —     ")
                continue
            if sign >= 0:
                hit = sum(1 for m in moves if m > 0) / len(moves) * 100
                arrow = "↑"
            else:
                hit = sum(1 for m in moves if m < 0) / len(moves) * 100
                arrow = "↓"
            avg = sum(moves) / len(moves)
            cells.append(arrow + "{:>3.0f}% {:>+5.1f}%".format(hit, avg))
        out.append("{:<11} {:>5}  ".format(label, len(rs)) + "  ".join(cells))
    return out

def format_whale_journal_report(days=30):
    since = time.time() - days * 86400
    with whale_journal_lock:
        rows = [r for r in load_json_file(WHALE_JOURNAL_FILE, {"rows": []})["rows"] if r["ts"] >= since]
    head = "&#128011; <b>КИТЫ → ЦЕНА · " + str(days) + " дн. · " + str(len(rows)) + " замеров</b>"
    if not rows:
        return head + "\nДанных пока нет — журнал копится каждые 4 часа."
    hdr = "{:<11} {:>5}  ".format("Net-поток", "N") + "  ".join("{:^11}".format("через " + str(h) + "ч") for h in WHALE_HORIZONS_H)
    body = [hdr] + _whale_bucket_stats(rows)
    for coin in ("BTC", "ETH"):
        cr = [r for r in rows if r["coin"] == coin]
        if cr:
            body += ["", coin + ":"] + _whale_bucket_stats(cr)
    first = datetime.fromtimestamp(min(r["ts"] for r in rows), DUBAI_TZ).strftime("%d.%m")
    return (head + "\nс " + first + " · ↑/↓ — как часто цена шла в сторону потока, рядом средний ход цены\n"
            + "<pre>" + html_escape("\n".join(body)) + "</pre>\n"
            + "<i>Связь есть, если у крупных потоков заметно больше 50% и лучше строки «слабо/нет».</i>")

def weekly_whale_report():
    try:
        send_telegram(format_whale_journal_report(30), THREAD_WHALE)
    except:
        pass

@app.route("/test_whale_journal")
def test_whale_journal():
    """Журнал китов: число замеров и превью отчёта. ?fill=1 — дописать созревшие цены сейчас."""
    filled = whale_journal_fill_once() if request.args.get("fill") == "1" else 0
    days = int(request.args.get("days", "30") or 30)
    data = load_json_file(WHALE_JOURNAL_FILE, {"rows": []})
    return ("Замеров всего: " + str(len(data["rows"])) + " · запрошено цен сейчас: " + str(filled)
            + "\n\n" + format_whale_journal_report(days)), 200, {"Content-Type": "text/plain; charset=utf-8"}


def tg_api(method, payload):
    try:
        r = requests.post("https://api.telegram.org/bot" + BOT_TOKEN + "/" + method, json=payload, timeout=15)
        return r.json()
    except Exception as e:
        return {"ok": False, "description": str(e)}

@app.route("/setup_signal_topics")
def setup_signal_topics():
    """Создаёт темы 30м/1ч/2ч/4ч (только недостающие) и сохраняет их ID. ?confirm=1 — выполнить."""
    data = load_json_file(SIGNAL_TOPICS_FILE, {})
    if request.args.get("confirm") != "1":
        return json.dumps({"will_create": [n for tf, n in SIGNAL_TOPIC_NAMES if tf not in data],
                           "existing": data}, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}
    results = {}
    for tf, name in SIGNAL_TOPIC_NAMES:
        if tf in data:
            results[tf] = "уже есть: " + str(data[tf])
            continue
        r = tg_api("createForumTopic", {"chat_id": GROUP_CHAT_ID, "name": name})
        if r.get("ok"):
            data[tf] = r["result"]["message_thread_id"]
            results[tf] = "создана: " + str(data[tf])
        else:
            results[tf] = "ошибка: " + str(r.get("description"))
    save_json_file(SIGNAL_TOPICS_FILE, data)
    apply_signal_topics()
    return json.dumps({"results": results, "tf_to_thread": TF_TO_THREAD}, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/delete_old_signal_topics")
def delete_old_signal_topics():
    """Удаляет старые сигнальные темы (1ч/4ч/12ч/1д) ВМЕСТЕ С ИСТОРИЕЙ. ?confirm=1 — выполнить."""
    if request.args.get("confirm") != "1":
        return json.dumps({"will_delete": OLD_SIGNAL_THREADS}, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}
    res = {}
    for tid in OLD_SIGNAL_THREADS:
        if tid in THREAD_TO_TF:
            res[str(tid)] = "пропущена — это новая тема"
            continue
        r = tg_api("deleteForumTopic", {"chat_id": GROUP_CHAT_ID, "message_thread_id": tid})
        res[str(tid)] = "удалена" if r.get("ok") else "ошибка: " + str(r.get("description"))
    return json.dumps(res, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/delete_topics")
def delete_topics():
    """Удаляет темы группы ВМЕСТЕ С ИСТОРИЕЙ по списку id: /delete_topics?ids=591,1092&confirm=1.
    Темы, в которые бот сейчас публикует сигналы, пропускаются."""
    raw = request.args.get("ids", "")
    ids = [int(x) for x in raw.split(",") if x.strip().isdigit()]
    if request.args.get("confirm") != "1":
        return json.dumps({"will_delete": ids, "active_signal_topics": TF_TO_THREAD}, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}
    # защищаем ровно те темы, в которые бот сейчас публикует — список берём из SIGNAL_TOPIC_NAMES,
    # чтобы при смене таймфреймов не забыть поправить его здесь
    protected = {TF_TO_THREAD.get(k) for k, _ in SIGNAL_TOPIC_NAMES} | {THREAD_ASK_ANALYSIS}
    res = {}
    for tid in ids:
        if tid in protected:
            res[str(tid)] = "пропущена — рабочая тема"
            continue
        r = tg_api("deleteForumTopic", {"chat_id": GROUP_CHAT_ID, "message_thread_id": tid})
        res[str(tid)] = "удалена" if r.get("ok") else "ошибка: " + str(r.get("description"))
    # убрать удалённые и устаревшие темы из сохранённой привязки ТФ -> тема
    try:
        keep = {k for k, _ in SIGNAL_TOPIC_NAMES}
        data = load_json_file(SIGNAL_TOPICS_FILE, {})
        cleaned = {k: v for k, v in data.items() if k in keep and int(v) not in ids}
        if cleaned != data:
            save_json_file(SIGNAL_TOPICS_FILE, cleaned)
            apply_signal_topics()
            res["привязка тем"] = cleaned
    except Exception as e:
        res["привязка тем"] = "ошибка: " + str(e)
    return json.dumps(res, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/test_storage")
def test_storage():
    """Проверка Volume: куда пишутся данные и что там лежит."""
    report = {
        "data_dir": DATA_DIR,
        "volume_mounted": bool(os.environ.get("RAILWAY_VOLUME_MOUNT_PATH")),
        "now_dubai": now_local().strftime("%d.%m.%Y %H:%M"),
        "files": {},
    }
    try:
        for name in os.listdir(DATA_DIR):
            p = os.path.join(DATA_DIR, name)
            if os.path.isfile(p) and name.endswith(".json"):
                report["files"][name] = os.path.getsize(p)
    except Exception as e:
        report["error"] = str(e)
    try:
        test_name = "_write_test.json"
        save_json_file(test_name, {"ok": True})
        report["write_ok"] = load_json_file(test_name, {}).get("ok", False)
        os.remove(data_path(test_name))
    except Exception as e:
        report["write_ok"] = False
        report["write_error"] = str(e)
    return json.dumps(report, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

# ═══════════════════════════════════════════════
# МАКРОФОН, ДЕРИВАТИВЫ И ЖУРНАЛ ПРОГНОЗОВ ДЛЯ АНАЛИЗА BTC
# ═══════════════════════════════════════════════
# Макро (Yahoo): US10Y, DXY, USDJPY, золото, нефть WTI/Brent, VIX, фьючерсы S&P и Nasdaq —
# значение, изменение за день и за ~неделю. Индексы и доходности обновляются только в часы
# работы бирж, поэтому при устаревшей котировке строка помечается.
# Деривативы (Bybit): ставка финансирования, открытый интерес и его изменение за 24ч,
# соотношение лонгов/шортов по аккаунтам.
# Журнал прогнозов: основной сценарий каждого анализа (направление, вероятность, цель,
# уровень отмены) пишется в forecast_journal.json; через 24 часа бот отмечает, что произошло.
# Отчёт: /forecaststats [дней].
BTC_MACRO_SYMBOLS = [
    ("^TNX",     "US10Y (доходность, %)", "yield"),
    ("DX-Y.NYB", "DXY (индекс доллара)",  "px"),
    ("JPY=X",    "USDJPY",                "px"),
    ("GC=F",     "Золото",                "px"),
    ("CL=F",     "Нефть WTI",             "px"),
    ("BZ=F",     "Нефть Brent",           "px"),
    ("^VIX",     "VIX",                   "px"),
    ("ES=F",     "S&P 500 (фьючерс)",     "px"),
    ("NQ=F",     "Nasdaq (фьючерс)",      "px"),
]
MACRO_STALE_HOURS = 6

def yahoo_series(symbol):
    """Последняя цена, предыдущее закрытие, закрытие ~неделю назад и время котировки (сек) по Yahoo.
    Возвращает dict или None."""
    try:
        url = "https://query1.finance.yahoo.com/v8/finance/chart/" + symbol + "?interval=1d&range=1mo"
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        r = requests.get(url, headers=headers, timeout=8).json()
        res = r["chart"]["result"][0]
        meta = res.get("meta", {})
        closes = [x for x in res["indicators"]["quote"][0]["close"] if x is not None]
        price = meta.get("regularMarketPrice")
        if price is None and closes:
            price = closes[-1]
        if price is None:
            return None
        prev = closes[-2] if len(closes) >= 2 else None
        week = closes[-6] if len(closes) >= 6 else None
        return {"price": float(price), "prev": prev, "week": week, "ts": meta.get("regularMarketTime")}
    except:
        return None

def get_macro_lines():
    """Строки макрофона для промпта. Пустой список, если Yahoo недоступен."""
    out = []
    now_ts = time.time()
    for symbol, label, kind in BTC_MACRO_SYMBOLS:
        q = yahoo_series(symbol)
        if not q:
            continue
        try:
            price = q["price"]
            if kind == "yield":
                txt = label + ": " + "{:.3f}".format(price)
                if q["prev"]:
                    txt += ", за день " + "{:+.1f}".format((price - q["prev"]) * 100) + " б.п."
                if q["week"]:
                    txt += ", за неделю " + "{:+.1f}".format((price - q["week"]) * 100) + " б.п."
            else:
                txt = label + ": " + "{:,.2f}".format(price)
                if q["prev"]:
                    txt += ", за день " + "{:+.2f}".format((price - q["prev"]) / q["prev"] * 100) + "%"
                if q["week"]:
                    txt += ", за неделю " + "{:+.2f}".format((price - q["week"]) / q["week"] * 100) + "%"
            if q.get("ts"):
                age_h = (now_ts - float(q["ts"])) / 3600
                if age_h > MACRO_STALE_HOURS:
                    txt += "  [УСТАРЕЛО: рынок закрыт, котировка " + str(int(age_h)) + " ч назад]"
            out.append(txt)
        except:
            continue
    return out

def get_btc_derivatives_lines(symbol="BTCUSDT"):
    """Ставка финансирования, открытый интерес (+изменение за 24ч), лонги/шорты по Bybit."""
    out = []
    try:
        r = requests.get("https://api.bybit.com/v5/market/tickers?category=linear&symbol=" + symbol, timeout=8).json()
        t = r.get("result", {}).get("list", [])[0]
        fr = float(t.get("fundingRate") or 0) * 100
        out.append("Ставка финансирования (за 8ч): " + "{:+.4f}".format(fr) + "%  (в годовых ~" + "{:+.1f}".format(fr * 3 * 365) + "%)")
        oi_val = float(t.get("openInterestValue") or 0)
        if oi_val > 0:
            out.append("Открытый интерес: $" + "{:,.0f}".format(oi_val / 1e6) + " млн")
    except:
        pass
    try:
        r = requests.get("https://api.bybit.com/v5/market/open-interest?category=linear&symbol=" + symbol
                         + "&intervalTime=1h&limit=25", timeout=8).json()
        lst = r.get("result", {}).get("list", [])
        if len(lst) >= 25:
            oi_now = float(lst[0]["openInterest"])
            oi_24h = float(lst[24]["openInterest"])
            if oi_24h > 0:
                out.append("Изменение открытого интереса за 24ч: " + "{:+.2f}".format((oi_now - oi_24h) / oi_24h * 100) + "%")
    except:
        pass
    try:
        r = requests.get("https://api.bybit.com/v5/market/account-ratio?category=linear&symbol=" + symbol
                         + "&period=1h&limit=1", timeout=8).json()
        lst = r.get("result", {}).get("list", [])
        if lst:
            buy = float(lst[0]["buyRatio"]) * 100
            out.append("Аккаунты в лонге / в шорте: " + "{:.1f}".format(buy) + "% / " + "{:.1f}".format(100 - buy) + "%")
    except:
        pass
    return out

def get_us_calendar_upcoming(hours=48):
    """События США (High/Medium) на ближайшие N часов для промпта. None — календарь недоступен."""
    try:
        r = requests.get("https://nfs.faireconomy.media/ff_calendar_thisweek.json",
                         headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
        events = r.json()
    except:
        return None
    now = now_local()
    out = []
    for e in events:
        try:
            if e.get("country") != "USD" or e.get("impact") not in ("High", "Medium"):
                continue
            dt = datetime.fromisoformat(e["date"]).astimezone(DUBAI_TZ)
            delta_h = (dt - now).total_seconds() / 3600
            if delta_h < -3 or delta_h > hours:
                continue
            extra = []
            if e.get("forecast"):
                extra.append("прогноз " + str(e["forecast"]))
            if e.get("previous"):
                extra.append("пред. " + str(e["previous"]))
            when = "уже вышло" if delta_h < 0 else "через " + str(int(delta_h)) + " ч"
            out.append((dt, dt.strftime("%d.%m %H:%M") + " (" + when + ") · " + str(e.get("impact")) + " · "
                        + str(e.get("title", "")) + (" (" + ", ".join(extra) + ")" if extra else "")))
        except:
            continue
    out.sort(key=lambda x: x[0])
    return [x[1] for x in out]

# ----- Журнал прогнозов -----
FORECAST_FILE         = "forecast_journal.json"
FORECAST_HORIZON_H    = 24
FORECAST_FLAT_PCT     = 0.5      # движение меньше этого за 24ч считается боковиком
FORECAST_MAX_ENTRIES  = 600
forecast_lock = threading.Lock()

def extract_forecast_line(text):
    """Вырезает из ответа модели строку FORECAST|DIR|PROB|TARGET|INVALID. Возвращает (текст_без_строки, dict|None)."""
    forecast = None
    kept = []
    for ln in (text or "").split("\n"):
        mt = re.search(r"FORECAST\s*\|\s*(UP|DOWN|FLAT)\s*\|\s*(\d{1,3})\s*%?\s*\|\s*\$?([\d\s.,]+)\s*\|\s*\$?([\d\s.,]+)", ln, re.I)
        if mt and forecast is None:
            try:
                def _num(x):
                    return float(x.replace(" ", "").replace(",", ""))
                forecast = {"dir": mt.group(1).upper(), "prob": int(mt.group(2)),
                            "target": _num(mt.group(3)), "invalid": _num(mt.group(4))}
            except:
                forecast = None
            continue
        kept.append(ln)
    return "\n".join(kept).rstrip(), forecast

def forecast_journal_record(forecast, price):
    try:
        with forecast_lock:
            data = load_json_file(FORECAST_FILE, [])
            data.append({"ts": time.time(), "price": float(price), "dir": forecast["dir"], "prob": forecast["prob"],
                         "target": forecast["target"], "invalid": forecast["invalid"], "done": False})
            if len(data) > FORECAST_MAX_ENTRIES:
                data = data[-FORECAST_MAX_ENTRIES:]
            save_json_file(FORECAST_FILE, data)
    except:
        pass

def forecast_journal_fill_once():
    """Закрывает прогнозы старше 24ч: изменение цены, фактическое направление, что было раньше — цель или отмена."""
    with forecast_lock:
        data = load_json_file(FORECAST_FILE, [])
    changed = False
    now_ts = time.time()
    for e in data:
        try:
            if e.get("done") or now_ts - e["ts"] < FORECAST_HORIZON_H * 3600 + 600:
                continue
            start = int(e["ts"] // 3600 * 3600) * 1000
            end = start + FORECAST_HORIZON_H * 3600 * 1000
            r = requests.get("https://api.bybit.com/v5/market/kline?category=linear&symbol=BTCUSDT&interval=60&start="
                             + str(start) + "&end=" + str(end) + "&limit=30", timeout=10).json()
            rows = r.get("result", {}).get("list", [])
            if len(rows) < 20:
                continue
            rows = sorted(rows, key=lambda x: int(x[0]))
            first = "none"
            for row in rows[1:]:
                hi = float(row[2]); lo = float(row[3])
                if e["dir"] == "UP":
                    hit_t = hi >= e["target"]; hit_i = lo <= e["invalid"]
                elif e["dir"] == "DOWN":
                    hit_t = lo <= e["target"]; hit_i = hi >= e["invalid"]
                else:
                    hit_t = False; hit_i = (hi >= max(e["target"], e["invalid"]) or lo <= min(e["target"], e["invalid"]))
                if hit_i:
                    first = "invalid"; break
                if hit_t:
                    first = "target"; break
            close_24 = float(rows[-1][4])
            chg = (close_24 - e["price"]) / e["price"] * 100
            real = "UP" if chg > FORECAST_FLAT_PCT else "DOWN" if chg < -FORECAST_FLAT_PCT else "FLAT"
            e["chg_24h"] = chg
            e["real"] = real
            e["dir_ok"] = (real == e["dir"])
            e["first"] = first
            e["done"] = True
            changed = True
        except:
            continue
    if changed:
        with forecast_lock:
            cur = load_json_file(FORECAST_FILE, [])
            done_by_ts = {x["ts"]: x for x in data if x.get("done")}
            for i, x in enumerate(cur):
                if x["ts"] in done_by_ts:
                    cur[i] = done_by_ts[x["ts"]]
            save_json_file(FORECAST_FILE, cur)

def forecast_journal_loop():
    while True:
        try:
            beat("forecast_journal")
            forecast_journal_fill_once()
        except:
            pass
        time.sleep(900)

def format_forecast_report(days=30):
    with forecast_lock:
        data = load_json_file(FORECAST_FILE, [])
    cutoff = time.time() - days * 86400
    rows = [e for e in data if e.get("done") and e["ts"] >= cutoff]
    pending = len([e for e in data if not e.get("done")])
    line = "------------------------------"
    head = "&#127919; <b>ЖУРНАЛ ПРОГНОЗОВ BTC — " + str(days) + " дн.</b>\n" + line + "\n"
    if not rows:
        return head + "Закрытых прогнозов пока нет (ожидают проверки: " + str(pending) + ").\nПрогноз проверяется через 24 часа после анализа.\n" + line + "\n<i>Usoltsev Signals</i>"
    n = len(rows)
    ok = len([e for e in rows if e.get("dir_ok")])
    txt = head + "Прогнозов проверено: " + str(n) + " (ожидают: " + str(pending) + ")\n"
    txt += "Направление угадано: " + str(ok) + " из " + str(n) + " (" + "{:.0f}".format(ok / n * 100) + "%)\n"
    for d, name in (("UP", "Рост"), ("DOWN", "Падение"), ("FLAT", "Боковик")):
        sub = [e for e in rows if e["dir"] == d]
        if sub:
            s_ok = len([e for e in sub if e.get("dir_ok")])
            txt += "  " + name + ": " + str(s_ok) + " из " + str(len(sub)) + "\n"
    dirs = [e for e in rows if e["dir"] in ("UP", "DOWN")]
    if dirs:
        t_first = len([e for e in dirs if e.get("first") == "target"])
        i_first = len([e for e in dirs if e.get("first") == "invalid"])
        txt += line + "\nЧто случилось раньше (за 24ч):\n"
        txt += "  цель: " + str(t_first) + " · отмена: " + str(i_first) + " · ни то ни другое: " + str(len(dirs) - t_first - i_first) + "\n"
        avg_move = sum((e["chg_24h"] if e["dir"] == "UP" else -e["chg_24h"]) for e in dirs) / len(dirs)
        txt += "Среднее движение в сторону прогноза: " + "{:+.2f}".format(avg_move) + "%\n"
    txt += line + "\nПо заявленной вероятности:\n"
    for lo, hi, name in ((0, 50, "до 50%"), (50, 60, "50–59%"), (60, 101, "60% и выше")):
        sub = [e for e in rows if lo <= e.get("prob", 0) < hi]
        if sub:
            s_ok = len([e for e in sub if e.get("dir_ok")])
            txt += "  " + name + ": угадано " + str(s_ok) + " из " + str(len(sub)) + " (" + "{:.0f}".format(s_ok / len(sub) * 100) + "%)\n"
    txt += line + "\nБоковик = движение меньше " + str(FORECAST_FLAT_PCT) + "% за 24ч.\n<i>Usoltsev Signals</i>"
    return txt

@app.route("/health")
def health():
    """Живы ли фоновые потоки и какие слоты расписания уже отправлены сегодня.
    Если у потока 'секунд назад' растёт без остановки — он завис, нужен рестарт."""
    now = datetime.now(timezone.utc)
    threads = []
    for name, info in sorted(THREAD_BEAT.items()):
        age = None
        try:
            age = int((now - datetime.fromisoformat(info["ts"])).total_seconds())
        except:
            pass
        row = {"поток": name, "последний проход (UTC)": info.get("ts"), "секунд назад": age}
        if info.get("note"):
            row["примечание"] = info["note"]
        threads.append(row)
    open_dt, is_trading = next_us_open_info(now)
    body = {
        "время сервера (UTC)": now.isoformat(timespec="seconds"),
        "время Дубая": now_local().strftime("%d.%m.%Y %H:%M"),
        "потоки": threads,
        "расписание сегодня (Дубай)": {
            "Токио": "04:00",
            "Лондон": "%02d:00" % ((london_open_utc_hour(now) + 4) % 24),
            "перед США": (open_dt - timedelta(minutes=US_PREMARKET_LEAD_MIN)).strftime("%H:%M")
                         + (" (торговый день)" if is_trading else " (биржа закрыта — только анализ BTC)"),
        },
        "отправленные слоты": _slot_log(),
        "неудачные попытки сейчас": {k: v[0] for k, v in _slot_fail.items()},
    }
    return json.dumps(body, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/test_news")
def test_news():
    """Что получит анализ BTC в блоке новостей: сколько материалов дал каждый источник и сами строки."""
    ctx = get_btc_news_context()
    return json.dumps(ctx, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

@app.route("/test_btc_inputs")
def test_btc_inputs():
    """Что получит модель сверх техники: макро, деривативы, календарь, состояние журнала прогнозов."""
    report = {
        "macro": get_macro_lines(),
        "derivatives": get_btc_derivatives_lines(),
        "calendar_48h": get_us_calendar_upcoming(48),
        "forecast_journal_entries": len(load_json_file(FORECAST_FILE, [])),
    }
    if request.args.get("fill") == "1":
        forecast_journal_fill_once()
        report["filled"] = True
    return json.dumps(report, indent=2, ensure_ascii=False), 200, {"Content-Type": "application/json; charset=utf-8"}

# Журнал прогнозов: закрытие прогнозов через 24ч
forecast_journal_thread = threading.Thread(target=forecast_journal_loop, daemon=True)
forecast_journal_thread.start()

# Брифинг перед открытием биржи США (за 30 мин до 9:30 Нью-Йорка, только торговые дни)
us_premarket_thread = threading.Thread(target=us_premarket_loop, daemon=True)
us_premarket_thread.start()

# Журнал китов: дописывание цен через 4/12/24ч + еженедельный отчёт в Whale Alerts
if WHALES_ENABLED:
    whale_journal_thread = threading.Thread(target=whale_journal_loop, daemon=True)
    whale_journal_thread.start()
    scheduler.add_job(weekly_whale_report, "cron", day_of_week="sun",
                      hour=dubai_to_utc_hour(WHALE_WEEKLY_HOUR_DUBAI), minute=WHALE_WEEKLY_MINUTE)

# ═══════════════════════════════════════════════
# АНАЛИЗ СИГНАЛА STRIKE (v6): структура (импульс/Фибо/зона входа), уровни объёма всех ТФ, MTF, EMA50/100, RSI, Claude
# ═══════════════════════════════════════════════
# Каждый сигнал Strike перед отправкой в Telegram проверяется по свечам Bybit:
#   1) объёмные уровни (как в индикаторе Volume & Level: главный + до 3 пиков профиля за 100 свечей)
#      на ТФ сигнала и на всех старших ТФ; + максимум/минимум периода ТФ сигнала;
#   2) что цена делала у каждого уровня за последние SCORE_LEVEL_WINDOW свечей:
#      упор (уровень по ходу сделки, не пробит), пробой в сторону сделки,
#      ложный пробой против сделки и возврат, отбой (касание и закрытие обратно);
#   3) стоп за уровнем позади, цель — следующий уровень по ходу сделки;
#   4) тренд на 5м/15м/1ч/4ч/1д/1н (EMA20/EMA50, как таблица MTF), EMA50/EMA100, RSI против своей средней;
#   5) СТРУКТУРА: свинги по ATR, последний импульс в сторону сигнала, где мы в откате;
#      зона входа = Фибо 0.5–0.618 импульса (+совпадение с объёмным уровнем/EMA), стоп за 0.786,
#      цели: хай импульса, следующий уровень, 1.618. Если сигнал пришёл на вершине импульса —
#      бот пишет «ждать отката» и сам следит за зоной (второе сообщение: вход / отмена / без отката);
#   6) вероятность (логистическая регрессия на истории, отдельно по ТФ) + вердикт Claude по структуре.
# «Отработка» = цена прошла +SCORE_TP_ATR·ATR раньше, чем -SCORE_SL_ATR·ATR (за SCORE_HORIZON свечей).
# Логика торговли Дениса заложена в SCORE_CLAUDE_SYSTEM.

import bisect
from concurrent.futures import ThreadPoolExecutor

SCORE_COINS = ["BTCUSDT", "ETHUSDT", "LINKUSDT", "1000PEPEUSDT", "FARTCOINUSDT"]
SCORE_TFS = ["15", "60", "720"]
SCORE_ANALYZE_TFS = {"15", "60", "720"}
SCORE_TP_ATR = 1.5
SCORE_SL_ATR = 1.5
SCORE_HORIZON = 100
SCORE_LEVEL_WINDOW = 20          # сколько свечей ТФ сигнала смотреть назад для пробоев/отбоев
SCORE_BLOCK_ATR = 0.6            # уровень по ходу ближе этого — «упор»
SCORE_BEHIND_ATR = 3.0           # уровень позади дальше этого — не учитываем как опору
SCORE_TOUCH_ATR = 0.3            # допуск касания уровня
SCORE_WEIGHTS_FILE = "signal_score_model.json"
SCORE_WEIGHTS_FILE_VERSION = 5   # v6 не меняет факторы — модель v5 подходит
SCORE_LOG_FILE = "signal_score_log.json"
SCORE_RECALIBRATE_DAYS = 7
SCORE_HISTORY_BARS = {"15": 15000, "60": 5000, "720": 1000}   # 15м ~5 мес, 1ч ~7 мес, 12ч ~16 мес
SCORE_5M_MAX_BARS = 45000                                       # 5м в бэктесте — только ~5 мес
SCORE_CLAUDE_ENABLED = True
SCORE_CLAUDE_MAX_TOKENS = 4000

TF_MS = {"5": 300000, "15": 900000, "60": 3600000, "240": 14400000, "720": 43200000,
         "D": 86400000, "W": 604800000}
TF_SHORT = {"5": "5м", "15": "15м", "60": "1ч", "240": "4ч", "720": "12ч", "D": "1д", "W": "1н"}
MTF_TABLE_TFS = ["5", "15", "60", "240", "D", "W"]      # как таблица MTF на графике
LEVEL_LADDER = ["15", "60", "240", "720", "D", "W"]
MAJOR_TFS = {"240", "720", "D", "W"}

SCORE_FEATURES = ["block", "block_major", "extreme_block", "false_break", "rejection", "broken",
                  "support_major", "room", "mtf", "ema50", "ema100", "rsi", "chase", "in_zone", "confluence"]
SCORE_DEFAULT_MODEL = {
    "weights": {"block": -0.5, "block_major": -0.4, "extreme_block": -0.2, "false_break": 0.5,
                "rejection": 0.3, "broken": 0.2, "support_major": 0.2, "room": 0.3,
                "mtf": 0.5, "ema50": 0.15, "ema100": 0.15, "rsi": 0.2,
                "chase": -0.2, "in_zone": 0.3, "confluence": 0.3},
    "bias": -0.1,
    "calibrated": False,
}

score_lock = threading.Lock()
score_lock_log = threading.Lock()


def _norm_interval(tf):
    tf = str(tf).upper()
    return {"1D": "D", "1W": "W", "5": "5", "15": "15", "60": "60", "240": "240", "720": "720"}.get(tf, tf)


def score_fetch_klines(symbol, interval, total, end_ms=None):
    """Свечи Bybit linear с пагинацией, от старых к новым: [start, o, h, l, c, v]."""
    out = []
    end = end_ms
    while len(out) < total:
        url = ("https://api.bybit.com/v5/market/kline?category=linear&symbol=" + symbol
               + "&interval=" + str(interval) + "&limit=1000")
        if end:
            url += "&end=" + str(int(end))
        lst = []
        for attempt in range(3):
            try:
                r = requests.get(url, timeout=15).json()
                lst = r.get("result", {}).get("list", [])
                break
            except:
                time.sleep(1)
        if not lst:
            break
        rows = [[int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[5])] for x in lst]
        out = list(reversed(rows)) + out
        end = rows[-1][0] - 1
        if len(lst) < 1000:
            break
        time.sleep(0.12)
    seen = {}
    for r in out:
        seen[r[0]] = r
    res = [seen[k] for k in sorted(seen)]
    return res[-total:]


def drop_unclosed(rows, interval, now_ms=None):
    if not rows:
        return rows
    now_ms = now_ms or int(time.time() * 1000)
    if rows[-1][0] + TF_MS.get(interval, 0) > now_ms:
        return rows[:-1]
    return rows


def rma_atr_series(rows, period=14):
    """ATR как в Pine (ta.atr = RMA от True Range)."""
    out = [None] * len(rows)
    trs = []
    atr = None
    for i in range(len(rows)):
        h, l = rows[i][2], rows[i][3]
        tr = h - l if i == 0 else max(h - l, abs(h - rows[i - 1][4]), abs(l - rows[i - 1][4]))
        trs.append(tr)
        if i == period - 1:
            atr = sum(trs) / period
        elif i >= period:
            atr = (atr * (period - 1) + tr) / period
        out[i] = atr
    return out


def ema_series_any(values, period):
    out = [None] * len(values)
    if len(values) < period:
        return out
    k = 2.0 / (period + 1)
    e = sum(values[:period]) / period
    out[period - 1] = e
    for i in range(period, len(values)):
        e = values[i] * k + e * (1 - k)
        out[i] = e
    return out


def sma_series_any(values, period):
    out = [None] * len(values)
    s = 0.0
    q = []
    for i, v in enumerate(values):
        if v is None:
            q = []
            s = 0.0
            continue
        q.append(v)
        s += v
        if len(q) > period:
            s -= q.pop(0)
        if len(q) == period:
            out[i] = s / period
    return out


def rsi_series_any(closes, period=14):
    """RSI как в Pine (RMA)."""
    out = [None] * len(closes)
    if len(closes) <= period:
        return out
    gains = losses = 0.0
    for i in range(1, period + 1):
        ch = closes[i] - closes[i - 1]
        gains += max(ch, 0)
        losses += max(-ch, 0)
    ag, al = gains / period, losses / period
    out[period] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    for i in range(period + 1, len(closes)):
        ch = closes[i] - closes[i - 1]
        ag = (ag * (period - 1) + max(ch, 0)) / period
        al = (al * (period - 1) + max(-ch, 0)) / period
        out[i] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    return out


def strike_signals(rows, mid_len=20, atr_len=14, flip=1.0):
    """Повтор логики индикатора Strike (настройка «Средне»): индексы сигналов (i, 'LONG'/'SHORT')."""
    closes = [r[4] for r in rows]
    mid = ema_series_any(closes, mid_len)
    atr = rma_atr_series(rows, atr_len)
    trend = 1
    sigs = []
    for i in range(len(rows)):
        if mid[i] is None or atr[i] is None:
            continue
        c = closes[i]
        if trend != 1 and c > mid[i] + flip * atr[i]:
            trend = 1
            sigs.append((i, "LONG"))
        elif trend != -1 and c < mid[i] - flip * atr[i]:
            trend = -1
            sigs.append((i, "SHORT"))
    return sigs


def volume_levels(win, nrows=50, n_extra=3, peak_win=3, min_pct=20.0, min_gap=4):
    """Уровни 1:1 как в индикаторе Volume & Level по свечам win (обычно последние 100).
    Возвращает список (цена, главный_ли)."""
    if len(win) < 20:
        return []
    top = max(r[2] for r in win)
    bot = min(r[3] for r in win)
    if top <= bot:
        return []
    step = (top - bot) / nrows
    vols = [0.0] * nrows
    for r in win:
        b1 = max(0, min(nrows - 1, int(math.floor((r[3] - bot) / step))))
        b2 = max(0, min(nrows - 1, int(math.floor((r[2] - bot) / step))))
        v = r[5] / (b2 - b1 + 1)
        for b in range(b1, b2 + 1):
            vols[b] += v
    max_v = max(vols)
    if max_v <= 0:
        return []
    poc = vols.index(max_v)
    cands = []
    for i, v in enumerate(vols):
        if i == poc or v < max_v * min_pct / 100.0:
            continue
        if all(vols[j] <= v for j in range(max(0, i - peak_win), min(nrows, i + peak_win + 1))):
            cands.append((v, i))
    chosen = [poc]
    for v, i in sorted(cands, key=lambda x: -x[0]):
        if len(chosen) > n_extra:
            break
        if all(abs(c - i) >= min_gap for c in chosen):
            chosen.append(i)
    return [(bot + (c + 0.5) * step, c == poc) for c in chosen]


def prep_tf(rows, tf):
    """Подготовка серии ТФ: времена, EMA20/50 для тренда MTF."""
    closes = [r[4] for r in rows]
    return {"tf": tf, "rows": rows, "starts": [r[0] for r in rows], "dur": TF_MS[tf],
            "e20": ema_series_any(closes, 20), "e50": ema_series_any(closes, 50)}


def closed_idx(prep, t_ms):
    """Индекс последней свечи, закрытой к моменту t_ms (или -1)."""
    return bisect.bisect_right(prep["starts"], t_ms - prep["dur"]) - 1


def trend_at(prep, t_ms):
    if not prep or not prep["rows"]:
        return None
    k = closed_idx(prep, t_ms)
    if k < 0 or prep["e50"][k] is None:
        return None
    # в бэктесте не берём тренд, если свеча слишком старая (нет данных в этом диапазоне)
    if t_ms - (prep["starts"][k] + prep["dur"]) > 2 * prep["dur"]:
        return None
    c, e20, e50 = prep["rows"][k][4], prep["e20"][k], prep["e50"][k]
    if c > e50 and e20 > e50:
        return 1
    if c < e50 and e20 < e50:
        return -1
    return 0


def level_tfs_for(tf):
    tf = _norm_interval(tf)
    if tf not in LEVEL_LADDER:
        return ["60", "240", "D", "W"]
    k = LEVEL_LADDER.index(tf)
    return [x for x in LEVEL_LADDER[k:] if x != "720" or tf == "720"]


def collect_levels(preps, sig_tf, t_ms):
    """Объёмные уровни на ТФ сигнала и всех старших ТФ к моменту t_ms."""
    levels = []
    for h in level_tfs_for(sig_tf):
        p = preps.get(h)
        if not p:
            continue
        k = closed_idx(p, t_ms)
        if k < 19:
            continue
        for price, is_poc in volume_levels(p["rows"][max(0, k - 99):k + 1]):
            levels.append({"p": price, "tf": h, "poc": is_poc, "kind": "vol"})
    return levels


def level_name(lv):
    if lv["kind"] == "max":
        return "максимум периода"
    if lv["kind"] == "min":
        return "минимум периода"
    return ("главный уровень " if lv["poc"] else "уровень ") + TF_SHORT.get(lv["tf"], lv["tf"])


def is_major(lv):
    return lv["kind"] == "vol" and (lv["poc"] or lv["tf"] in MAJOR_TFS)


def level_state(rows, i, lv, d, atr_val):
    """Что цена делала у уровня за последние SCORE_LEVEL_WINDOW свечей.
    ahead — уровень по ходу сделки (цена ещё не за ним);
    false_break — цена была на стороне сделки, закрывалась за уровнем против сделки и вернулась;
    broken — цена пришла с другой стороны и закрылась за уровнем в сторону сделки;
    rejection — касание уровня тенью и закрытие обратно на стороне сделки;
    behind — уровень позади, без событий."""
    L = lv["p"]
    c = rows[i][4]
    if (c - L) * d <= 0:
        return "ahead"
    w = rows[max(0, i - SCORE_LEVEL_WINDOW):i]
    sides = [(r[4] - L) * d > 0 for r in w]
    if False in sides:
        first_against = sides.index(False)
        if True in sides[:first_against]:
            return "false_break"
        return "broken"
    tol = SCORE_TOUCH_ATR * atr_val
    for r in w + [rows[i]]:
        extreme = r[3] if d == 1 else r[2]          # для лонга — low, для шорта — high
        if (extreme - L) * d <= tol:
            return "rejection"
    return "behind"



# ───────── Структура графика: свинги, импульс, Фибо, зона входа ─────────
STRUCT_ZZ_ATR = 2.0          # разворот на столько ATR подтверждает свинг (зигзаг)
STRUCT_MIN_IMPULSE_ATR = 2.5 # импульс меньше этого — не импульс
STRUCT_ZONE = (0.5, 0.618)   # золотая зона отката
STRUCT_STOP_FIB = 0.786      # стоп за этим уровнем отката
STRUCT_CONFL_ATR = 0.25      # допуск совпадения уровня/EMA с зоной
STRUCT_WATCH_BARS = 24       # сколько свечей ТФ сигнала бот следит за зоной
STRUCT_PLANS_FILE = "signal_plans.json"


def zigzag(rows, atr, k=STRUCT_ZZ_ATR):
    """Свинги по ATR: список подтверждённых (idx, price, 'H'/'L').
    Хай подтверждается, когда цена ушла от него вниз на k·ATR, лой — вверх на k·ATR."""
    piv = []
    d = 0
    hi_i = lo_i = 0
    for i in range(len(rows)):
        h, l = rows[i][2], rows[i][3]
        if d >= 0 and h >= rows[hi_i][2]:
            hi_i = i
        if d <= 0 and l <= rows[lo_i][3]:
            lo_i = i
        a = atr[i]
        if not a:
            continue
        if d >= 0 and rows[hi_i][2] - l >= k * a and (d == 1 or hi_i > lo_i):
            piv.append((hi_i, rows[hi_i][2], "H"))
            d = -1
            lo_i = min(range(hi_i, i + 1), key=lambda j: rows[j][3])
        elif d <= 0 and h - rows[lo_i][3] >= k * a:
            piv.append((lo_i, rows[lo_i][3], "L"))
            d = 1
            hi_i = max(range(lo_i, i + 1), key=lambda j: rows[j][2])
    return piv


def market_structure(rows, i, side, atr_val, atr_series, levels=None, emas=None):
    """Где мы в структуре относительно последнего импульса в сторону сделки.
    Возвращает dict или None, если импульса нет."""
    d = 1 if side == "LONG" else -1
    lo_b = max(0, i - 300)
    sub = rows[lo_b:i + 1]
    piv = zigzag(sub, atr_series[lo_b:i + 1])
    want = "L" if d == 1 else "H"                 # начало импульса: свинг-лоу для лонга
    starts = [p for p in piv if p[2] == want]
    if not starts:
        return None
    s_idx, s_price, _ = starts[-1]
    # если после последнего свинга цена ушла ещё дальше (новый лой/хай, не подтверждённый) — импульс от него
    for j in range(s_idx, len(sub)):
        v = sub[j][3] if d == 1 else sub[j][2]
        if (v - s_price) * d < 0:
            s_idx, s_price = j, v
    # экстремум импульса — самая дальняя точка в сторону сделки после начала
    best = None
    for j in range(s_idx + 1, len(sub)):
        v = sub[j][2] if d == 1 else sub[j][3]
        if best is None or (v - best[1]) * d > 0:
            best = (j, v)
    if best is None:
        return None
    e_idx, e_price = best
    rng = (e_price - s_price) * d
    if rng < STRUCT_MIN_IMPULSE_ATR * atr_val:
        return None
    c = rows[i][4]
    retr = (e_price - c) * d / rng                 # 0 — у вершины импульса, 1 — у его начала
    fib = lambda f: e_price - d * f * rng          # уровень отката f
    z_a, z_b = fib(STRUCT_ZONE[0]), fib(STRUCT_ZONE[1])
    zone_lo, zone_hi = min(z_a, z_b), max(z_a, z_b)
    stop = fib(STRUCT_STOP_FIB) - d * 0.2 * atr_val
    if retr < 0.236:
        state, state_txt = "chase", "цена у вершины импульса, вход сейчас — вдогонку"
    elif retr < STRUCT_ZONE[0] - 0.05:
        state, state_txt = "shallow", "неглубокий откат, до золотой зоны ещё не дошли"
    elif retr <= STRUCT_ZONE[1] + 0.05:
        state, state_txt = "zone", "цена в золотой зоне 0.5–0.618"
    elif retr <= STRUCT_STOP_FIB:
        state, state_txt = "deep", "глубокий откат 0.618–0.786, импульс под вопросом"
    else:
        state, state_txt = "broken", "откат глубже 0.786 — импульс сломан"
    tol = STRUCT_CONFL_ATR * atr_val
    confl = []
    for lv in (levels or []):
        if lv.get("kind") == "vol" and zone_lo - tol <= lv["p"] <= zone_hi + tol:
            confl.append(lv)
    ema_conf = [name for name, v in (emas or {}).items() if v and zone_lo - tol <= v <= zone_hi + tol]
    # вход: в зоне/глубже — по текущей цене, иначе лимит на 0.5
    entry = c if state in ("zone", "deep") else fib(STRUCT_ZONE[0])
    t1 = e_price
    targets = [("хай импульса" if d == 1 else "лой импульса", t1)]
    beyond = sorted([lv for lv in (levels or []) if lv.get("kind") == "vol" and (lv["p"] - t1) * d > 0.3 * atr_val],
                    key=lambda lv: (lv["p"] - t1) * d)
    if beyond:
        targets.append((level_name(beyond[0]), beyond[0]["p"]))
    targets.append(("расширение 1.618", s_price + d * 1.618 * rng))
    risk = (entry - stop) * d
    rr = ((t1 - entry) * d / risk) if risk > 0 else None
    # сценарий «продолжение импульсом»: закрытие за экстремумом импульса, стоп за 0.382
    mom_trigger = e_price
    mom_stop = fib(0.382) - d * 0.2 * atr_val
    mom_target = beyond[0]["p"] if beyond else s_price + d * 1.618 * rng
    if (mom_target - mom_trigger) * d < 0.5 * (mom_trigger - mom_stop) * d:
        mom_target = s_price + d * 1.618 * rng
    mom_target_name = level_name(beyond[0]) if beyond and mom_target == beyond[0]["p"] else "расширение 1.618"
    m_risk = (mom_trigger - mom_stop) * d
    mom_rr = ((mom_target - mom_trigger) * d / m_risk) if m_risk > 0 else None
    # сила импульса: объём последних 3 свечей к среднему за 20 до них, тело последней свечи в ATR
    vols = [r[5] for r in rows[max(0, i - 22):i - 2]]
    vol_ratio = (sum(r[5] for r in rows[i - 2:i + 1]) / 3) / (sum(vols) / len(vols)) if vols and sum(vols) > 0 else None
    body_atr = abs(rows[i][4] - rows[i][1]) / atr_val
    strong = (vol_ratio or 0) >= 1.5 and body_atr >= 1.0 and (rows[i][4] - rows[i][1]) * d > 0
    return {
        "mom_trigger": mom_trigger, "mom_stop": mom_stop, "mom_target": mom_target,
        "mom_target_name": mom_target_name, "mom_rr": mom_rr,
        "vol_ratio": vol_ratio, "body_atr": body_atr, "strong": strong,
        "d": d, "start": s_price, "start_idx": lo_b + s_idx, "end": e_price, "end_idx": lo_b + best[0],
        "rng": rng, "rng_atr": rng / atr_val, "rng_pct": rng / s_price * 100, "retr": retr,
        "state": state, "state_txt": state_txt, "zone_lo": zone_lo, "zone_hi": zone_hi,
        "fib": {f: fib(f) for f in (0.236, 0.382, 0.5, 0.618, 0.786)},
        "stop": stop, "entry": entry, "targets": targets, "rr": rr,
        "confl": confl, "ema_conf": ema_conf, "pivots": [(lo_b + p[0], p[1], p[2]) for p in piv[-6:]],
    }


def _run_trade(rows, j0, entry, stop, target, d, horizon=SCORE_HORIZON):
    """Сделка с входа на свече j0 (по её закрытию): R или None, если мало данных."""
    risk = (entry - stop) * d
    if risk <= 0:
        return None
    end = min(len(rows), j0 + 1 + horizon)
    for j in range(j0 + 1, end):
        h, l = rows[j][2], rows[j][3]
        adv, fav = (l, h) if d == 1 else (h, l)
        if (adv - stop) * d <= 0:
            return -1.0
        if (fav - target) * d >= 0:
            return (target - entry) * d / risk
    if end - j0 - 1 < horizon:
        return None
    return (rows[end - 1][4] - entry) * d / risk


def simulate_plan(rows, i, st, mode="both", wait=STRUCT_WATCH_BARS):
    """Бэктест плана по структуре. mode: zone — только откат в 0.5–0.618 (отбой: касание и закрытие в сторону сделки),
    momentum — только закрытие за экстремумом импульса, both — что случится первым (так работает бот).
    Возвращает (kind, R): kind = 'zone'/'momentum'/None (входа не было); (None, None) — мало данных."""
    d = st["d"]
    if st["state"] in ("zone", "deep") and mode in ("zone", "both"):
        r = _run_trade(rows, i, rows[i][4], st["stop"], st["end"], d)
        return ("zone", r) if r is not None else (None, None)
    touched = False
    for j in range(i + 1, min(len(rows), i + 1 + wait)):
        o, h, l, c = rows[j][1], rows[j][2], rows[j][3], rows[j][4]
        adv = l if d == 1 else h
        if (c - st["stop"]) * d <= 0:
            return None, 0.0                       # сломали структуру до входа
        if mode in ("momentum", "both") and not touched and (c - st["mom_trigger"]) * d > 0:
            r = _run_trade(rows, j, c, st["mom_stop"], st["mom_target"], d)
            return ("momentum", r) if r is not None else (None, None)
        if mode in ("zone", "both"):
            if (adv - (st["zone_hi"] if d == 1 else st["zone_lo"])) * d <= 0:
                touched = True
            if touched and (c - (st["zone_lo"] if d == 1 else st["zone_hi"])) * d > 0 and (c - o) * d > 0:
                r = _run_trade(rows, j, c, st["stop"], st["end"], d)
                return ("zone", r) if r is not None else (None, None)
    if i + wait >= len(rows):
        return None, None
    return None, 0.0


def structure_text(st, sig, tf, fmtp, pct):
    """Строки сообщения: структура и сценарии входа (продолжение импульсом / откат к Фибо)."""
    word = "вверх" if st["d"] == 1 else "вниз"
    tfs = TF_SHORT.get(tf, tf)
    L = ["&#128208; <b>Структура " + tfs + ":</b> импульс " + word + " " + fmtp(st["start"]) + " → "
         + fmtp(st["end"]) + " (" + "{:.1f}".format(st["rng_pct"]) + "%, " + "{:.1f}".format(st["rng_atr"]) + " ATR), "
         + "откат " + "{:.0f}".format(st["retr"] * 100) + "%: " + st["state_txt"]]
    force = []
    if st.get("vol_ratio"):
        force.append("объём ×" + "{:.1f}".format(st["vol_ratio"]) + " к среднему")
    force.append("тело свечи " + "{:.1f}".format(st["body_atr"]) + " ATR")
    L.append(("&#128293; Импульс сильный: " if st["strong"] else "&#128200; Импульс обычный: ") + ", ".join(force))
    conf = [level_name(lv) + " " + fmtp(lv["p"]) for lv in st["confl"][:2]] + list(st["ema_conf"])
    zone = fmtp(st["zone_lo"]) + "–" + fmtp(st["zone_hi"])
    conf_txt = (" + " + ", ".join(conf) + " — совпадение") if conf else ""
    tg = " · ".join(fmtp(p) + " (" + n + ")" for n, p in st["targets"][:2])
    mom = ("&#127344; Продолжение импульсом: закрытие " + tfs + (" выше " if st["d"] == 1 else " ниже ")
           + fmtp(st["mom_trigger"]) + " → вход, стоп " + fmtp(st["mom_stop"]) + " (за 0.382), цель "
           + fmtp(st["mom_target"]) + " (" + st["mom_target_name"] + ")"
           + (("  R:R " + "{:.1f}".format(st["mom_rr"])) if st["mom_rr"] else ""))
    pull = ("&#127345; Откат: зона " + zone + " (Фибо 0.5–0.618" + conf_txt + ") → вход на отбое, стоп "
            + fmtp(st["stop"]) + " (за 0.786), цели " + tg + (("  R:R " + "{:.1f}".format(st["rr"])) if st["rr"] else ""))
    if st["state"] in ("chase", "shallow"):
        L.append("&#127919; <b>Вход сейчас — вдогонку. Два сценария:</b>")
        L += ([mom, pull] if st["strong"] else [pull, mom])
    elif st["state"] == "zone":
        L.append("&#127919; <b>Цена уже в зоне отката " + zone + "</b> (Фибо 0.5–0.618" + conf_txt + "): вход на отбое, стоп "
                 + fmtp(st["stop"]) + ", цели " + tg)
    elif st["state"] == "deep":
        L.append("&#9888; Откат глубокий (0.618–0.786): вход возможен, но импульс под вопросом; стоп " + fmtp(st["stop"]))
    else:
        L.append("&#10060; Импульс сломан (откат глубже 0.786) — по этой структуре не входить")
    return L


def register_plan(ticker, sig, tf, st, thread_id):
    """Запоминаем план «ждать отката в зону» — бот сам пришлёт сообщение, когда цена туда придёт."""
    try:
        with score_lock_log:
            plans = load_json_file(STRUCT_PLANS_FILE, [])
            now_ms = int(time.time() * 1000)
            plans = [p for p in plans if p.get("expires", 0) > now_ms]
            plans.append({"ticker": ticker, "signal": sig, "tf": tf, "thread_id": thread_id,
                          "created": now_ms, "expires": now_ms + STRUCT_WATCH_BARS * TF_MS[tf],
                          "zone_lo": st["zone_lo"], "zone_hi": st["zone_hi"], "stop": st["stop"],
                          "t1": st["end"], "targets": st["targets"], "d": st["d"], "entry": st["fib"][0.5],
                          "mom_trigger": st["mom_trigger"], "mom_stop": st["mom_stop"], "mom_target": st["mom_target"],
                          "mom_target_name": st["mom_target_name"]})
            save_json_file(STRUCT_PLANS_FILE, plans[-200:])
    except Exception as e:
        print("register_plan error:", e)


def check_plans_once():
    """Проверка планов: цена дошла до зоны и отбилась → «вход»; ушла за стоп → «отмена»;
    ушла к цели без отката → «без отката»."""
    with score_lock_log:
        plans = load_json_file(STRUCT_PLANS_FILE, [])
    if not plans:
        return
    now_ms = int(time.time() * 1000)
    keep = []
    for p in plans:
        try:
            if p.get("expires", 0) <= now_ms:
                continue
            tf = p["tf"]
            sym = to_bybit_symbol(p["ticker"])
            rows = drop_unclosed(score_fetch_klines(sym, tf, 60), tf)
            rows = [r for r in rows if r[0] >= p["created"] - TF_MS[tf] + 1 and r[0] + TF_MS[tf] > p["created"]]
            d = p["d"]
            msg = None
            touched = False
            for r in rows:
                o, h, l, c = r[1], r[2], r[3], r[4]
                adv, fav = (l, h) if d == 1 else (h, l)
                if (c - p["stop"]) * d <= 0:
                    msg = ("&#10060; <b>План отменён — " + p["ticker"] + "</b> " + ("ЛОНГ" if d == 1 else "ШОРТ")
                           + " · Strike " + TF_SHORT.get(tf, tf) + "\nЗакрытие за стопом " + fmt_price(p["stop"])
                           + " (глубже 0.786) — импульс сломан.")
                    break
                if not touched and (c - p.get("mom_trigger", p["t1"])) * d > 0:
                    mt = p.get("mom_target")
                    risk = (c - p.get("mom_stop", p["stop"])) * d
                    rr = ((mt - c) * d / risk) if (mt and risk > 0) else None
                    msg = ("&#128640; <b>Продолжение импульсом — " + p["ticker"] + "</b> " + ("ЛОНГ" if d == 1 else "ШОРТ")
                           + " · Strike " + TF_SHORT.get(tf, tf) + "\nЗакрытие " + ("выше" if d == 1 else "ниже") + " "
                           + fmt_price(p.get("mom_trigger", p["t1"])) + " без отката ($" + fmt_price(c) + ").\n&#128721; Стоп "
                           + fmt_price(p.get("mom_stop", p["stop"])) + " (за 0.382)"
                           + (("  &#127937; Цель " + fmt_price(mt) + " (" + p.get("mom_target_name", "") + ")") if mt else "")
                           + (("  R:R " + "{:.1f}".format(rr)) if rr else ""))
                    break
                if (adv - p["zone_hi" if d == 1 else "zone_lo"]) * d <= 0:
                    touched = True
                if touched and (c - (p["zone_lo"] if d == 1 else p["zone_hi"])) * d > 0 and (c - o) * d > 0:
                    risk = (c - p["stop"]) * d
                    rr = ((p["t1"] - c) * d / risk) if risk > 0 else None
                    tg = " · ".join(fmt_price(t[1]) + " (" + t[0] + ")" for t in p["targets"][:3])
                    msg = ("&#9989; <b>Цена в зоне входа — " + p["ticker"] + "</b> " + ("ЛОНГ" if d == 1 else "ШОРТ")
                           + " · Strike " + TF_SHORT.get(tf, tf) + "\nКоснулась зоны " + fmt_price(p["zone_lo"]) + "–"
                           + fmt_price(p["zone_hi"]) + " и закрылась " + ("вверх" if d == 1 else "вниз")
                           + " ($" + fmt_price(c) + ").\n&#128721; Стоп " + fmt_price(p["stop"]) + "  &#127937; Цели: " + tg
                           + (("  R:R " + "{:.1f}".format(rr)) if rr else ""))
                    break
            if msg:
                send_telegram(msg + "\n------------------------------\n<i>Usoltsev Signals</i>", p.get("thread_id"))
                continue
            keep.append(p)
        except Exception as e:
            print("check_plans error:", e)
            keep.append(p)
    with score_lock_log:
        cur = load_json_file(STRUCT_PLANS_FILE, [])
        new_ones = [p for p in cur if p.get("created", 0) > max([q.get("created", 0) for q in plans] or [0])]
        save_json_file(STRUCT_PLANS_FILE, keep + new_ones)


def plan_watch_loop():
    time.sleep(120)
    while True:
        try:
            beat("signal_plans")
            check_plans_once()
        except Exception as e:
            print("plan_watch_loop error:", e)
        time.sleep(60)


def score_features(rows, i, side, atr_val, preps, sig_tf, t_ms, closes_ind):
    """Все факторы сигнала на свече i ТФ сигнала. closes_ind — индикаторы ТФ сигнала (EMA, RSI)."""
    c = rows[i][4]
    d = 1 if side == "LONG" else -1
    info = {"price": c, "atr": atr_val, "side": side}
    if not atr_val or atr_val <= 0:
        return None, info
    levels = collect_levels(preps, sig_tf, t_ms)
    prev = rows[max(0, i - 100):i]
    if len(prev) >= 20:
        levels.append({"p": max(r[2] for r in prev), "tf": sig_tf, "poc": False, "kind": "max"})
        levels.append({"p": min(r[3] for r in prev), "tf": sig_tf, "poc": False, "kind": "min"})
    for lv in levels:
        lv["dist"] = (lv["p"] - c) * d / atr_val     # >0 — по ходу сделки, <0 — позади
        lv["state"] = level_state(rows, i, lv, d, atr_val)
    vol_lv = [lv for lv in levels if lv["kind"] == "vol"]
    ext_lv = [lv for lv in levels if lv["kind"] != "vol"]

    ahead = sorted([lv for lv in vol_lv if lv["state"] == "ahead"], key=lambda x: x["dist"])
    blocks = [lv for lv in ahead if lv["dist"] <= SCORE_BLOCK_ATR]
    targets = [lv for lv in ahead if lv["dist"] > SCORE_BLOCK_ATR]
    ext_blocks = [lv for lv in ext_lv if lv["state"] == "ahead" and lv["dist"] <= SCORE_BLOCK_ATR]
    behind = sorted([lv for lv in vol_lv if lv["state"] != "ahead" and -lv["dist"] <= SCORE_BEHIND_ATR],
                    key=lambda x: -x["dist"])          # ближайшие к цене первыми
    fb = [lv for lv in behind if lv["state"] == "false_break"]
    rj = [lv for lv in behind if lv["state"] == "rejection"]
    br = [lv for lv in behind if lv["state"] == "broken"]
    supports = fb + rj + br
    room = min(targets[0]["dist"], 6.0) if targets else 6.0

    # таблица MTF
    mtf_list = [(h, trend_at(preps.get(h), t_ms)) for h in MTF_TABLE_TFS]
    valid = [t for _, t in mtf_list if t is not None]
    agree = sum(1 for t in valid if t == d)
    against = sum(1 for t in valid if t == -d)
    mtf = (agree - against) / len(valid) if valid else 0.0

    def side_of(v):
        return 0.0 if not v else (1.0 if (c - v) * d > 0 else -1.0)
    e50, e100, e200 = closes_ind["e50"][i], closes_ind["e100"][i], closes_ind["e200"][i]
    rsi, rsi_ma = closes_ind["rsi"][i], closes_ind["rsi_ma"][i]
    rsi_f = 0.0
    if rsi is not None and rsi_ma is not None:
        rsi_f = 1.0 if (rsi - rsi_ma) * d > 0 else -1.0

    struct = market_structure(rows, i, side, atr_val, closes_ind["atr"], levels,
                              {"EMA50": e50, "EMA100": e100})
    feats = {
        "block": 1.0 if blocks else 0.0,
        "block_major": 1.0 if any(is_major(lv) for lv in blocks) else 0.0,
        "extreme_block": 1.0 if ext_blocks else 0.0,
        "false_break": 1.0 if fb else 0.0,
        "rejection": 1.0 if rj else 0.0,
        "broken": 1.0 if br else 0.0,
        "support_major": 1.0 if any(is_major(lv) for lv in supports) else 0.0,
        "room": room / 6.0,
        "mtf": mtf,
        "ema50": side_of(e50),
        "ema100": side_of(e100),
        "rsi": rsi_f,
        "chase": 1.0 if struct and struct["state"] == "chase" else 0.0,
        "in_zone": 1.0 if struct and struct["state"] == "zone" else 0.0,
        "confluence": 1.0 if struct and (struct["confl"] or struct["ema_conf"]) else 0.0,
    }
    # стоп — за ближайшим опорным уровнем позади (или 1.5 ATR), цель — следующий уровень по ходу
    stop_lv = supports[0] if supports else (behind[0] if behind else None)
    stop = (stop_lv["p"] - d * 0.3 * atr_val) if stop_lv else (c - d * SCORE_SL_ATR * atr_val)
    target_lv = targets[0] if targets else None
    target = target_lv["p"] if target_lv else None
    rr = None
    if target is not None and abs(c - stop) > 0:
        rr = abs(target - c) / abs(c - stop)
    info.update({"levels": levels, "blocks": blocks, "ext_blocks": ext_blocks, "fb": fb, "rj": rj, "br": br,
                 "targets": targets, "stop": stop, "stop_lv": stop_lv, "target": target, "target_lv": target_lv,
                 "rr": rr, "room": room, "mtf_list": mtf_list, "agree": agree, "against": against,
                 "n_mtf": len(valid), "e50": e50, "e100": e100, "e200": e200, "ema200_side": side_of(e200),
                 "rsi": rsi, "rsi_ma": rsi_ma, "struct": struct})
    return feats, info


def indicators_for(rows):
    closes = [r[4] for r in rows]
    rsi = rsi_series_any(closes, 14)
    return {"atr": rma_atr_series(rows), "e50": ema_series_any(closes, 50), "e100": ema_series_any(closes, 100),
            "e200": ema_series_any(closes, 200), "rsi": rsi, "rsi_ma": sma_series_any(rsi, 14)}


def score_prob(feats, model):
    z = model.get("bias", 0.0)
    for k in SCORE_FEATURES:
        z += model["weights"].get(k, 0.0) * feats.get(k, 0.0)
    z = max(-30, min(30, z))
    return 1.0 / (1.0 + math.exp(-z))


def outcome_after(rows, i, side, atr_val):
    """1 — дошла до цели раньше стопа, 0 — стоп/не дошла за SCORE_HORIZON свечей, None — мало данных."""
    entry = rows[i][4]
    tp = entry + (SCORE_TP_ATR * atr_val if side == "LONG" else -SCORE_TP_ATR * atr_val)
    sl = entry - (SCORE_SL_ATR * atr_val if side == "LONG" else -SCORE_SL_ATR * atr_val)
    end = min(len(rows), i + 1 + SCORE_HORIZON)
    for j in range(i + 1, end):
        h, l = rows[j][2], rows[j][3]
        if side == "LONG":
            if l <= sl:
                return 0
            if h >= tp:
                return 1
        else:
            if h >= sl:
                return 0
            if l <= tp:
                return 1
    if end - i - 1 < SCORE_HORIZON:
        return None
    return 0


def load_score_models():
    m = load_json_file(SCORE_WEIGHTS_FILE, None)
    if not m or m.get("version") != SCORE_WEIGHTS_FILE_VERSION or "by_tf" not in m:
        return None
    return m


def load_score_model(tf="15"):
    m = load_score_models()
    if not m:
        return dict(SCORE_DEFAULT_MODEL)
    return m["by_tf"].get(_norm_interval(tf)) or dict(SCORE_DEFAULT_MODEL)


def fit_logistic(X, y, l2=0.05, iters=800, lr=0.8):
    n = len(X)
    w = [0.0] * len(X[0])
    b = 0.0
    for _ in range(iters):
        gw = [0.0] * len(w)
        gb = 0.0
        for xi, yi in zip(X, y):
            z = b + sum(wj * xj for wj, xj in zip(w, xi))
            z = max(-30, min(30, z))
            e = 1.0 / (1.0 + math.exp(-z)) - yi
            gb += e
            for j in range(len(w)):
                gw[j] += e * xi[j]
        b -= lr * gb / n
        for j in range(len(w)):
            w[j] -= lr * (gw[j] / n + l2 * w[j])
    return w, b


def _bucket_report(probs, ys):
    buckets = [("слабый (<45%)", 0, 0.45), ("средний (45–55%)", 0.45, 0.55), ("сильный (≥55%)", 0.55, 2)]
    rep = {}
    for name, lo, hi in buckets:
        sel = [yy for pp, yy in zip(probs, ys) if lo <= pp < hi]
        rep[name] = {"сигналов": len(sel),
                     "отработало %": round(100.0 * sum(sel) / len(sel), 1) if sel else None}
    return rep


def _factor_report(samples):
    def rate(sel):
        return {"сигналов": len(sel),
                "отработало %": round(100.0 * sum(s["y"] for s in sel) / len(sel), 1) if sel else None}
    f = lambda s, k: s["f"][k]
    nd = lambda s: s["near"] if s["near"] is not None else 99
    return {
        "все сигналы": rate(samples),
        "ближайший объёмный уровень по ходу сделки": {
            "до 0.3 ATR (прямо в уровень)": rate([s for s in samples if nd(s) <= 0.3]),
            "0.3–0.6 ATR": rate([s for s in samples if 0.3 < nd(s) <= 0.6]),
            "0.6–1.5 ATR": rate([s for s in samples if 0.6 < nd(s) <= 1.5]),
            "1.5–3 ATR": rate([s for s in samples if 1.5 < nd(s) <= 3]),
            "дальше 3 ATR": rate([s for s in samples if 3 < nd(s) < 99]),
            "уровней по ходу нет": rate([s for s in samples if nd(s) == 99]),
        },
        "упор в главный/старший уровень": rate([s for s in samples if f(s, "block_major") == 1]),
        "упор только в мелкий уровень": rate([s for s in samples if f(s, "block") == 1 and f(s, "block_major") == 0]),
        "без упора": rate([s for s in samples if f(s, "block") == 0]),
        "упор в макс/мин периода": rate([s for s in samples if f(s, "extreme_block") == 1]),
        "ложный пробой против сделки и возврат": rate([s for s in samples if f(s, "false_break") == 1]),
        "отбой от уровня": rate([s for s in samples if f(s, "rejection") == 1]),
        "пробой уровня в сторону сделки": rate([s for s in samples if f(s, "broken") == 1]),
        "опора — главный/старший уровень": rate([s for s in samples if f(s, "support_major") == 1]),
        "нет ни пробоя, ни отбоя": rate([s for s in samples if f(s, "false_break") + f(s, "rejection") + f(s, "broken") == 0]),
        "ложный пробой/отбой и нет упора": rate([s for s in samples if (f(s, "false_break") or f(s, "rejection")) and f(s, "block") == 0]),
        "ТФ за (больше половины)": rate([s for s in samples if f(s, "mtf") > 0.3]),
        "ТФ смешанно": rate([s for s in samples if -0.3 <= f(s, "mtf") <= 0.3]),
        "ТФ против": rate([s for s in samples if f(s, "mtf") < -0.3]),
        "по EMA50 и EMA100": rate([s for s in samples if f(s, "ema50") > 0 and f(s, "ema100") > 0]),
        "против EMA50 и EMA100": rate([s for s in samples if f(s, "ema50") < 0 and f(s, "ema100") < 0]),
        "по EMA200 (для сравнения)": rate([s for s in samples if s.get("e200", 0) > 0]),
        "против EMA200 (для сравнения)": rate([s for s in samples if s.get("e200", 0) < 0]),
        "RSI за (по сторону средней)": rate([s for s in samples if f(s, "rsi") > 0]),
        "RSI против": rate([s for s in samples if f(s, "rsi") < 0]),
        "по монетам": {sym: rate([s for s in samples if s["sym"] == sym])
                       for sym in sorted(set(s["sym"] for s in samples))},
    }


def collect_score_samples(coins=None, tfs=None, log=None):
    coins = coins or SCORE_COINS
    tfs = tfs or SCORE_TFS
    samples = []
    for sym in coins:
        cache = {}

        def get_tf(h, need):
            if h not in cache or len(cache[h]["rows"]) < min(need, 50000):
                cache[h] = prep_tf(score_fetch_klines(sym, h, need), h)
            return cache[h]

        for tf in tfs:
            beat("signal_score", "история " + sym + " " + tf)
            rows = drop_unclosed(score_fetch_klines(sym, tf, SCORE_HISTORY_BARS.get(tf, 3000)), tf)
            if len(rows) < 300:
                if log is not None:
                    log.append(sym + " " + tf + ": мало свечей (" + str(len(rows)) + ")")
                continue
            span = rows[-1][0] - rows[0][0]
            preps = {tf: prep_tf(rows, tf)}
            for h in set(MTF_TABLE_TFS + level_tfs_for(tf)):
                if h == tf:
                    continue
                need = int(span / TF_MS[h]) + 260
                if h == "5":
                    need = min(need, SCORE_5M_MAX_BARS)
                elif h == "15":
                    need = min(need, SCORE_HISTORY_BARS["15"])
                preps[h] = get_tf(h, min(need, 50000))
            atr = rma_atr_series(rows)
            ind = indicators_for(rows)
            n_sig = 0
            for i, side in strike_signals(rows):
                if i < 210 or atr[i] is None:
                    continue
                t_ms = rows[i][0] + TF_MS[tf]
                feats, finfo = score_features(rows, i, side, atr[i], preps, tf, t_ms, ind)
                if feats is None:
                    continue
                y = outcome_after(rows, i, side, atr[i])
                if y is None:
                    continue
                near = finfo["blocks"][0]["dist"] if finfo["blocks"] else (
                    finfo["targets"][0]["dist"] if finfo["targets"] else None)
                stc = finfo.get("struct")
                ok = stc and stc["state"] != "broken"
                zone = simulate_plan(rows, i, stc, "zone") if ok else None
                mom = simulate_plan(rows, i, stc, "momentum") if ok else None
                both = simulate_plan(rows, i, stc, "both") if ok else None
                samples.append({"t": t_ms, "sym": sym, "tf": tf, "side": side, "f": feats, "y": y,
                                "near": near, "e200": finfo["ema200_side"],
                                "state": stc["state"] if stc else "none",
                                "zone": zone, "mom": mom, "both": both, "strong": bool(stc and stc["strong"]),
                                "confl": bool(stc and (stc["confl"] or stc["ema_conf"]))})
                n_sig += 1
            if log is not None:
                log.append(sym + " " + tf + ": свечей " + str(len(rows)) + ", сигналов " + str(n_sig))
    samples.sort(key=lambda s: s["t"])
    return samples


def _strategy_report(samples):
    """Сравнение входов: по сигналу (±1.5 ATR) / откат в 0.5–0.618 / продолжение импульсом / план бота (что первым)."""
    def sig_stats(sel):
        if not sel:
            return {"сигналов": 0}
        w = sum(s["y"] for s in sel)
        return {"сигналов": len(sel), "винрейт %": round(100.0 * w / len(sel), 1),
                "средний R": round((2.0 * w - len(sel)) / len(sel), 3)}
    def plan_stats(sel, key):
        z = [s for s in sel if s.get(key) and s[key][1] is not None]
        if not z:
            return {"сигналов": 0}
        trades = [s[key] for s in z if s[key][0]]
        rs = [t[1] for t in trades]
        out = {"сигналов": len(z), "был вход %": round(100.0 * len(trades) / len(z), 1), "сделок": len(trades),
               "винрейт %": round(100.0 * sum(1 for r in rs if r > 0) / len(rs), 1) if rs else None,
               "средний R на сделку": round(sum(rs) / len(rs), 3) if rs else None}
        if key == "both" and trades:
            out["из них откат / импульс"] = "%d / %d" % (sum(1 for t in trades if t[0] == "zone"),
                                                         sum(1 for t in trades if t[0] == "momentum"))
        return out
    imp = [s for s in samples if s.get("state") not in (None, "none", "broken")]
    by_state = {}
    for k, name in [("chase", "у вершины импульса"), ("shallow", "неглубокий откат"),
                    ("zone", "в зоне"), ("deep", "глубокий откат")]:
        sel = [s for s in imp if s["state"] == k]
        by_state[name] = {"по сигналу": sig_stats(sel), "план бота": plan_stats(sel, "both")}
    return {
        "вход по сигналу (все)": sig_stats(samples),
        "вход по сигналу (есть импульс)": sig_stats(imp),
        "откат в 0.5–0.618 и отбой": plan_stats(imp, "zone"),
        "откат, есть совпадение с уровнем/EMA": plan_stats([s for s in imp if s.get("confl")], "zone"),
        "откат, без совпадения": plan_stats([s for s in imp if not s.get("confl")], "zone"),
        "продолжение импульсом (закрытие за хаем)": plan_stats(imp, "mom"),
        "продолжение, импульс сильный (объём ×1.5+)": plan_stats([s for s in imp if s.get("strong")], "mom"),
        "продолжение, импульс обычный": plan_stats([s for s in imp if not s.get("strong")], "mom"),
        "план бота: что случится первым": plan_stats(imp, "both"),
        "по положению в структуре": by_state,
        "импульс сломан (откат >0.786)": sig_stats([s for s in samples if s.get("state") == "broken"]),
        "импульса нет": sig_stats([s for s in samples if s.get("state") == "none"]),
    }


def _fit_and_report(samples):
    X = [[s["f"][k] for k in SCORE_FEATURES] for s in samples]
    y = [s["y"] for s in samples]
    cut = int(len(samples) * 0.7)
    w_tr, b_tr = fit_logistic(X[:cut], y[:cut])
    m_tr = {"weights": dict(zip(SCORE_FEATURES, w_tr)), "bias": b_tr}
    test_probs = [score_prob(dict(zip(SCORE_FEATURES, x)), m_tr) for x in X[cut:]]
    test_rep = _bucket_report(test_probs, y[cut:])
    strong, weak = test_rep["сильный (≥55%)"], test_rep["слабый (<45%)"]
    works = (strong["отработало %"] is not None and weak["отработало %"] is not None
             and strong["отработало %"] - weak["отработало %"] >= 8
             and strong["сигналов"] >= 15 and weak["сигналов"] >= 15)
    w_all, b_all = fit_logistic(X, y)
    return {
        "weights": {k: round(v, 4) for k, v in zip(SCORE_FEATURES, w_all)},
        "bias": round(b_all, 4),
        "calibrated": True,
        "works_on_test": works,
        "report": {
            "сигналов всего": len(samples),
            "стратегии входа": _strategy_report(samples),
            "факторы (вся история)": _factor_report(samples),
            "проверка на последних 30% (модель их не видела)": test_rep,
            "вывод": ("оценка разделяет сильные и слабые сигналы" if works
                      else "на проверке оценка разделяет сигналы слабо — проценты ориентировочные"),
        },
    }


def calibrate_signal_score():
    """Бэктест Strike + подбор весов отдельно по каждому ТФ. Модель и отчёт сохраняются."""
    if not score_lock.acquire(blocking=False):
        return {"ошибка": "калибровка уже идёт"}
    try:
        log = []
        samples = collect_score_samples(log=log)
        if len(samples) < 100:
            return {"ошибка": "мало сигналов для калибровки: " + str(len(samples)), "лог": log}
        by_tf = {}
        for tf in SCORE_TFS:
            sub = [x for x in samples if x["tf"] == tf]
            if len(sub) >= 100:
                by_tf[tf] = _fit_and_report(sub)
        pooled = _fit_and_report(samples)
        for tf in SCORE_TFS:
            if tf not in by_tf:
                by_tf[tf] = dict(pooled, note="мало сигналов на этом ТФ — общая модель по всем ТФ")
        model = {
            "version": SCORE_WEIGHTS_FILE_VERSION,
            "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "что считается отработкой": "+%.1f ATR раньше, чем -%.1f ATR, в пределах %d свечей"
                                        % (SCORE_TP_ATR, SCORE_SL_ATR, SCORE_HORIZON),
            "by_tf": by_tf,
            "лог": log,
        }
        save_json_file(SCORE_WEIGHTS_FILE, model)
        return model
    except Exception as e:
        return {"ошибка": type(e).__name__ + ": " + str(e)}
    finally:
        score_lock.release()


# ───────── Claude: вердикт по сигналу ─────────
SCORE_CLAUDE_SYSTEM = (
    "Ты — опытный трейдер криптофьючерсов и разбираешь сигнал индикатора Strike (смена тренда канала, свеча закрыта). "
    "Сигнал Strike означает «тренд сменился», а НЕ «входить сейчас». Твоя задача — понять структуру графика "
    "и сказать, ГДЕ вход, где стоп и что отменяет идею.\n"
    "Как думать (логика трейдера, которому ты помогаешь):\n"
    "1) Структура: найди импульс в сторону сигнала и где цена сейчас относительно него. Если сигнал пришёл "
    "на вершине импульсной свечи — вход прямо сейчас вдогонку, стоп получается далеко. Дальше два равноправных "
    "сценария, выбирай по признакам, а не по шаблону: (А) продолжение импульсом — сильный импульс (объём выше "
    "среднего, большие тела, пробит значимый уровень, старшие ТФ за) часто идёт дальше без отката: вход на "
    "закрытии за экстремумом импульса, стоп за 0.382; (Б) откат в золотую зону Фибо 0.5–0.618 импульса, особенно "
    "если там же объёмный уровень (любого ТФ) или EMA — совпадение: вход на отбое, стоп за 0.786. "
    "Фибо — одно из возможных условий, а не обязательное. Откат глубже 0.786 — импульс сломан.\n"
    "2) Уровни объёма: не входить прямо в непробитый уровень (особенно главный и старших ТФ). Ложный пробой "
    "против сделки и возврат, отбой/ретест уровня, пробой с закреплением — сильные аргументы. Цена ходит от "
    "уровня к уровню: цели — хай импульса, следующий объёмный уровень, расширение 1.272/1.618.\n"
    "3) Контекст: согласие ТФ таблицы (5м…1н; старшие важнее), RSI относительно своей средней "
    "(ниже — за шорт, выше — за лонг), EMA50/EMA100 как ориентир тренда; структура 1ч как фон.\n"
    "4) Думай сам: если видишь в свечах то, чего нет в подсказках (двойное дно/вершина, слом структуры, "
    "поглощение, затухание объёма), используй это. Подсказки бота могут ошибаться — проверяй по свечам.\n"
    "5) Статистика бэктеста дана для калибровки — не будь увереннее, чем позволяют данные.\n"
    "Ответ строго в 5 строках, по-русски, без markdown, с конкретными ценами:\n"
    "ВЕРДИКТ: ВХОДИТЬ СЕЙЧАС или ЖДАТЬ ПРОБОЯ или ЖДАТЬ ОТКАТА или ПРОПУСТИТЬ\n"
    "УВЕРЕННОСТЬ: число 0-100%\n"
    "ПЛАН: какой сценарий вероятнее и почему; вход (цена или зона), стоп, 1–2 цели\n"
    "ПОЧЕМУ: одно-два коротких предложения о структуре\n"
    "ОТМЕНА: что ломает идею (например закрытие 15м ниже X)"
)


def _fmt_rows_compact(rows, n):
    out = []
    for r in rows[-n:]:
        ts = datetime.fromtimestamp(r[0] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M")
        out.append("%s o=%s h=%s l=%s c=%s v=%.0f" % (ts, fmt_price(r[1]), fmt_price(r[2]),
                                                     fmt_price(r[3]), fmt_price(r[4]), r[5]))
    return "\n".join(out)


def _struct_prompt_lines(st, name):
    if not st:
        return [name + ": явного импульса в сторону сделки нет"]
    fib = st["fib"]
    return [
        name + ": импульс %s → %s (%.1f%%, %.1f ATR), откат сейчас %.0f%% — %s" % (
            fmt_price(st["start"]), fmt_price(st["end"]), st["rng_pct"], st["rng_atr"], st["retr"] * 100, st["state_txt"]),
        "  Фибо отката: 0.236=%s 0.382=%s 0.5=%s 0.618=%s 0.786=%s; зона входа %s–%s; стоп за 0.786: %s" % (
            fmt_price(fib[0.236]), fmt_price(fib[0.382]), fmt_price(fib[0.5]), fmt_price(fib[0.618]),
            fmt_price(fib[0.786]), fmt_price(st["zone_lo"]), fmt_price(st["zone_hi"]), fmt_price(st["stop"])),
        "  Совпадения в зоне: " + (", ".join([level_name(lv) + " " + fmt_price(lv["p"]) for lv in st["confl"]]
                                             + st["ema_conf"]) or "нет"),
        "  Цели после отката: " + ", ".join(n + " " + fmt_price(p) for n, p in st["targets"]),
        "  Сценарий продолжения: закрытие за %s, стоп за 0.382 %s, цель %s (%s)" % (
            fmt_price(st["mom_trigger"]), fmt_price(st["mom_stop"]), fmt_price(st["mom_target"]), st["mom_target_name"]),
        "  Сила импульса: объём последних 3 свечей ×%s к среднему, тело последней свечи %.1f ATR" % (
            ("%.1f" % st["vol_ratio"]) if st.get("vol_ratio") else "—", st["body_atr"]),
        "  Последние свинги: " + ", ".join(t + " " + fmt_price(p) for _, p, t in st["pivots"]),
    ]


def build_claude_signal_prompt(ticker, sig, tf, info, prob, model, rows, rows_1h, st_1h):
    c = info["price"]
    pct = lambda p: "{:+.2f}%".format((p - c) / c * 100)
    st_ru = {"ahead": "по ходу сделки, не пробит", "false_break": "ложный пробой против сделки и возврат",
             "broken": "пробит в сторону сделки", "rejection": "отбой от уровня", "behind": "позади, без событий"}
    lv_lines = []
    for lv in sorted(info["levels"], key=lambda x: x["p"], reverse=True):
        if abs(lv["dist"]) > 8:
            continue
        lv_lines.append("%s %s (%s, %.1f ATR) — %s" % (level_name(lv), fmt_price(lv["p"]), pct(lv["p"]),
                                                      lv["dist"], st_ru.get(lv["state"], lv["state"])))
    mtf = ", ".join(TF_SHORT[h] + ":" + ({1: "UP", -1: "DOWN", 0: "FLAT"}.get(t, "нет данных"))
                    for h, t in info["mtf_list"])
    ema = lambda v: ("выше" if c > v else "ниже") + " " + fmt_price(v) if v else "нет данных"
    rep = (model.get("report") or {})
    fr = rep.get("факторы (вся история)", {})
    stats = []
    for k in ["все сигналы", "упор в главный/старший уровень", "без упора", "ложный пробой против сделки и возврат",
              "ТФ за (больше половины)", "ТФ против"]:
        if k in fr and fr[k].get("сигналов"):
            stats.append("%s: %s%% из %s" % (k, fr[k]["отработало %"], fr[k]["сигналов"]))
    strat = rep.get("стратегии входа", {})
    for k in ["вход по сигналу (есть импульс)", "откат в 0.5–0.618 и отбой", "откат, есть совпадение с уровнем/EMA",
              "продолжение импульсом (закрытие за хаем)", "продолжение, импульс сильный (объём ×1.5+)"]:
        v = strat.get(k)
        if v and v.get("сигналов"):
            stats.append(k + ": " + ", ".join("%s %s" % (kk, vv) for kk, vv in v.items()))
    parts = [
        "Сигнал: %s %s, ТФ %s, цена %s, ATR %s" % (sig, ticker, TF_SHORT.get(tf, tf), fmt_price(c), fmt_price(info["atr"])),
        "СТРУКТУРА:",
    ] + _struct_prompt_lines(info.get("struct"), "ТФ сигнала " + TF_SHORT.get(tf, tf)) + (
        _struct_prompt_lines(st_1h, "1ч (фон)") if tf != "60" else []) + [
        "Уровни объёма (сверху вниз; расстояние в ATR: + по ходу сделки, − позади):",
        "\n".join(lv_lines) or "нет",
        "Тренды ТФ (EMA20/EMA50): " + mtf,
        "Цена относительно EMA50: %s; EMA100: %s; EMA200: %s" % (ema(info["e50"]), ema(info["e100"]), ema(info["e200"])),
        "RSI14: %s, его средняя: %s" % ("%.1f" % info["rsi"] if info["rsi"] is not None else "—",
                                        "%.1f" % info["rsi_ma"] if info["rsi_ma"] is not None else "—"),
        "Формула бота: похожие сигналы отрабатывали в %d%% (отработка = +%.1f ATR раньше −%.1f ATR)" % (
            round(prob * 100), SCORE_TP_ATR, SCORE_SL_ATR),
        "Бэктест этого ТФ: " + ("; ".join(stats) if stats else "ещё нет"),
        "Последние 40 свечей ТФ сигнала (UTC):",
        _fmt_rows_compact(rows, 40),
    ]
    if rows_1h and tf != "60":
        parts += ["Последние 30 свечей 1ч (UTC):", _fmt_rows_compact(rows_1h, 30)]
    return "\n".join(parts)


def ask_claude_signal(prompt):
    """Вердикт Claude: dict(verdict, conf, plan, why, cancel) или None."""
    if not SCORE_CLAUDE_ENABLED:
        return None
    text, err = call_claude_opus(SCORE_CLAUDE_SYSTEM, prompt, max_tokens=SCORE_CLAUDE_MAX_TOKENS)
    if not text:
        print("ask_claude_signal error:", err)
        return None
    res = {"verdict": None, "conf": None, "plan": "", "why": "", "cancel": ""}
    for line in text.splitlines():
        s = line.strip()
        u = s.upper()
        val = s.split(":", 1)[-1].strip() if ":" in s else ""
        if u.startswith("ВЕРДИКТ"):
            for v, key in (("ПРОПУСТ", "ПРОПУСТИТЬ"), ("ПРОБО", "ЖДАТЬ ПРОБОЯ"), ("ЖДАТЬ", "ЖДАТЬ ОТКАТА"),
                           ("ВХОДИТЬ", "ВХОДИТЬ СЕЙЧАС")):
                if v in u:
                    res["verdict"] = key
                    break
        elif u.startswith("УВЕРЕННОСТЬ"):
            m = re.search(r"(\d{1,3})", s)
            if m:
                res["conf"] = int(m.group(1))
        elif u.startswith("ПЛАН"):
            res["plan"] = val
        elif u.startswith("ПОЧЕМУ"):
            res["why"] = val
        elif u.startswith("ОТМЕНА"):
            res["cancel"] = val
    if not res["verdict"]:
        return None
    return res


def analyze_strike_signal(ticker, sig, tf, thread_id=None, register=False):
    """Анализ одного сигнала: компактные строки для сообщения (2–3), данные для журнала
    и блок для общего запроса к Claude. Возвращает (текст HTML, данные) или (None, None)."""
    if sig not in ("LONG", "SHORT") or is_non_tradable(ticker):
        return None, None
    sym = to_bybit_symbol(ticker)
    tf = _norm_interval(tf)
    if tf not in SCORE_ANALYZE_TFS:
        return None, None
    rows = drop_unclosed(score_fetch_klines(sym, tf, 400), tf)
    if len(rows) < 120:
        return None, None
    i = len(rows) - 1
    t_ms = rows[i][0] + TF_MS[tf]
    preps = {tf: prep_tf(rows, tf)}
    for h in set(MTF_TABLE_TFS + level_tfs_for(tf)):
        if h != tf:
            preps[h] = prep_tf(drop_unclosed(score_fetch_klines(sym, h, 300 if h == "60" else 150), h), h)
    ind = indicators_for(rows)
    atr = ind["atr"]
    feats, info = score_features(rows, i, sig, atr[i], preps, tf, t_ms, ind)
    if feats is None:
        return None, None
    st_1h = None
    rows_1h = preps.get("60", {}).get("rows") if preps.get("60") else None
    if rows_1h and tf != "60" and len(rows_1h) > 60:
        a1 = rma_atr_series(rows_1h)
        st_1h = market_structure(rows_1h, len(rows_1h) - 1, sig, a1[-1], a1, info["levels"])
    model = load_score_model(tf)
    p = score_prob(feats, model)
    c = info["price"]
    pct = lambda x: "{:+.1f}%".format((x - c) / c * 100)
    fp = lambda x: fmt_price(x)
    up_word = "вверх" if sig == "LONG" else "вниз"
    against_word = "вниз" if sig == "LONG" else "вверх"
    st = info.get("struct")

    # строка 1 — главное по уровням (упор важнее всего)
    key = []
    for lv in info["blocks"][:1]:
        key.append("&#9940; прямо в " + level_name(lv) + " " + fp(lv["p"]) + " (" + pct(lv["p"]) + "), ждать пробоя")
    for lv in info["fb"][:1]:
        key.append("&#9989; ложный пробой " + against_word + " и возврат: " + level_name(lv) + " " + fp(lv["p"]))
    for lv in info["br"][:1]:
        if len(key) < 2:
            key.append("&#9989; пробит " + level_name(lv) + " " + fp(lv["p"]))
    for lv in info["rj"][:1]:
        if len(key) < 2:
            key.append("&#9989; отбой от " + level_name(lv) + " " + fp(lv["p"]))
    if not key:
        key.append("&#9898; у уровней ничего значимого")
    lines = [" · ".join(key)]
    # строка 2 — контекст и ориентиры
    ctx = []
    if info["n_mtf"]:
        ctx.append("ТФ " + str(info["agree"]) + "/" + str(info["n_mtf"]) + (" &#8593;" if sig == "LONG" else " &#8595;"))
    if info["e50"] and info["e100"]:
        s50, s100 = feats["ema50"], feats["ema100"]
        ctx.append("EMA " + ("за" if s50 > 0 and s100 > 0 else "против" if s50 < 0 and s100 < 0 else "между"))
    if info["rsi"] is not None and info["rsi_ma"] is not None:
        ctx.append("RSI " + ("за" if feats["rsi"] > 0 else "против"))
    if info["target"]:
        ctx.append("&#127919; " + fp(info["target"]) + " (" + pct(info["target"]) + ")")
    ctx.append("&#128721; " + fp(info["stop"]) + " (" + pct(info["stop"]) + ")")
    lines.append(" · ".join(ctx))
    # строка 3 — только если вход явно вдогонку (растянутая свеча / далеко от импульса)
    extended = bool(st and st["state"] == "chase" and (st["body_atr"] >= 2.0 or st["rng_atr"] >= 5.0))
    if extended:
        lines.append("&#9888; вдогонку (свеча " + "{:.1f}".format(st["body_atr"]) + " ATR, импульс "
                     + "{:.1f}".format(st["rng_atr"]) + " ATR): лучше откат к " + fp(st["zone_lo"]) + "–" + fp(st["zone_hi"])
                     + " или закрытие за " + fp(st["mom_trigger"]))
    # блок для общего запроса к Claude
    lv_txt = []
    st_ru = {"ahead": "по ходу, не пробит", "false_break": "ложный пробой против сделки и возврат",
             "broken": "пробит в сторону сделки", "rejection": "отбой", "behind": "позади"}
    for lv in sorted(info["levels"], key=lambda x: abs(x["dist"]))[:6]:
        lv_txt.append("%s %s (%s, %.1f ATR, %s)" % (level_name(lv), fp(lv["p"]), pct(lv["p"]), lv["dist"],
                                                    st_ru.get(lv["state"], lv["state"])))
    mtf = " ".join(TF_SHORT[h] + ":" + ({1: "UP", -1: "DOWN", 0: "FLAT"}.get(t, "—")) for h, t in info["mtf_list"])
    claude_ctx = "\n".join([
        "%s %s %s, цена %s, ATR %s" % (sig, ticker, TF_SHORT.get(tf, tf), fp(c), fp(info["atr"])),
        "  Уровни рядом: " + "; ".join(lv_txt),
        "  ТФ: " + mtf + "; EMA50 " + (("выше" if c > info["e50"] else "ниже") if info["e50"] else "—")
        + ", EMA100 " + (("выше" if c > info["e100"] else "ниже") if info["e100"] else "—")
        + "; RSI %s / средняя %s" % ("%.0f" % info["rsi"] if info["rsi"] is not None else "—",
                                     "%.0f" % info["rsi_ma"] if info["rsi_ma"] is not None else "—"),
        "  " + ("\n  ".join(_struct_prompt_lines(st, "Структура " + TF_SHORT.get(tf, tf))[:2])),
        ("  " + _struct_prompt_lines(st_1h, "1ч")[0]) if (tf != "60") else "",
        "  Последние 12 свечей:\n" + "\n".join("    " + x for x in _fmt_rows_compact(rows, 12).splitlines()),
        "  Похожие сигналы на истории: %d%%" % round(p * 100),
    ])
    data = {"prob": round(p, 3), "features": feats, "state": st["state"] if st else "none",
            "stop": info["stop"], "target": info["target"], "claude_ctx": claude_ctx, "side": sig,
            "ticker": ticker, "tf": tf}
    return "\n".join(lines) + "\n", data


# ───────── Общая картина пакета + один запрос к Claude на весь пакет ─────────
PACK_NEWS_MAX_AGE_H = 3

def _btc_change_lines():
    """BTC: изменение за 1ч / 4ч / 24ч по свечам Bybit."""
    rows = score_fetch_klines("BTCUSDT", "60", 30)
    if len(rows) < 25:
        return None
    c = rows[-1][4]
    ch = lambda n: (c / rows[-1 - n][4] - 1) * 100
    return {"price": c, "1h": ch(1), "4h": ch(4), "24h": ch(24)}


def _fresh_news(max_age_h=PACK_NEWS_MAX_AGE_H):
    try:
        ctx = get_btc_news_context()
    except Exception as e:
        print("pack news error:", e)
        return [], ""
    out = []
    for ln in (ctx.get("crypto") or []) + (ctx.get("macro") or []):
        m = re.match(r"\[(<1ч|\d+)ч? назад", ln)
        if not m:
            continue
        age = 0 if m.group(1) == "<1ч" else int(m.group(1))
        if age <= max_age_h:
            out.append((age, ln))
    out.sort(key=lambda x: x[0])
    return [ln for _, ln in out[:8]], ctx.get("fng") or ""


SCORE_PACK_SYSTEM = (
    "Ты — опытный трейдер криптофьючерсов. Пришёл пакет сигналов индикатора Strike (смена тренда канала, "
    "свеча закрыта) — часто сразу по нескольким монетам. Твоя задача — ДУМАТЬ, а не пересказывать факты:\n"
    "1) Сначала общая картина: если много монет развернулись одновременно в одну сторону — это движение всего "
    "рынка (BTC, макро, новости), а не отдельных монет. Найди вероятную причину: свежие новости/макро за последние "
    "часы, движение BTC, начало сессии. Если причины не видно — так и скажи. Оцени, импульс устойчивый или это "
    "всплеск, который откатят.\n"
    "2) Потом по каждой монете — короткий вердикт с учётом общей картины и её уровней: не входить прямо в "
    "непробитый объёмный уровень (особенно главный/старших ТФ); ложный пробой с возвратом, пробой с закреплением, "
    "отбой — сильные аргументы; цена ходит от уровня к уровню; согласие ТФ (старшие важнее), RSI к своей средней, "
    "EMA50/100. Вход вдогонку после растянутой свечи — плохо, тогда скажи где лучше (откат к уровню/зоне или "
    "пробой хая). Если монета просто следует за BTC — скажи, что торговать её смысла не больше, чем BTC.\n"
    "Подсказки бота могут ошибаться — проверяй по свечам. Статистика бэктеста — для калибровки уверенности.\n"
    "Ответ строго в формате, по-русски, без markdown, коротко:\n"
    "ОБЩЕЕ: 2–3 предложения: что происходит на рынке и почему (с конкретикой)\n"
    "1: ВХОДИТЬ или ЖДАТЬ или ПРОПУСТИТЬ — одна строка: почему и при каком условии (цены)\n"
    "2: ... (по одной строке на каждый сигнал, в том же порядке)"
)


def analyze_pack(signals):
    """Анализ пакета: по каждому сигналу Strike — компактные строки; сверху — общая картина
    (синхронность, BTC, свежие новости) и вывод Claude; вердикт Claude по каждому сигналу.
    Возвращает {"head": [строки], "per": {idx: (text, data)}}."""
    per = {}
    jobs = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for k, s in enumerate(signals):
            if signal_src(s) == "ST" and not is_market_ticker(s.get("ticker", "")):
                jobs[k] = ex.submit(analyze_strike_signal, s.get("ticker", ""), s.get("signal", ""),
                                    str(s.get("tf", "60")))
        f_btc = ex.submit(_btc_change_lines)
        f_news = ex.submit(_fresh_news)
        for k, fut in jobs.items():
            try:
                txt, data = fut.result(timeout=120)
                if txt:
                    per[k] = (txt, data)
            except Exception as e:
                print("analyze_strike_signal error:", e)
        try:
            btc = f_btc.result(timeout=30)
        except Exception:
            btc = None
        try:
            news, fng = f_news.result(timeout=60)
        except Exception:
            news, fng = [], ""
    head = []
    st_sigs = [s for s in signals if signal_src(s) == "ST"]
    # направление «для крипты»: USDT.D инверсный (шорт USDT.D = рост крипты)
    def crypto_dir(s):
        d = 1 if s.get("signal") == "LONG" else -1 if s.get("signal") == "SHORT" else 0
        return -d if "USDT.D" in str(s.get("ticker", "")).upper() else d
    n_long = sum(1 for s in st_sigs if crypto_dir(s) == 1)
    n_short = sum(1 for s in st_sigs if crypto_dir(s) == -1)
    mk = []
    if btc:
        mk.append("BTC 1ч {:+.1f}% · 4ч {:+.1f}% · 24ч {:+.1f}%".format(btc["1h"], btc["4h"], btc["24h"]))
    if len(st_sigs) > 1:
        if n_long and n_short:
            mk.append("пакет смешанный: " + str(n_long) + " за рост / " + str(n_short) + " за падение крипты")
        else:
            mk.append("все " + str(len(st_sigs)) + " за " + ("рост" if n_long else "падение")
                      + " крипты — движение рынка, не отдельных монет")
    if mk:
        head.append("&#127760; " + " · ".join(mk))
    if news:
        m0 = re.match(r"\[([^,\]]+),\s*([^\]]+)\]\s*(.*)$", news[0])
        title = re.sub(r"\s+—.*$", "", m0.group(3) if m0 else news[0])
        src = (m0.group(2) + ", " + m0.group(1).replace(" назад", "")) if m0 else ""
        head.append("&#128240; " + html_escape(title[:140]) + ((" <i>(" + html_escape(src) + ")</i>") if src else ""))

    # один запрос к Claude на весь пакет
    order = [k for k in sorted(per)]
    if SCORE_CLAUDE_ENABLED and order:
        try:
            parts = []
            if btc:
                parts.append("BTC: цена %s, 1ч %+.2f%%, 4ч %+.2f%%, 24ч %+.2f%%" % (fmt_price(btc["price"]), btc["1h"], btc["4h"], btc["24h"]))
            parts.append("Сигналов в пакете: %d (за рост крипты %d, за падение %d; USDT.D инверсный)" % (len(st_sigs), n_long, n_short))
            if fng:
                parts.append("Индекс страха/жадности: " + str(fng))
            parts.append("Свежие новости (до %d ч):\n" % PACK_NEWS_MAX_AGE_H + ("\n".join(news) if news else "нет"))
            for n, k in enumerate(order, 1):
                parts.append("СИГНАЛ " + str(n) + ":\n" + per[k][1]["claude_ctx"])
            text, err = call_claude_opus(SCORE_PACK_SYSTEM, "\n\n".join(parts), max_tokens=SCORE_CLAUDE_MAX_TOKENS)
            if not text:
                print("pack claude error:", err)
            else:
                for line in text.splitlines():
                    ln = line.strip()
                    if ln.upper().startswith("ОБЩЕЕ"):
                        head.append("&#129302; " + html_escape(ln.split(":", 1)[-1].strip()))
                        continue
                    m = re.match(r"^(\d+)\s*[:.)]\s*(.+)$", ln)
                    if m and 1 <= int(m.group(1)) <= len(order):
                        k = order[int(m.group(1)) - 1]
                        body = m.group(2).strip()
                        up = body.upper()
                        icon = ("&#9989;" if up.startswith("ВХОД") else "&#9203;" if up.startswith("ЖДАТЬ")
                                else "&#10060;" if up.startswith("ПРОПУСТ") else "&#129302;")
                        verdict = "ВХОДИТЬ" if up.startswith("ВХОД") else "ЖДАТЬ" if up.startswith("ЖДАТЬ") else \
                            "ПРОПУСТИТЬ" if up.startswith("ПРОПУСТ") else None
                        txt, data = per[k]
                        data["verdict"] = verdict
                        per[k] = (txt + icon + " " + html_escape(body) + "\n", data)
        except Exception as e:
            print("pack claude exception:", e)
    return {"head": head, "per": per}


def fit_telegram(text, limit=4000):
    """Пакет — одно сообщение: если длинно, убираем второстепенные строки, но не режем на части."""
    if len(text) <= limit:
        return text
    out = []
    for ln in text.split("\n"):
        if ln.startswith("&#127919;") or ln.startswith("ТФ ") or "&#128721;" in ln and "&#127919;" in ln:
            continue
        out.append(ln)
    text = "\n".join(out)
    if len(text) <= limit:
        return text
    out = [ln for ln in text.split("\n") if not ln.startswith("&#9888; вдогонку")]
    text = "\n".join(out)
    return text if len(text) <= limit else text[:limit - 20] + "\n…"


def log_signal_score(ticker, sig, tf, price, data):
    try:
        with score_lock_log:
            log = load_json_file(SCORE_LOG_FILE, [])
            log.append({"ts": int(time.time() * 1000), "ticker": ticker, "signal": sig, "tf": str(tf),
                        "price": f_price(price), "prob": data.get("prob"), "features": data.get("features"),
                        "verdict": data.get("verdict"), "verdict_conf": data.get("verdict_conf"),
                        "stop": data.get("stop"), "target": data.get("target")})
            save_json_file(SCORE_LOG_FILE, log[-3000:])
    except:
        pass


def live_score_stats():
    """Как отработали реальные сигналы: по оценке формулы и по вердикту Claude."""
    log = load_json_file(SCORE_LOG_FILE, [])
    res = []
    for e in log:
        try:
            tf = _norm_interval(e["tf"])
            sym = to_bybit_symbol(e["ticker"])
            rows = score_fetch_klines(sym, tf, 1000, end_ms=e["ts"] + (SCORE_HORIZON + 5) * TF_MS[tf])
            rows = drop_unclosed([r for r in rows if r[0] >= e["ts"] - 40 * TF_MS[tf]], tf)
            idx = None
            for k, r in enumerate(rows):
                if r[0] + TF_MS[tf] <= e["ts"]:
                    idx = k
            if idx is None:
                continue
            atr = rma_atr_series(rows)[idx]
            if not atr:
                continue
            y = outcome_after(rows, idx, e["signal"], atr)
            if y is not None:
                res.append((e.get("prob") or 0.5, y, e.get("verdict")))
        except:
            continue
    if not res:
        return {"закрытых сигналов": 0}
    by_v = {}
    for _, y, v in res:
        by_v.setdefault(v or "нет вердикта", []).append(y)
    return {
        "закрытых сигналов": len(res),
        "по оценке формулы": _bucket_report([p for p, _, _ in res], [y for _, y, _ in res]),
        "по вердикту Claude": {k: {"сигналов": len(v), "отработало %": round(100.0 * sum(v) / len(v), 1)}
                               for k, v in by_v.items()},
    }


def signal_score_loop():
    """Калибровка при старте (если модели нет / старая версия / старше SCORE_RECALIBRATE_DAYS)."""
    time.sleep(90)
    while True:
        try:
            m = load_json_file(SCORE_WEIGHTS_FILE, None)
            need = True
            if m and m.get("updated") and m.get("version") == SCORE_WEIGHTS_FILE_VERSION:
                age = datetime.now(timezone.utc) - datetime.fromisoformat(m["updated"])
                need = age > timedelta(days=SCORE_RECALIBRATE_DAYS)
            if need:
                calibrate_signal_score()
            beat("signal_score")
        except:
            pass
        time.sleep(3600)


@app.route("/test_score")
def test_score():
    """Модель оценки сигналов и отчёт бэктеста. ?run=1 — пересчитать сейчас (в фоне, 5–15 минут).
    ?live=1 — как отработали реальные сигналы. ?ticker=BTCUSDT.P&signal=LONG&tf=15 — пробный анализ (с Claude)."""
    body = {}
    if request.args.get("run") == "1":
        threading.Thread(target=calibrate_signal_score, daemon=True).start()
        body["калибровка"] = "запущена, обновите страницу без ?run=1 через 10–15 минут"
    if request.args.get("ticker"):
        tick = request.args.get("ticker").split(",")
        sigs = [{"src": "ST", "ticker": t.strip(), "signal": request.args.get("signal", "LONG").upper(),
                 "tf": request.args.get("tf", "15")} for t in tick]
        res = analyze_pack(sigs)
        body["пробный анализ"] = "\n".join(res["head"]) + "\n" + "\n".join(
            sigs[k]["ticker"] + ":\n" + v[0] for k, v in sorted(res["per"].items()))
    if request.args.get("live") == "1":
        body["живые сигналы"] = live_score_stats()
    m = load_score_models()
    if m and request.args.get("tf"):
        m = dict(m, by_tf={k: v for k, v in m["by_tf"].items() if k == _norm_interval(request.args.get("tf"))})
    body["модель"] = m or {"стартовые веса": SCORE_DEFAULT_MODEL, "статус": "калибровка ещё не закончена"}
    return json.dumps(body, indent=2, ensure_ascii=False, default=str), 200, {"Content-Type": "application/json; charset=utf-8"}


signal_score_thread = threading.Thread(target=signal_score_loop, daemon=True)
signal_score_thread.start()
# Слежение за планами (отдельные сообщения по каждой монете) выключено по просьбе Дениса 15.12.2026
STRUCT_WATCH_ENABLED = False
if STRUCT_WATCH_ENABLED:
    plan_watch_thread = threading.Thread(target=plan_watch_loop, daemon=True)
    plan_watch_thread.start()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
