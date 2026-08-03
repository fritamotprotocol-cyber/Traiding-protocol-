# -*- coding: utf-8 -*-
"""
Skoll Trading — терминал алготрейдинга и бэктестов.

Стратегии:

1) SMA Crossover (+ опциональный фильтр тренда, стоп-лосс, тейк-профит).
2) "Chaos" — стратегия на основе идей Bill Williams:
   - Аллигатор (Jaw/Teeth/Lips), Фракталы, Awesome Oscillator (AO);
   - "Тройной экран" (подтверждение тренда на старшем таймфрейме);
   - риск-менеджмент: риск % депозита на сделку, стоп-лосс (фиксированный
     % или по ATR), тейк-профит, трейлинг-стоп по ATR.
3) Donchian — канал N баров (пробой максимума) + фильтр волатильности
   по ATR; риск-менеджмент как у Chaos (риск %, стоп, тейк, трейлинг).
4) Reversal — разворот из перепроданности по RSI + фильтр волатильности
   по ATR; риск-менеджмент как у Chaos. Частые сделки — большой объём
   выборки для walk-forward.

Честные расчёты:
- сигнал на закрытии бара -> исполнение по цене open следующего бара;
- старший таймфрейм использует только полностью закрытые бары;
- учитываются комиссии и проскальзывание (настраиваются в UI);
- сравнение с бенчмарком Buy & Hold + расширенные метрики (Sharpe, Sortino,
  Calmar, CAGR, длительность просадки, expectancy и т.д.);
- данные кэшируются в SQLite (klines_cache.db), повторные запуски быстрые.

ВАЖНО: это НЕ торговый бот. Ничего не покупает и не продаёт по-настоящему —
это симуляция на исторических данных Binance.
"""

import os
import hmac
import hashlib
import json
import random
import secrets
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

from flask import (Flask, render_template_string, jsonify, request,
                   session, redirect, url_for, has_request_context,
                   send_from_directory)
import requests

app = Flask(__name__)

BINANCE_KLINES_URL = "https://api.binance.com/api/v3/klines"
BINANCE_TICKER_URL = "https://api.binance.com/api/v3/ticker/24hr"
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "klines_cache.db")

TICKER_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "DOGEUSDT"]
_TICKER_CACHE = {"ts": 0.0, "data": None}


def get_ticker_snapshot(max_age=15):
    """24h-снимок по 5 парам (цена + изменение %) с кэшем на max_age сек.

    При ошибке сети возвращает последний успешный кэш, иначе пустой список —
    лента тикеров на фронте не должна ронять страницу из-за сети.
    """
    now = time.time()
    if _TICKER_CACHE["data"] is not None and now - _TICKER_CACHE["ts"] < max_age:
        return _TICKER_CACHE["data"]
    try:
        # Binance требует symbols без пробелов: ["BTCUSDT","ETHUSDT",...]
        # (json.dumps по умолчанию ставит пробел после запятой -> HTTP 400).
        resp = requests.get(BINANCE_TICKER_URL,
                            params={"symbols": json.dumps(
                                TICKER_SYMBOLS, separators=(",", ":"))},
                            timeout=10)
        resp.raise_for_status()
        rows = resp.json()
        if not isinstance(rows, list):
            raise ValueError("Binance ticker вернул не список: %r" % (rows,))
        data = [{"symbol": r["symbol"],
                 "price": float(r["lastPrice"]),
                 "change_pct": float(r["priceChangePercent"])} for r in rows]
        _TICKER_CACHE["data"] = data
        _TICKER_CACHE["ts"] = now
        return data
    except Exception:
        return _TICKER_CACHE["data"] or []

# Секретный ключ сессий: задаётся через DASH_SECRET_KEY, иначе генерируется
# один раз и сохраняется в БД (переживает перезапуски).
_SECRET_CACHE = None


def _get_or_create_secret_key():
    global _SECRET_CACHE
    if _SECRET_CACHE is not None:
        return _SECRET_CACHE
    env_secret = os.environ.get("DASH_SECRET_KEY", "").strip()
    if env_secret:
        _SECRET_CACHE = env_secret
        return _SECRET_CACHE
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_settings_schema(conn)
        row = conn.execute(
            "SELECT value FROM settings WHERE key='secret_key'").fetchone()
        if row and row[0]:
            _SECRET_CACHE = row[0]
            return _SECRET_CACHE
        key = secrets.token_hex(32)
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES (?,?)",
            ("secret_key", key))
        conn.commit()
        _SECRET_CACHE = key
        return key
    finally:
        conn.close()




# ---------------------------------------------------------------------------
# Данные: API Binance + SQLite-кэш
# ---------------------------------------------------------------------------

def interval_to_ms(interval):
    """Таймфрейм ('15m', '1h', '4h', '1d', '1w') -> миллисекунды."""
    num = int(interval[:-1])
    unit = interval[-1]
    factor = {"m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}.get(unit)
    if factor is None:
        raise ValueError("Неизвестный таймфрейм: %s" % interval)
    return num * factor


def fetch_klines_raw(symbol="BTCUSDT", interval="1h", limit=None,
                     start_time=None, end_time=None):
    """Скачивает сырые свечи с публичного API Binance (список списков)."""
    params = {"symbol": symbol, "interval": interval}
    if start_time is not None:
        params["startTime"] = int(start_time)
    if end_time is not None:
        params["endTime"] = int(end_time)
    if limit is not None and start_time is None:
        params["limit"] = int(limit)

    for attempt in range(3):
        resp = requests.get(BINANCE_KLINES_URL, params=params, timeout=15)
        if resp.status_code in (429, 418) and attempt < 2:
            time.sleep(2 * (attempt + 1))
            continue
        resp.raise_for_status()
        break
    return resp.json()


def _ensure_schema(conn):
    conn.execute(
        """CREATE TABLE IF NOT EXISTS klines (
            symbol TEXT, interval TEXT, open_time INTEGER,
            open REAL, high REAL, low REAL, close REAL, volume REAL,
            PRIMARY KEY (symbol, interval, open_time))"""
    )
    conn.commit()


def _ensure_settings_schema(conn):
    conn.execute(
        """CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY, value TEXT) """
    )
    conn.commit()


def _get_setting(key, default=None):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_settings_schema(conn)
        row = conn.execute("SELECT value FROM settings WHERE key=?", (key,))            .fetchone()
        return row[0] if row and row[0] else default
    finally:
        conn.close()


def _set_setting(key, value):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_settings_schema(conn)
        conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?,?)",
                     (key, value))
        conn.commit()
    finally:
        conn.close()


def _delete_setting(key):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_settings_schema(conn)
        conn.execute("DELETE FROM settings WHERE key=?", (key,))
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Авторизация дашборда + хранение API-ключей Binance
# ---------------------------------------------------------------------------

DASH_PASSWORD_ENV = "DASH_PASSWORD"


def _hash_password(password, salt):
    return hmac.new(salt.encode("utf-8"), password.encode("utf-8"),
                    hashlib.sha256).hexdigest()


def get_dashboard_password_hash():
    return _get_setting("dash_password_hash")


def set_dashboard_password(password):
    salt = secrets.token_hex(16)
    _set_setting("dash_password_salt", salt)
    _set_setting("dash_password_hash", _hash_password(password, salt))


def verify_dashboard_password(password):
    """Проверяет пароль: сначала DASH_PASSWORD (env), иначе сохранённый."""
    env_pass = os.environ.get(DASH_PASSWORD_ENV, "")
    if env_pass:
        return hmac.compare_digest(env_pass, password or "")
    salt = _get_setting("dash_password_salt", "")
    stored = get_dashboard_password_hash()
    if not stored or not salt:
        return False
    return hmac.compare_digest(stored, _hash_password(password or "", salt))


def is_auth_configured():
    """Авторизация считается настроенной, если задан пароль (env или в БД)."""
    if os.environ.get(DASH_PASSWORD_ENV, ""):
        return True
    return bool(get_dashboard_password_hash())


def ensure_dashboard_password():
    """Гарантирует наличие пароля: берёт DASH_PASSWORD (env) или сохранённый,
    иначе генерирует случайный и сохраняет хеш. Возвращает пароль для вывода."""
    env_pass = os.environ.get(DASH_PASSWORD_ENV, "")
    if env_pass:
        return env_pass
    stored = get_dashboard_password_hash()
    if stored:
        return None  # уже настроен — пароль не показываем
    new_pass = secrets.token_urlsafe(8)
    set_dashboard_password(new_pass)
    return new_pass


def save_api_keys(api_key, api_secret):
    _set_setting("binance_api_key", (api_key or "").strip())
    _set_setting("binance_api_secret", (api_secret or "").strip())


def get_saved_api_keys():
    return {"api_key": _get_setting("binance_api_key", ""),
            "api_secret": _get_setting("binance_api_secret", "")}


def delete_saved_api_keys():
    _delete_setting("binance_api_key")
    _delete_setting("binance_api_secret")


def mask_key(key):
    """Показывает первые 6 и последние 4 символа ключа, остальное скрыто."""
    if not key:
        return ""
    if len(key) <= 10:
        return key[:2] + "***"
    return key[:6] + "***" + key[-4:]


# ---------------------------------------------------------------------------
# Telegram-настройки (бот live_bot.py): токен, chat id, вебхук
# ---------------------------------------------------------------------------

def save_telegram_settings(token, chat_id, webhook_url=""):
    """Сохраняет Telegram-настройки в settings (klines_cache.db).

    Токен бота (@BotFather), chat id (кому слать отчёты) и опциональный
    вебхук (Discord/Slack-совместимый URL). live_bot.py использует их как
    fallback к переменным окружения LIVE_BOT_TELEGRAM_TOKEN / CHAT_ID /
    WEBHOOK_URL — так ключи можно вписать в дашборде, а не в .env.
    """
    _set_setting("telegram_bot_token", (token or "").strip())
    _set_setting("telegram_chat_id", (chat_id or "").strip())
    _set_setting("telegram_webhook_url", (webhook_url or "").strip())


def get_saved_telegram_settings():
    """Возвращает сохранённые Telegram-настройки (пустые строки, если нет)."""
    return {"token": _get_setting("telegram_bot_token", ""),
            "chat_id": _get_setting("telegram_chat_id", ""),
            "webhook_url": _get_setting("telegram_webhook_url", "")}


def delete_saved_telegram_settings():
    """Полностью удаляет сохранённые Telegram-настройки."""
    _delete_setting("telegram_bot_token")
    _delete_setting("telegram_chat_id")
    _delete_setting("telegram_webhook_url")


def telegram_test_send(token, chat_id):
    """Отправляет тестовое сообщение в Telegram (кнопка «Проверить»).

    Возвращает (ok, message). Best-effort: сетевые ошибки и ответы Telegram
    с "ok": false превращаются в понятный текст, исключения не роняют запрос.
    """
    if not token or not chat_id:
        return False, "Укажите и токен бота, и chat id"
    try:
        resp = requests.post(
            "https://api.telegram.org/bot%s/sendMessage" % token,
            json={"chat_id": chat_id,
                  "text": "✅ Skoll Trading: Telegram подключён! Отчёты и "
                           "управление ботом будут приходить в этот чат."},
            timeout=10)
        data = resp.json()
        if resp.status_code == 200 and data.get("ok"):
            return True, "Тестовое сообщение отправлено в Telegram"
        return False, "Telegram ответил ошибкой: %s" % str(data)[:200]
    except Exception as e:
        return False, "Не удалось отправить: %s" % e


# ---------------------------------------------------------------------------
# Журнал безопасности (audit): вход/выход, ошибки пароля, ключи Binance
# ---------------------------------------------------------------------------

AUDIT_LIMIT = 50  # сколько последних событий отдаём в дашборд
MAX_LOGIN_ATTEMPTS = 5  # защита от перебора пароля
LOGIN_LOCK_WINDOW_SEC = 300  # окно блокировки: 5 минут


def _ensure_audit_schema(conn):
    conn.execute(
        """CREATE TABLE IF NOT EXISTS audit (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT NOT NULL,
            event TEXT NOT NULL,
            detail TEXT,
            ip TEXT) """
    )
    conn.commit()


def audit_log(event, detail="", ip=""):
    """Пишет событие безопасности в журнал. Ошибки не роняют запрос."""
    try:
        conn = sqlite3.connect(DB_PATH)
        try:
            _ensure_audit_schema(conn)
            conn.execute(
                "INSERT INTO audit (ts, event, detail, ip) VALUES (?,?,?,?)",
                (datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                 event, detail, ip))
            conn.commit()
        finally:
            conn.close()
    except Exception:
        pass  # аудит не должен ломать основной запрос


def audit_list(limit=AUDIT_LIMIT):
    """Последние события журнала (свежие сверху)."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_audit_schema(conn)
        rows = conn.execute(
            "SELECT ts, event, detail, ip FROM audit ORDER BY id DESC LIMIT ?",
            (int(limit),)).fetchall()
        return [{"ts": r[0], "event": r[1], "detail": r[2] or "",
                 "ip": r[3] or ""} for r in rows]
    finally:
        conn.close()


def recent_failed_logins(ip, window_sec=LOGIN_LOCK_WINDOW_SEC):
    """Сколько неудачных входов с этого IP за последние window_sec секунд.

    Считается по событиям 'login_failed' в журнале безопасности (audit).
    Используется защитой от перебора пароля в /api/login.
    """
    if not ip:
        return 0
    cutoff = (datetime.now(timezone.utc) -
              timedelta(seconds=window_sec)).strftime("%Y-%m-%d %H:%M:%S")
    try:
        conn = sqlite3.connect(DB_PATH)
        try:
            _ensure_audit_schema(conn)
            row = conn.execute(
                "SELECT COUNT(*) FROM audit WHERE event='login_failed' "
                "AND ip=? AND ts>=?", (ip, cutoff)).fetchone()
            return int(row[0]) if row else 0
        finally:
            conn.close()
    except Exception:
        return 0


def _clear_failed_logins(ip):
    """Сбрасывает счётчик неудачных входов после успешного входа."""
    if not ip:
        return
    try:
        conn = sqlite3.connect(DB_PATH)
        try:
            _ensure_audit_schema(conn)
            conn.execute(
                "DELETE FROM audit WHERE event='login_failed' AND ip=?",
                (ip,))
            conn.commit()
        finally:
            conn.close()
    except Exception:
        pass


def client_ip():
    """IP клиента: X-Forwarded-For (если есть) либо REMOTE_ADDR."""
    fwd = request.headers.get("X-Forwarded-For", "")
    if fwd:
        return fwd.split(",")[0].strip()
    return request.remote_addr or ""


# Роуты, не требующие авторизации
AUTH_EXEMPT = {"login", "auth_status", "static", "api_ticker",
               "serve_manifest", "serve_sw"}


@app.before_request
def _require_auth():
    if request.endpoint in AUTH_EXEMPT:
        return None
    if request.path.startswith("/static/"):
        return None
    if request.path == "/":
        return None  # страница-оболочка; данные — только через /api/* (защищены)
    if not session.get("authed"):
        if request.path.startswith("/api/"):
            return jsonify({"error": "Требуется авторизация"}), 401
        return redirect(url_for("index"))
    return None


def _store_rows(conn, symbol, interval, raw_rows):
    rows = []
    for row in raw_rows:
        rows.append((symbol, interval, int(row[0]), float(row[1]), float(row[2]),
                     float(row[3]), float(row[4]), float(row[5])))
    conn.executemany(
        "INSERT OR REPLACE INTO klines VALUES (?,?,?,?,?,?,?,?)", rows)
    conn.commit()


def _query(conn, symbol, interval, limit=None, start_time=None, end_time=None):
    if start_time is not None and end_time is not None:
        cur = conn.execute(
            "SELECT * FROM klines WHERE symbol=? AND interval=? AND open_time>=? AND open_time<=? ORDER BY open_time",
            (symbol, interval, int(start_time), int(end_time)))
    else:
        cur = conn.execute(
            "SELECT * FROM klines WHERE symbol=? AND interval=? ORDER BY open_time DESC LIMIT ?",
            (symbol, interval, int(limit)))
        rows = cur.fetchall()
        rows.reverse()
        return rows
    return cur.fetchall()


def _rows_to_candles(rows):
    return [{"time": r[2], "open": r[3], "high": r[4], "low": r[5],
             "close": r[6], "volume": r[7]} for r in rows]


def get_klines_cached(symbol="BTCUSDT", interval="1h", limit=500,
                      start_time=None, end_time=None):
    """Возвращает свечи, беря их из кэша и дозагружая с API при необходимости."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_schema(conn)
        if start_time is not None and end_time is not None:
            raw = fetch_klines_raw(symbol, interval,
                                   start_time=start_time, end_time=end_time)
            _store_rows(conn, symbol, interval, raw)
            rows = _query(conn, symbol, interval,
                          start_time=start_time, end_time=end_time)
            return _rows_to_candles(rows)
        # Режим «последние N свечей»: всегда проверяем новые бары, потом
        # отдаём последние N из кэша.
        raw = fetch_klines_raw(symbol, interval, limit=limit)
        _store_rows(conn, symbol, interval, raw)
        rows = _query(conn, symbol, interval, limit=limit)
        return _rows_to_candles(rows)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Базовые индикаторы
# ---------------------------------------------------------------------------

def sma(values, period):
    """Простая скользящая средняя."""
    result = [None] * len(values)
    running_sum = 0.0
    for i, v in enumerate(values):
        running_sum += v
        if i >= period:
            running_sum -= values[i - period]
        if i >= period - 1:
            result[i] = running_sum / period
    return result


def smma(values, period):
    """Сглаженная скользящая средняя (как в классическом RSI / Аллигаторе)."""
    result = [None] * len(values)
    if len(values) < period:
        return result
    first_sma = sum(values[:period]) / period
    result[period - 1] = first_sma
    prev = first_sma
    for i in range(period, len(values)):
        current = (prev * (period - 1) + values[i]) / period
        result[i] = current
        prev = current
    return result


def shift_forward(values, shift):
    """Сдвигает линию вперёд на `shift` баров (как линии Аллигатора)."""
    n = len(values)
    result = [None] * n
    for i in range(n):
        src = i - shift
        if src >= 0:
            result[i] = values[src]
    return result


def compute_alligator(closes, jaw_period=13, jaw_shift=8,
                      teeth_period=8, teeth_shift=5,
                      lips_period=5, lips_shift=3):
    jaw = shift_forward(smma(closes, jaw_period), jaw_shift)
    teeth = shift_forward(smma(closes, teeth_period), teeth_shift)
    lips = shift_forward(smma(closes, lips_period), lips_shift)
    return jaw, teeth, lips


def compute_fractals(candles):
    """Фракталы Bill Williams: экстремум среди 5 баров, подтверждение через 2 бара."""
    n = len(candles)
    fractal_high = [None] * n
    fractal_low = [None] * n
    for i in range(2, n - 2):
        h = candles[i]["high"]
        if (h > candles[i - 2]["high"] and h > candles[i - 1]["high"]
                and h > candles[i + 1]["high"] and h > candles[i + 2]["high"]):
            fractal_high[i + 2] = h
        l = candles[i]["low"]
        if (l < candles[i - 2]["low"] and l < candles[i - 1]["low"]
                and l < candles[i + 1]["low"] and l < candles[i + 2]["low"]):
            fractal_low[i + 2] = l
    return fractal_high, fractal_low


def compute_ao(candles, fast=5, slow=34):
    """Awesome Oscillator: SMA(5) - SMA(34) от медианной цены свечи."""
    median_prices = [(c["high"] + c["low"]) / 2 for c in candles]
    fast_sma = sma(median_prices, fast)
    slow_sma = sma(median_prices, slow)
    ao = [None] * len(candles)
    for i in range(len(candles)):
        if fast_sma[i] is not None and slow_sma[i] is not None:
            ao[i] = fast_sma[i] - slow_sma[i]
    return ao


def compute_atr(candles, period=14):
    """Average True Range (сглаживание Уайлдера)."""
    n = len(candles)
    if n == 0:
        return []
    trs = [0.0] * n
    for i in range(n):
        high, low = candles[i]["high"], candles[i]["low"]
        if i == 0:
            trs[i] = high - low
        else:
            prev_close = candles[i - 1]["close"]
            trs[i] = max(high - low, abs(high - prev_close), abs(low - prev_close))
    result = [None] * n
    if n < period:
        return result
    first = sum(trs[:period]) / period
    result[period - 1] = first
    prev = first
    for i in range(period, n):
        cur = (prev * (period - 1) + trs[i]) / period
        result[i] = cur
        prev = cur
    return result


def compute_higher_tf_trend(higher_candles, trend_sma_period=20):
    """Тренд на старшем таймфрейме: цена выше/ниже длинной SMA."""
    closes = [c["close"] for c in higher_candles]
    trend_ma = sma(closes, trend_sma_period)
    result = []
    for i, c in enumerate(higher_candles):
        if trend_ma[i] is None:
            result.append((c["time"], None))
        else:
            result.append((c["time"], c["close"] > trend_ma[i]))
    return result


def map_higher_trend_to_candles(candles, higher_trend, interval_ms):
    """Сопоставляет каждой свече тренд со старшего ТФ (только закрытые бары)."""
    result = [None] * len(candles)
    j = -1
    for i, c in enumerate(candles):
        while j + 1 < len(higher_trend) and higher_trend[j + 1][0] + interval_ms <= c["time"]:
            j += 1
        if j >= 0:
            result[i] = higher_trend[j][1]
    return result


# ---------------------------------------------------------------------------
# Общие помощники для сделок
# ---------------------------------------------------------------------------

def _open_trade(trades, candle, exec_price, qty):
    trades.append({"time": candle["time"], "type": "BUY",
                   "price": round(exec_price, 2), "qty": round(qty, 8)})


def _close_trade(trades, candle, type_str, reason, units, entry_price,
                 exec_price, fee_pct):
    proceeds = units * exec_price * (1 - fee_pct / 100.0)
    pnl = proceeds - units * entry_price
    pnl_pct = (exec_price / entry_price - 1) * 100 if entry_price else 0.0
    trades.append({"time": candle["time"], "type": type_str,
                   "price": round(exec_price, 2), "qty": round(units, 8),
                   "pnl": round(pnl, 2), "pnl_pct": round(pnl_pct, 2),
                   "reason": reason})
    return proceeds


# ---------------------------------------------------------------------------
# Стратегия 1: SMA Crossover
# ---------------------------------------------------------------------------

def run_backtest_sma(candles, fast_period=10, slow_period=30,
                     starting_balance=1000.0, trend_period=0,
                     stop_loss_pct=0.0, take_profit_pct=0.0,
                     fee_pct=0.1, slippage_pct=0.05, interval_ms=3600000):
    """SMA-кроссовер: сигнал на закрытии бара -> вход на open следующего.

    Учитывает комиссии, проскальзывание, стоп-лосс и тейк-профит.
    """
    closes = [c["close"] for c in candles]
    if not closes:
        return build_result([], [], candles, starting_balance, starting_balance, interval_ms)

    fast_ma = sma(closes, fast_period)
    slow_ma = sma(closes, slow_period)
    trend_ma = sma(closes, trend_period) if trend_period and trend_period > 0 else [None] * len(closes)

    cash = starting_balance
    units = 0.0
    entry_price = None
    stop_price = None
    tp_price = None
    pending_buy = False
    pending_sell = False
    trades = []
    equity_curve = []
    prev_diff = None

    for i, candle in enumerate(candles):
        price = candle["close"]
        open_price = candle["open"]
        low = candle["low"]
        high = candle["high"]

        # Исполнение отложенных приказов по open текущего бара
        if pending_buy and units == 0 and cash > 0:
            exec_price = open_price * (1 + slippage_pct / 100.0)
            unit_cost = exec_price * (1 + fee_pct / 100.0)
            units = cash / unit_cost
            entry_price = exec_price
            cash = 0.0
            if stop_loss_pct and stop_loss_pct > 0:
                stop_price = exec_price * (1 - stop_loss_pct / 100.0)
            if take_profit_pct and take_profit_pct > 0:
                tp_price = exec_price * (1 + take_profit_pct / 100.0)
            _open_trade(trades, candle, exec_price, units)
            pending_buy = False

        if pending_sell and units > 0:
            exec_price = open_price * (1 - slippage_pct / 100.0)
            cash = _close_trade(trades, candle, "SELL (сигнал)", "signal",
                                units, entry_price, exec_price, fee_pct)
            units = 0.0
            entry_price = None
            stop_price = None
            tp_price = None
            pending_sell = False

        current_equity = cash + units * price
        equity_curve.append({"time": candle["time"], "equity": round(current_equity, 2)})

        # Стоп-лосс / тейк-профит (внутри бара)
        if units > 0:
            if stop_price is not None and low <= stop_price:
                exec_price = stop_price * (1 - slippage_pct / 100.0)
                cash = _close_trade(trades, candle, "SELL (стоп-лосс)", "stop",
                                    units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
            elif tp_price is not None and high >= tp_price:
                exec_price = tp_price * (1 - slippage_pct / 100.0)
                cash = _close_trade(trades, candle, "SELL (тейк-профит)", "tp",
                                    units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None

        # Сигналы кроссовера на закрытии бара
        if fast_ma[i] is None or slow_ma[i] is None:
            continue

        diff = fast_ma[i] - slow_ma[i]
        trend_ok = True
        if trend_period and trend_period > 0:
            trend_ok = trend_ma[i] is not None and price > trend_ma[i]

        if prev_diff is not None:
            if prev_diff <= 0 and diff > 0 and units == 0 and trend_ok:
                pending_buy = True
            elif prev_diff >= 0 and diff < 0 and units > 0:
                pending_sell = True
        prev_diff = diff

    # Закрываем открытую позицию в конце периода
    if units > 0:
        exec_price = closes[-1] * (1 - slippage_pct / 100.0)
        cash = _close_trade(trades, candles[-1], "SELL (закрытие в конце периода)",
                            "end", units, entry_price, exec_price, fee_pct)
        units = 0.0

    return build_result(trades, equity_curve, candles, starting_balance, cash, interval_ms)


# ---------------------------------------------------------------------------
# Стратегия 2: Chaos (Аллигатор + Фракталы + AO + Тройной экран)
# ---------------------------------------------------------------------------

def run_backtest_chaos(candles, starting_balance=1000.0, risk_pct=2.0,
                       stop_loss_pct=3.0, higher_trend=None,
                       take_profit_pct=0.0, stop_mode="pct",
                       atr_period=14, atr_mult=3.0, trail_mult=0.0,
                       mouth_min_pct=0.0, exit_line="lips",
                       fee_pct=0.1, slippage_pct=0.05, interval_ms=3600000):
    """
    Вход: Аллигатор бычий (Lips > Teeth > Jaw), пасть раскрыта минимум на
    mouth_min_pct% от цены (фильтр "спящего Аллигатора" — без него сигналы
    появляются и во флэте, где Аллигатор формально выстроен по порядку, но
    линии почти не разошлись), AO > 0, пробой фрактала вверх, старший ТФ
    (если включён) тоже бычий.

    Управление капиталом:
    - риск risk_pct% от кэша на сделку;
    - стоп-лосс: фиксированный % или по ATR (stop_mode='atr');
    - тейк-профит (take_profit_pct);
    - трейлинг-стоп по ATR (trail_mult x ATR), стоп подтягивается вверх.

    Выход по сигналу: цена закрылась ниже линии exit_line ('lips' — быстрая
    линия, больше сделок, чувствительна к шуму; 'teeth' — средняя линия,
    даёт сделке больше свободы, меньше преждевременных выходов на откате).

    Все сигналы (вход и сигнальный выход) исполняются на open СЛЕДУЮЩЕГО
    бара — без подглядывания в будущее. Стоп-лосс и тейк-профит исполняются
    внутри текущего бара по факту касания уровня (low/high), это стандартное
    и честное допущение для внутрибарового риск-менеджмента.
    """
    closes = [c["close"] for c in candles]
    if not closes:
        return build_result([], [], candles, starting_balance, starting_balance, interval_ms)

    jaw, teeth, lips = compute_alligator(closes)
    fractal_high, _ = compute_fractals(candles)
    ao = compute_ao(candles)
    atr = compute_atr(candles, atr_period)
    exit_ref_line = teeth if exit_line == "teeth" else lips

    cash = starting_balance
    units = 0.0
    entry_price = None
    stop_price = None
    tp_price = None
    last_fractal_level = None
    pending_buy = False
    pending_sell = False
    trades = []
    equity_curve = []

    for i, candle in enumerate(candles):
        price = candle["close"]
        open_price = candle["open"]
        low = candle["low"]
        high = candle["high"]

        # Исполнение отложенного входа по open текущего бара
        if pending_buy and units == 0 and cash > 0:
            exec_price = open_price * (1 + slippage_pct / 100.0)
            if stop_mode == "atr" and atr[i] is not None:
                stop_distance_pct = (atr_mult * atr[i]) / exec_price * 100.0
                stop_price = exec_price - atr_mult * atr[i]
            else:
                stop_distance_pct = stop_loss_pct
                stop_price = exec_price * (1 - stop_loss_pct / 100.0)
            risk_amount = cash * (risk_pct / 100.0)
            if stop_distance_pct > 0:
                desired_position_value = risk_amount / (stop_distance_pct / 100.0)
            else:
                desired_position_value = cash
            position_value = min(desired_position_value, cash)
            if position_value > 0:
                unit_cost = exec_price * (1 + fee_pct / 100.0)
                units = position_value / unit_cost
                entry_price = exec_price
                cash -= position_value
                if take_profit_pct and take_profit_pct > 0:
                    tp_price = exec_price * (1 + take_profit_pct / 100.0)
                _open_trade(trades, candle, exec_price, units)
            pending_buy = False

        # Исполнение отложенного сигнального выхода по open текущего бара
        # (раньше выход исполнялся мгновенно по close бара сигнала — это
        # было единственное исполнение без задержки во всей стратегии и
        # делало бэктест немного оптимистичнее реальной торговли).
        if pending_sell and units > 0:
            exec_price = open_price * (1 - slippage_pct / 100.0)
            cash += _close_trade(trades, candle, "SELL (сигнал)", "signal",
                                 units, entry_price, exec_price, fee_pct)
            units = 0.0
            entry_price = None
            stop_price = None
            tp_price = None
            pending_sell = False

        current_equity = cash + units * price
        equity_curve.append({"time": candle["time"], "equity": round(current_equity, 2)})

        if units > 0:
            # Трейлинг-стоп: подтягиваем стоп вверх по мере роста цены
            if trail_mult and trail_mult > 0 and atr[i] is not None:
                trail_price = price - trail_mult * atr[i]
                if stop_price is None or trail_price > stop_price:
                    stop_price = trail_price

            if stop_price is not None and low <= stop_price:
                exec_price = stop_price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (стоп-лосс)", "stop",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
                pending_sell = False
                continue

            if tp_price is not None and high >= tp_price:
                exec_price = tp_price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (тейк-профит)", "tp",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
                pending_sell = False
                continue

            # Сигнал на закрытии бара: закрытие ниже опорной линии ->
            # исполнение на open следующего бара (см. выше).
            if exit_ref_line[i] is not None and price < exit_ref_line[i]:
                pending_sell = True
            continue

        # Обновляем последний известный уровень фрактала (для пробоя)
        if fractal_high[i] is not None:
            last_fractal_level = fractal_high[i]

        if jaw[i] is None or teeth[i] is None or lips[i] is None or ao[i] is None:
            continue
        if last_fractal_level is None:
            continue

        alligator_bullish = lips[i] > teeth[i] > jaw[i]
        # Фильтр "спящего Аллигатора": требуем, чтобы пасть (расстояние
        # Lips-Jaw относительно цены) была раскрыта минимум на mouth_min_pct%.
        # При mouth_min_pct=0 фильтр выключен (поведение как раньше).
        mouth_ok = True
        if mouth_min_pct and mouth_min_pct > 0 and price > 0:
            mouth_width_pct = (lips[i] - jaw[i]) / price * 100.0
            mouth_ok = mouth_width_pct >= mouth_min_pct
        momentum_ok = ao[i] > 0
        breakout = price > last_fractal_level

        higher_tf_ok = True
        if higher_trend is not None:
            higher_tf_ok = higher_trend[i] is True

        if alligator_bullish and mouth_ok and momentum_ok and breakout and higher_tf_ok:
            pending_buy = True

    # Закрываем открытую позицию в конце периода
    if units > 0:
        exec_price = closes[-1] * (1 - slippage_pct / 100.0)
        cash += _close_trade(trades, candles[-1], "SELL (закрытие в конце периода)",
                             "end", units, entry_price, exec_price, fee_pct)
        units = 0.0

    return build_result(trades, equity_curve, candles, starting_balance, cash, interval_ms)


# ---------------------------------------------------------------------------
# Стратегия 3: Donchian (канал + фильтр волатильности)
# ---------------------------------------------------------------------------

def compute_donchian(candles, period=20):
    """Канал Дончиана: верх/низ = экстремумы предыдущих `period` баров.
    Для бара i используется окно [i-period, i-1] — полностью закрытые бары,
    без заглядывания в будущее."""
    n = len(candles)
    upper = [None] * n
    lower = [None] * n
    middle = [None] * n
    for i in range(n):
        if i < period:
            continue
        window = candles[i - period:i]
        hi = max(c["high"] for c in window)
        lo = min(c["low"] for c in window)
        upper[i] = hi
        lower[i] = lo
        middle[i] = (hi + lo) / 2.0
    return upper, lower, middle


def run_backtest_donchian(candles, starting_balance=1000.0, donchian_period=20,
                          risk_pct=2.0, stop_loss_pct=3.0, take_profit_pct=0.0,
                          stop_mode="pct", atr_period=14, atr_mult=3.0,
                          trail_mult=0.0, atr_filter_period=20,
                          atr_filter_mult=0.0, fee_pct=0.1, slippage_pct=0.05,
                          interval_ms=3600000):
    """Канал Дончиана + фильтр волатильности.

    Вход: закрытие выше максимума последних `donchian_period` баров
    (пробой канала) при расширяющейся волатильности: ATR выше
    atr_filter_mult * среднего ATR за atr_filter_period баров.
    Выход: закрытие ниже минимума канала, стоп-лосс, тейк-профит
    или трейлинг-стоп по ATR. Риск-менеджмент как у Chaos.
    Сигналы исполняются на open следующего бара.
    """
    closes = [c["close"] for c in candles]
    if not closes:
        return build_result([], [], candles, starting_balance, starting_balance, interval_ms)

    upper, lower, _ = compute_donchian(candles, donchian_period)
    atr = compute_atr(candles, atr_period)

    # Фильтр волатильности: средний ATR за предыдущие atr_filter_period баров
    atr_filter = [None] * len(candles)
    if atr_filter_mult and atr_filter_mult > 0:
        for i in range(len(candles)):
            if i < atr_filter_period:
                continue
            window = atr[i - atr_filter_period:i]
            if any(v is None for v in window):
                continue
            atr_filter[i] = sum(window) / atr_filter_period

    cash = starting_balance
    units = 0.0
    entry_price = None
    stop_price = None
    tp_price = None
    pending_buy = False
    trades = []
    equity_curve = []

    for i, candle in enumerate(candles):
        price = candle["close"]
        open_price = candle["open"]
        low = candle["low"]
        high = candle["high"]

        # Исполнение отложенного входа по open текущего бара
        if pending_buy and units == 0 and cash > 0:
            exec_price = open_price * (1 + slippage_pct / 100.0)
            if stop_mode == "atr" and atr[i] is not None:
                stop_distance_pct = (atr_mult * atr[i]) / exec_price * 100.0
                stop_price = exec_price - atr_mult * atr[i]
            else:
                stop_distance_pct = stop_loss_pct
                stop_price = exec_price * (1 - stop_loss_pct / 100.0)
            risk_amount = cash * (risk_pct / 100.0)
            if stop_distance_pct > 0:
                desired_position_value = risk_amount / (stop_distance_pct / 100.0)
            else:
                desired_position_value = cash
            position_value = min(desired_position_value, cash)
            if position_value > 0:
                unit_cost = exec_price * (1 + fee_pct / 100.0)
                units = position_value / unit_cost
                entry_price = exec_price
                cash -= position_value
                if take_profit_pct and take_profit_pct > 0:
                    tp_price = exec_price * (1 + take_profit_pct / 100.0)
                _open_trade(trades, candle, exec_price, units)
            pending_buy = False

        current_equity = cash + units * price
        equity_curve.append({"time": candle["time"], "equity": round(current_equity, 2)})

        if units > 0:
            # Трейлинг-стоп по ATR: подтягиваем стоп вверх по мере роста цены
            if trail_mult and trail_mult > 0 and atr[i] is not None:
                trail_price = price - trail_mult * atr[i]
                if stop_price is None or trail_price > stop_price:
                    stop_price = trail_price

            if stop_price is not None and low <= stop_price:
                exec_price = stop_price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (стоп-лосс)", "stop",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
                continue

            if tp_price is not None and high >= tp_price:
                exec_price = tp_price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (тейк-профит)", "tp",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
                continue

            # Выход по сигналу: закрытие ниже минимума канала
            if lower[i] is not None and price < lower[i]:
                exec_price = price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (сигнал)", "signal",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
            continue

        # Пробой канала вверх при расширяющейся волатильности
        if upper[i] is None or price <= upper[i]:
            continue
        if atr_filter_mult and atr_filter_mult > 0:
            if atr[i] is None or atr_filter[i] is None:
                continue
            if atr[i] <= atr_filter_mult * atr_filter[i]:
                continue
        pending_buy = True

    # Закрываем открытую позицию в конце периода
    if units > 0:
        exec_price = closes[-1] * (1 - slippage_pct / 100.0)
        cash += _close_trade(trades, candles[-1], "SELL (закрытие в конце периода)",
                             "end", units, entry_price, exec_price, fee_pct)
        units = 0.0

    return build_result(trades, equity_curve, candles, starting_balance, cash, interval_ms)


def compute_rsi(closes, period=14):
    """RSI Уайлдера (0..100)."""
    n = len(closes)
    result = [None] * n
    if n < period + 1:
        return result
    gains = 0.0
    losses = 0.0
    for i in range(1, period + 1):
        delta = closes[i] - closes[i - 1]
        if delta > 0:
            gains += delta
        else:
            losses -= delta
    avg_gain = gains / period
    avg_loss = losses / period
    if avg_loss == 0:
        result[period] = 100.0
    else:
        rs = avg_gain / avg_loss
        result[period] = 100.0 - 100.0 / (1.0 + rs)
    for i in range(period + 1, n):
        delta = closes[i] - closes[i - 1]
        gain = max(delta, 0.0)
        loss = max(-delta, 0.0)
        avg_gain = (avg_gain * (period - 1) + gain) / period
        avg_loss = (avg_loss * (period - 1) + loss) / period
        if avg_loss == 0:
            result[i] = 100.0
        else:
            rs = avg_gain / avg_loss
            result[i] = 100.0 - 100.0 / (1.0 + rs)
    return result


def compute_ema(closes, period=50):
    """Экспоненциальная скользящая средняя. Первые period-1 значений None
    (как у RSI/ATR), дальше рекурсия: первый EMA = SMA первых period значений."""
    n = len(closes)
    result = [None] * n
    if n < period or period < 1:
        return result
    seed = sum(closes[:period]) / period
    result[period - 1] = seed
    k = 2.0 / (period + 1)
    for i in range(period, n):
        result[i] = closes[i] * k + result[i - 1] * (1 - k)
    return result


def compute_adx(candles, period=14):
    """Average Directional Index (Уайлдер) + направленные индикаторы DI+/DI-.

    Возвращает (adx, plus_di, minus_di) — списки длиной len(candles)
    с None до разогрева (DI — с бара period, ADX — с бара ~2*period-1).
    ADX измеряет силу тренда без направления; направление даёт пара DI:
    DI- > DI+ при ADX выше порога = устойчивый даунтренд.
    """
    n = len(candles)
    adx = [None] * n
    plus_di = [None] * n
    minus_di = [None] * n
    if n < period * 2:
        return adx, plus_di, minus_di

    trs = [0.0] * n
    pdm = [0.0] * n
    mdm = [0.0] * n
    trs[0] = candles[0]["high"] - candles[0]["low"]
    for i in range(1, n):
        high, low = candles[i]["high"], candles[i]["low"]
        prev_close = candles[i - 1]["close"]
        prev_high = candles[i - 1]["high"]
        prev_low = candles[i - 1]["low"]
        trs[i] = max(high - low, abs(high - prev_close), abs(low - prev_close))
        up_move = high - prev_high
        down_move = prev_low - low
        pdm[i] = up_move if (up_move > down_move and up_move > 0) else 0.0
        mdm[i] = down_move if (down_move > up_move and down_move > 0) else 0.0

    # Сглаживание Уайлдера
    atr = [None] * n
    pdi_raw = [None] * n
    mdi_raw = [None] * n
    atr[period] = sum(trs[1:period + 1]) / period
    pdi_raw[period] = sum(pdm[1:period + 1]) / period
    mdi_raw[period] = sum(mdm[1:period + 1]) / period
    for i in range(period + 1, n):
        atr[i] = (atr[i - 1] * (period - 1) + trs[i]) / period
        pdi_raw[i] = (pdi_raw[i - 1] * (period - 1) + pdm[i]) / period
        mdi_raw[i] = (mdi_raw[i - 1] * (period - 1) + mdm[i]) / period

    for i in range(period, n):
        if atr[i] is None or atr[i] <= 0:
            continue
        plus_di[i] = 100.0 * pdi_raw[i] / atr[i]
        minus_di[i] = 100.0 * mdi_raw[i] / atr[i]

    dx = [None] * n
    for i in range(period, n):
        s = plus_di[i] + minus_di[i]
        if s is None or s <= 0 or plus_di[i] is None:
            continue
        dx[i] = 100.0 * abs(plus_di[i] - minus_di[i]) / s

    valid = [i for i in range(n) if dx[i] is not None]
    if len(valid) >= period:
        start = valid[0]
        adx[start + period - 1] = sum(dx[start:start + period]) / period
        for i in range(start + period, n):
            if dx[i] is None:
                continue
            adx[i] = (adx[i - 1] * (period - 1) + dx[i]) / period
    return adx, plus_di, minus_di


def run_backtest_reversal(candles, starting_balance=1000.0, rsi_period=14,
                          oversold=30.0, exit_rsi=70.0, risk_pct=2.0,
                          stop_loss_pct=3.0, take_profit_pct=0.0,
                          stop_mode="pct", atr_period=14, atr_mult=3.0,
                          trail_mult=0.0, vol_filter_period=20,
                          vol_filter_mult=0.0, trend_ema_period=0,
                          trend_rsi_period=0, regime_mode="off",
                          regime_adx_period=14, regime_adx_threshold=25.0,
                          regime_ema_period=200, regime_ema_lookback=20,
                          fee_pct=0.1, slippage_pct=0.05,
                          interval_ms=3600000):
    """Реверсивная стратегия на RSI + фильтр волатильности.

    Вход: RSI опустился ниже oversold и вернулся обратно вверх (разворот
    из перепроданности) при расширяющейся волатильности: ATR выше
    vol_filter_mult * среднего ATR за vol_filter_period баров.
    Тренд-фильтр (trend_ema_period > 0): вход только если EMA этого
    периода растёт (наклон >= 0) — не входим, пока тренд направлен вниз,
    но торгуем боковики и отскоки, где EMA уже развернулась вверх.
    Тренд-фильтр RSI (trend_rsi_period > 0): не входим, пока RSI этого
    периода ниже 40 — устойчивый даунтренд. Мягче EMA-фильтров: в боковике
    RSI(50) колеблется выше 40, и отскоки проходят.
    Режимный фильтр (regime_mode): распознаёт тренд vs боковик.
      regime_mode="adx": не входим, пока ADX(regime_adx_period) выше
      regime_adx_threshold И DI- > DI+ (устойчивый даунтренд). В боковике
      ADX низкий — входы проходят. Отсекает именно тренды, а не отскоки.
      regime_mode="ema": не входим, пока EMA(regime_ema_period) за
      regime_ema_lookback баров падает (наклон < 0) — медленный фильтр,
      в боковике EMA200 почти горизонтальна, входы проходят.
    Выход: RSI выше exit_rsi (отскок завершён), стоп-лосс, тейк-профит
    или трейлинг-стоп по ATR. Риск-менеджмент как у Chaos.
    Сигналы исполняются на open следующего бара.
    """
    closes = [c["close"] for c in candles]
    if not closes:
        return build_result([], [], candles, starting_balance, starting_balance, interval_ms)

    rsi = compute_rsi(closes, rsi_period)
    atr = compute_atr(candles, atr_period)
    ema = compute_ema(closes, trend_ema_period) if trend_ema_period and trend_ema_period > 0 else None
    rsi_trend = compute_rsi(closes, trend_rsi_period) if trend_rsi_period and trend_rsi_period > 0 else None

    # Режимный фильтр: ADX+DI или наклон EMA
    regime_adx = regime_di_plus = regime_di_minus = None
    regime_ema = None
    if regime_mode == "adx":
        regime_adx, regime_di_plus, regime_di_minus = compute_adx(candles, regime_adx_period)
    elif regime_mode == "ema":
        regime_ema = compute_ema(closes, regime_ema_period)

    # Фильтр волатильности: средний ATR за предыдущие vol_filter_period баров
    atr_filter = [None] * len(candles)
    if vol_filter_mult and vol_filter_mult > 0:
        for i in range(len(candles)):
            if i < vol_filter_period:
                continue
            window = atr[i - vol_filter_period:i]
            if any(v is None for v in window):
                continue
            atr_filter[i] = sum(window) / vol_filter_period

    cash = starting_balance
    units = 0.0
    entry_price = None
    stop_price = None
    tp_price = None
    pending_buy = False
    trades = []
    equity_curve = []

    for i, candle in enumerate(candles):
        price = candle["close"]
        open_price = candle["open"]
        low = candle["low"]
        high = candle["high"]

        # Исполнение отложенного входа по open текущего бара
        if pending_buy and units == 0 and cash > 0:
            exec_price = open_price * (1 + slippage_pct / 100.0)
            if stop_mode == "atr" and atr[i] is not None:
                stop_distance_pct = (atr_mult * atr[i]) / exec_price * 100.0
                stop_price = exec_price - atr_mult * atr[i]
            else:
                stop_distance_pct = stop_loss_pct
                stop_price = exec_price * (1 - stop_loss_pct / 100.0)
            risk_amount = cash * (risk_pct / 100.0)
            if stop_distance_pct > 0:
                desired_position_value = risk_amount / (stop_distance_pct / 100.0)
            else:
                desired_position_value = cash
            position_value = min(desired_position_value, cash)
            if position_value > 0:
                unit_cost = exec_price * (1 + fee_pct / 100.0)
                units = position_value / unit_cost
                entry_price = exec_price
                cash -= position_value
                if take_profit_pct and take_profit_pct > 0:
                    tp_price = exec_price * (1 + take_profit_pct / 100.0)
                _open_trade(trades, candle, exec_price, units)
            pending_buy = False

        current_equity = cash + units * price
        equity_curve.append({"time": candle["time"], "equity": round(current_equity, 2)})

        if units > 0:
            # Трейлинг-стоп по ATR: подтягиваем стоп вверх
            if trail_mult and trail_mult > 0 and atr[i] is not None:
                trail_price = price - trail_mult * atr[i]
                if stop_price is None or trail_price > stop_price:
                    stop_price = trail_price

            if stop_price is not None and low <= stop_price:
                exec_price = stop_price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (стоп-лосс)", "stop",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
                continue

            if tp_price is not None and high >= tp_price:
                exec_price = tp_price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (тейк-профит)", "tp",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
                continue

            # Выход по сигналу: RSI достиг перекупленности (отскок завершён)
            if rsi[i] is not None and rsi[i] > exit_rsi:
                exec_price = price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (сигнал)", "signal",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
            continue

        # Вход: разворот RSI вверх из перепроданности (+ фильтр волатильности)
        if i < 1 or rsi[i] is None or rsi[i - 1] is None:
            continue
        if not (rsi[i - 1] < oversold and rsi[i] >= oversold):
            continue
        if vol_filter_mult and vol_filter_mult > 0:
            if atr[i] is None or atr_filter[i] is None:
                continue
            if atr[i] <= vol_filter_mult * atr_filter[i]:
                continue
        # Тренд-фильтр: не входить, пока EMA не развернулась вверх (наклон >= 0)
        if ema is not None:
            if (ema[i] is None or ema[i - 1] is None
                    or ema[i] < ema[i - 1]):
                continue
        # Тренд-фильтр RSI: не входить в устойчивый даунтренд (RSI ниже 40)
        if rsi_trend is not None:
            if rsi_trend[i] is None or rsi_trend[i] < 40:
                continue
        # Режимный фильтр ADX: не входить, пока сильный тренд вниз
        # (ADX выше порога И DI- > DI+). В боковике ADX низкий — входы идут.
        if regime_mode == "adx":
            if (regime_adx[i] is not None
                    and regime_adx[i] >= regime_adx_threshold
                    and regime_di_minus[i] is not None
                    and regime_di_plus[i] is not None
                    and regime_di_minus[i] > regime_di_plus[i]):
                continue
        # Режимный фильтр EMA: не входить, пока EMA(long) за lookback баров
        # падает. Медленная EMA200 в боковике почти горизонтальна — входы идут.
        if regime_mode == "ema":
            lookback_idx = i - regime_ema_lookback
            if (lookback_idx >= 0
                    and regime_ema[i] is not None
                    and regime_ema[lookback_idx] is not None
                    and regime_ema[i] < regime_ema[lookback_idx]):
                continue
        pending_buy = True

    # Закрываем открытую позицию в конце периода
    if units > 0:
        exec_price = closes[-1] * (1 - slippage_pct / 100.0)
        cash += _close_trade(trades, candles[-1], "SELL (закрытие в конце периода)",
                             "end", units, entry_price, exec_price, fee_pct)
        units = 0.0

    return build_result(trades, equity_curve, candles, starting_balance, cash, interval_ms)


def detect_bullish_candlestick(candles, i, pattern="engulfing"):
    """Бычьи свечные паттерны Стива Нисона на ЗАКРЫТОМ баре i.

    - "engulfing": бычье поглощение — текущее белое тело целиком поглощает
      предыдущее чёрное тело;
    - "hammer": молот — длинная нижняя тень (>= 2x тела), маленькое тело
      у верхней границы, почти нет верхней тени;
    - "morning": утренняя звезда — большая чёрная свеча, затем маленькое
      тело (дожи), затем белая свеча, закрывающаяся выше середины первой;
    - "any": любой из трёх.

    Возвращает True/False — сигнал формируется на закрытии бара i,
    исполнение на open следующего бара (без подглядывания в будущее).
    """
    if i < 1:
        return False
    o = candles[i]["open"]
    c = candles[i]["close"]
    h = candles[i]["high"]
    l = candles[i]["low"]
    body = abs(c - o)
    if body <= 0:
        return False

    if pattern in ("engulfing", "any"):
        po = candles[i - 1]["open"]
        pc = candles[i - 1]["close"]
        pbody = abs(pc - po)
        if (c > o and pc < po and body > pbody
                and c >= po and o <= pc):
            return True

    if pattern in ("hammer", "any"):
        lower_wick = min(o, c) - l
        upper_wick = h - max(o, c)
        if lower_wick >= 2 * body and upper_wick <= body:
            return True

    if pattern in ("morning", "any"):
        if i < 2:
            return False
        o2 = candles[i - 2]["open"]
        c2 = candles[i - 2]["close"]
        o1 = candles[i - 1]["open"]
        c1 = candles[i - 1]["close"]
        first_body = abs(c2 - o2)
        if first_body <= 0:
            return False
        if (c2 < o2 and abs(c1 - o1) <= 0.3 * first_body
                and c > o and c >= (o2 + c2) / 2):
            return True

    return False


def run_backtest_classic(candles, starting_balance=1000.0, trend_ema_period=50,
                         pattern="engulfing", pullback_ema_period=0,
                         risk_pct=2.0, stop_loss_pct=3.0, take_profit_pct=0.0,
                         stop_mode="pct", atr_period=14, atr_mult=3.0,
                         trail_mult=0.0, fee_pct=0.1, slippage_pct=0.05,
                         interval_ms=3600000):
    """Стратегия по трём классикам: Мэрфи (тренд) + Нисон (свечи) + Швагер (риск).

    Вход (Нисон + Мэрфи): бычий свечной паттерн (поглощение/молот/утренняя
    звезда) при восходящем тренде — цена выше EMA(trend_ema_period)
    (Мэрфи: «тренд — твой друг»). Опционально (pullback_ema_period > 0)
    вход только на откате: цена ниже быстрой EMA — покупать на откате
    в рамках восходящего тренда.

    Выход (Швагер): стоп-лосс, тейк-профит, трейлинг-стоп по ATR —
    «режь убытки, дай прибыли расти»; плюс сигнальный выход, когда цена
    закрылась ниже EMA тренда (тренд сломан, Мэрфи).

    Риск-менеджмент как у Chaos/Reversal: риск % депозита на сделку,
    размер позиции = риск / дистанция до стопа. Сигналы исполняются
    на open следующего бара.
    """
    closes = [c["close"] for c in candles]
    if not closes:
        return build_result([], [], candles, starting_balance, starting_balance, interval_ms)

    atr = compute_atr(candles, atr_period)
    ema_trend = compute_ema(closes, trend_ema_period) if trend_ema_period and trend_ema_period > 0 else None
    ema_pullback = compute_ema(closes, pullback_ema_period) if pullback_ema_period and pullback_ema_period > 0 else None

    cash = starting_balance
    units = 0.0
    entry_price = None
    stop_price = None
    tp_price = None
    pending_buy = False
    pending_sell = False
    trades = []
    equity_curve = []

    for i, candle in enumerate(candles):
        price = candle["close"]
        open_price = candle["open"]
        low = candle["low"]
        high = candle["high"]

        # Исполнение отложенного входа по open текущего бара
        if pending_buy and units == 0 and cash > 0:
            exec_price = open_price * (1 + slippage_pct / 100.0)
            if stop_mode == "atr" and atr[i] is not None:
                stop_distance_pct = (atr_mult * atr[i]) / exec_price * 100.0
                stop_price = exec_price - atr_mult * atr[i]
            else:
                stop_distance_pct = stop_loss_pct
                stop_price = exec_price * (1 - stop_loss_pct / 100.0)
            risk_amount = cash * (risk_pct / 100.0)
            if stop_distance_pct > 0:
                desired_position_value = risk_amount / (stop_distance_pct / 100.0)
            else:
                desired_position_value = cash
            position_value = min(desired_position_value, cash)
            if position_value > 0:
                unit_cost = exec_price * (1 + fee_pct / 100.0)
                units = position_value / unit_cost
                entry_price = exec_price
                cash -= position_value
                if take_profit_pct and take_profit_pct > 0:
                    tp_price = exec_price * (1 + take_profit_pct / 100.0)
                _open_trade(trades, candle, exec_price, units)
            pending_buy = False

        # Исполнение отложенного сигнального выхода по open текущего бара
        if pending_sell and units > 0:
            exec_price = open_price * (1 - slippage_pct / 100.0)
            cash += _close_trade(trades, candle, "SELL (сигнал)", "signal",
                                 units, entry_price, exec_price, fee_pct)
            units = 0.0
            entry_price = None
            stop_price = None
            tp_price = None
            pending_sell = False

        current_equity = cash + units * price
        equity_curve.append({"time": candle["time"], "equity": round(current_equity, 2)})

        if units > 0:
            # Трейлинг-стоп по ATR: подтягиваем стоп вверх (Швагер)
            if trail_mult and trail_mult > 0 and atr[i] is not None:
                trail_price = price - trail_mult * atr[i]
                if stop_price is None or trail_price > stop_price:
                    stop_price = trail_price

            if stop_price is not None and low <= stop_price:
                exec_price = stop_price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (стоп-лосс)", "stop",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
                continue

            if tp_price is not None and high >= tp_price:
                exec_price = tp_price * (1 - slippage_pct / 100.0)
                cash += _close_trade(trades, candle, "SELL (тейк-профит)", "tp",
                                     units, entry_price, exec_price, fee_pct)
                units = 0.0
                entry_price = None
                stop_price = None
                tp_price = None
                continue

            # Сигнальный выход: цена закрылась ниже EMA тренда (Мэрфи — тренд
            # сломан); исполняется на open следующего бара, как остальные сигналы.
            if (ema_trend is not None and ema_trend[i] is not None
                    and price < ema_trend[i]):
                pending_sell = True
            continue

        # Вход: бычий паттерн Нисона + восходящий тренд Мэрфи (+ откат)
        if i < 1:
            continue
        if not detect_bullish_candlestick(candles, i, pattern):
            continue
        if ema_trend is not None:
            if ema_trend[i] is None or price < ema_trend[i]:
                continue
        if ema_pullback is not None:
            if ema_pullback[i] is None or price > ema_pullback[i]:
                continue
        pending_buy = True

    # Закрываем открытую позицию в конце периода
    if units > 0:
        exec_price = closes[-1] * (1 - slippage_pct / 100.0)
        cash += _close_trade(trades, candles[-1], "SELL (закрытие в конце периода)",
                             "end", units, entry_price, exec_price, fee_pct)
        units = 0.0

    return build_result(trades, equity_curve, candles, starting_balance, cash, interval_ms)


# ---------------------------------------------------------------------------
# Метрики и результат
# ---------------------------------------------------------------------------

def kelly_fraction(pnl_pcts, cap=0.25):
    """Оптимальная доля капитала на сделку по критерию Келли.

    f* = p - (1-p)/b, где p — win rate, b — payoff ratio (avg_win/|avg_loss|).
    Полный Келли агрессивен: на практике берут половину. Обрезаем сверху cap,
    чтобы не советовать рисковать больше четверти капитала на сделку.
    """
    n = len(pnl_pcts)
    if n < 5:
        return 0.0
    wins = [p for p in pnl_pcts if p > 0]
    losses = [p for p in pnl_pcts if p <= 0]
    if not wins or not losses:
        return 0.0
    p = len(wins) / n
    avg_win = sum(wins) / len(wins)
    avg_loss = abs(sum(losses) / len(losses))
    if avg_loss <= 0:
        return 0.0
    b = avg_win / avg_loss
    f = p - (1 - p) / b
    return max(0.0, min(f, cap))


def risk_of_ruin_pct(pnl_pcts, iterations=500, seed=42, ruin_level=0.5):
    """Вероятность «разорения»: доля MC-траекторий (bootstrap по сделкам,
    как в monte_carlo_corridor), где капитал хотя бы раз падал ниже
    (1 - ruin_level) от старта. При n < 10 возвращает None — выборка мала.
    """
    n = len(pnl_pcts)
    if n < 10:
        return None
    rng = random.Random(seed)
    threshold = 1.0 - ruin_level
    ruined = 0
    for _ in range(iterations):
        bal = 1.0
        for _ in range(n):
            bal *= (1 + rng.choice(pnl_pcts) / 100.0)
            if bal < threshold:
                ruined += 1
                break
    return round(ruined / iterations * 100, 1)


def build_result(trades, equity_curve, candles, starting_balance, final_balance,
                 interval_ms=3600000):
    closed_trades = [t for t in trades if "pnl" in t]
    wins = [t for t in closed_trades if t["pnl"] > 0]
    losses = [t for t in closed_trades if t["pnl"] <= 0]

    # Просадка и её длительность
    peak = starting_balance
    max_drawdown_pct = 0.0
    dd_duration = 0
    max_dd_duration_bars = 0
    for point in equity_curve:
        eq = point["equity"]
        if eq > peak:
            peak = eq
            dd_duration = 0
        else:
            dd_duration += 1
            if dd_duration > max_dd_duration_bars:
                max_dd_duration_bars = dd_duration
        drawdown = (eq - peak) / peak * 100 if peak > 0 else 0
        if drawdown < max_drawdown_pct:
            max_drawdown_pct = drawdown

    # Доходность по барам -> Sharpe / Sortino / CAGR
    eqs = [p["equity"] for p in equity_curve]
    returns = []
    for i in range(1, len(eqs)):
        if eqs[i - 1] > 0:
            returns.append(eqs[i] / eqs[i - 1] - 1)
    periods_per_year = (365 * 24 * 3600 * 1000) / interval_ms if interval_ms else 8760
    n = len(returns)
    mean_r = sum(returns) / n if n else 0.0
    variance = sum((r - mean_r) ** 2 for r in returns) / n if n else 0.0
    std_r = variance ** 0.5
    sharpe_ratio = (mean_r / std_r * (periods_per_year ** 0.5)) if std_r > 0 else 0.0
    downside = [r for r in returns if r < 0]
    downside_var = sum(r * r for r in downside) / n if n else 0.0
    downside_std = downside_var ** 0.5
    sortino_ratio = (mean_r / downside_std * (periods_per_year ** 0.5)) if downside_std > 0 else 0.0

    years = n / periods_per_year if periods_per_year else 1
    total_growth = final_balance / starting_balance if starting_balance else 1.0
    if years > 0 and total_growth > 0:
        cagr_pct = ((total_growth ** (1 / years)) - 1) * 100
    else:
        cagr_pct = 0.0
    calmar_ratio = (cagr_pct / abs(max_drawdown_pct)) if max_drawdown_pct < 0 else 0.0
    max_dd_duration_days = round(max_dd_duration_bars * interval_ms / 86_400_000, 2)

    # Метрики по сделкам
    pnl_pcts = [t["pnl_pct"] for t in closed_trades if "pnl_pct" in t]
    avg_trade_pct = sum(pnl_pcts) / len(pnl_pcts) if pnl_pcts else 0.0
    win_pcts = [p for p in pnl_pcts if p > 0]
    loss_pcts = [p for p in pnl_pcts if p <= 0]
    avg_win_pct = sum(win_pcts) / len(win_pcts) if win_pcts else 0.0
    avg_loss_pct = sum(loss_pcts) / len(loss_pcts) if loss_pcts else 0.0

    streak = 0
    max_streak = 0
    for t in closed_trades:
        if t["pnl"] <= 0:
            streak += 1
            max_streak = max(max_streak, streak)
        else:
            streak = 0

    # Среднее время удержания позиции (пары BUY->SELL)
    holding_bars_list = []
    buy_times = [t["time"] for t in trades if t["type"].startswith("BUY")]
    buy_idx = 0
    for t in trades:
        if "pnl" in t and buy_idx < len(buy_times):
            holding = ((t["time"] - buy_times[buy_idx]) / interval_ms) if interval_ms else 0
            holding_bars_list.append(max(0, holding))
            buy_idx += 1
    avg_holding_bars = (sum(holding_bars_list) / len(holding_bars_list)
                        if holding_bars_list else 0.0)

    gross_profit = sum(t["pnl"] for t in wins)
    gross_loss = abs(sum(t["pnl"] for t in losses))
    profit_factor = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (gross_profit if gross_profit > 0 else 0.0)

    # Бенчмарк Buy & Hold
    benchmark_curve = []
    benchmark_return_pct = 0.0
    if candles:
        first_close = candles[0]["close"]
        last_close = candles[-1]["close"]
        if first_close > 0:
            benchmark_return_pct = round((last_close / first_close - 1) * 100, 2)
            for c in candles:
                benchmark_curve.append({"time": c["time"],
                                        "equity": round(starting_balance * c["close"] / first_close, 2)})

    total_return_pct = round((final_balance - starting_balance) / starting_balance * 100, 2) if starting_balance else 0
    excess_return_pct = round(total_return_pct - benchmark_return_pct, 2)

    stats = {
        "starting_balance": starting_balance,
        "final_balance": round(final_balance, 2),
        "total_return_pct": total_return_pct,
        "benchmark_return_pct": benchmark_return_pct,
        "excess_return_pct": excess_return_pct,
        "total_trades": len(closed_trades),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": round(len(wins) / len(closed_trades) * 100, 2) if closed_trades else 0.0,
        "max_drawdown_pct": round(max_drawdown_pct, 2),
        "max_drawdown_duration_bars": max_dd_duration_bars,
        "max_drawdown_duration_days": max_dd_duration_days,
        "profit_factor": profit_factor,
        "sharpe_ratio": round(sharpe_ratio, 2),
        "sortino_ratio": round(sortino_ratio, 2),
        "calmar_ratio": round(calmar_ratio, 2),
        "cagr_pct": round(cagr_pct, 2),
        "avg_trade_pct": round(avg_trade_pct, 2),
        "expectancy_pct": round(avg_trade_pct, 2),
        "avg_win_pct": round(avg_win_pct, 2),
        "avg_loss_pct": round(avg_loss_pct, 2),
        "max_consecutive_losses": max_streak,
        "payoff_ratio": round(avg_win_pct / abs(avg_loss_pct), 2) if avg_loss_pct < 0 else None,
        "kelly_fraction": kelly_fraction(pnl_pcts),
        "risk_of_ruin_pct": risk_of_ruin_pct(pnl_pcts),
        "avg_holding_bars": round(avg_holding_bars, 2),
    }

    return {"stats": stats, "trades": trades, "equity_curve": equity_curve,
            "candles": candles, "benchmark_curve": benchmark_curve}


# ---------------------------------------------------------------------------
# Walk-forward оптимизация и Monte Carlo симуляция
# ---------------------------------------------------------------------------

# Сетки параметров для оптимизации (перебор по окну обучения)
WF_GRIDS = {
    "sma": [{"fast": f, "slow": s}
            for f in (5, 10, 20, 30)
            for s in (60, 100, 150)
            if f < s],
    "chaos": [{"risk": r, "stop": st, "mouth": m}
              for r in (1, 2, 5)
              for st in (2, 3, 5)
              for m in (0.0, 0.5, 1.0)],
    "donchian": [{"channel": ch, "atrfm": m}
                  for ch in (20, 30, 50)
                  for m in (0.0, 1.0, 1.5)],
    "reversal": [{"rsi": p, "oversold": o, "volfm": m, "trendrsi": t}
                  for p in (7, 14, 21)
                  for o in (25, 30, 35)
                  for m in (0.0, 1.0, 1.5)
                  for t in (0, 50)],
    "classic": [{"ema": e, "pat": p, "pull": pb, "risk": r, "stop": st}
                 for e in (20, 50, 100)
                 for p in ("engulfing", "hammer", "morning")
                 for pb in (0, 50)
                 for r in (1, 2)
                 for st in (2, 5)],
}


def _run_strategy(candles, strategy, params, balance, fee_pct, slippage_pct,
                  interval_ms):
    """Запускает стратегию с конкретным набором параметров (для перебора)."""
    if strategy == "sma":
        return run_backtest_sma(candles, fast_period=params["fast"],
                                slow_period=params["slow"],
                                starting_balance=balance,
                                fee_pct=fee_pct, slippage_pct=slippage_pct,
                                interval_ms=interval_ms)
    if strategy == "chaos":
        return run_backtest_chaos(candles, starting_balance=balance,
                                  risk_pct=params["risk"],
                                  stop_loss_pct=params["stop"],
                                  mouth_min_pct=params.get("mouth", 0.0),
                                  fee_pct=fee_pct, slippage_pct=slippage_pct,
                                  interval_ms=interval_ms)
    if strategy == "donchian":
        return run_backtest_donchian(candles, starting_balance=balance,
                                     donchian_period=params["channel"],
                                     atr_filter_mult=params["atrfm"],
                                     fee_pct=fee_pct, slippage_pct=slippage_pct,
                                     interval_ms=interval_ms)
    if strategy == "classic":
        return run_backtest_classic(candles, starting_balance=balance,
                                    trend_ema_period=params["ema"],
                                    pattern=params["pat"],
                                    pullback_ema_period=params.get("pull", 0),
                                    risk_pct=params["risk"],
                                    stop_loss_pct=params["stop"],
                                    fee_pct=fee_pct, slippage_pct=slippage_pct,
                                    interval_ms=interval_ms)
    return run_backtest_reversal(candles, starting_balance=balance,
                                 rsi_period=params["rsi"],
                                 oversold=params["oversold"],
                                 vol_filter_mult=params["volfm"],
                                 trend_ema_period=params.get("trendema", 0),
                                 trend_rsi_period=params.get("trendrsi", 0),
                                 fee_pct=fee_pct, slippage_pct=slippage_pct,
                                 interval_ms=interval_ms)


def _score_params(res):
    """Оценка качества набора параметров на окне обучения.
    Учитываем доходность, штрафуем за просадку; без сделок — очень плохо."""
    s = res["stats"]
    if s["total_trades"] == 0:
        return -1e9
    return s["total_return_pct"] - abs(s["max_drawdown_pct"])


def walkforward_optimize(candles, strategy, train_bars=400, test_bars=100,
                         balance=1000.0, fee_pct=0.1, slippage_pct=0.05,
                         interval_ms=3600000):
    """Walk-forward: на каждом окне подбираем параметры на train,
    оцениваем их на следующем за ним out-of-sample окне (test).
    Так видно, работает ли стратегия на данных, которых не видела."""
    n = len(candles)
    # Нужно минимум 2 вневыборочных окна, иначе это не walk-forward
    if n < train_bars + 2 * test_bars:
        return {"folds": [], "error": "Недостаточно данных: нужно минимум %d баров (train %d + 2*test %d), получено %d. Увеличьте количество свечей или уменьшите окна." % (
            train_bars + 2 * test_bars, train_bars, test_bars, n)}
    step = test_bars
    folds = []

    start = 0
    while start + train_bars + test_bars <= n:
        train = candles[start:start + train_bars]
        test = candles[start + train_bars:start + train_bars + test_bars]

        best_params = None
        best_score = -1e18
        for params in WF_GRIDS[strategy]:
            res = _run_strategy(train, strategy, params, balance,
                                fee_pct, slippage_pct, interval_ms)
            score = _score_params(res)
            if score > best_score:
                best_score = score
                best_params = params

        if best_params is None:
            best_params = WF_GRIDS[strategy][0]

        oos = _run_strategy(test, strategy, best_params, balance,
                            fee_pct, slippage_pct, interval_ms)
        ts = oos["stats"]

        folds.append({
            "fold": len(folds) + 1,
            "train_start": train[0]["time"],
            "train_end": train[-1]["time"],
            "test_start": test[0]["time"],
            "test_end": test[-1]["time"],
            "params": best_params,
            "oos_return_pct": ts["total_return_pct"],
            "oos_drawdown_pct": ts["max_drawdown_pct"],
            "oos_sharpe": ts["sharpe_ratio"],
            "oos_trades": ts["total_trades"],
        })
        start += step

    if not folds:
        return {"folds": [], "error": "Недостаточно данных: нужно минимум train+test баров"}

    # Итоговая вневыборочная кривая: складываем доходности фолдов
    compounded = 1.0
    for f in folds:
        compounded *= (1 + f["oos_return_pct"] / 100.0)
    total_oos_return_pct = (compounded - 1) * 100
    avg_sharpe = sum(f["oos_sharpe"] for f in folds) / len(folds)
    positive_folds = sum(1 for f in folds if f["oos_return_pct"] > 0)
    total_trades = sum(f["oos_trades"] for f in folds)

    return {
        "folds": folds,
        "summary": {
            "folds": len(folds),
            "total_oos_return_pct": round(total_oos_return_pct, 2),
            "avg_oos_sharpe": round(avg_sharpe, 2),
            "positive_folds": positive_folds,
            "total_oos_trades": total_trades,
            "train_bars": train_bars,
            "test_bars": test_bars,
        },
    }


def monte_carlo_trades(closed_trades, starting_balance=1000.0,
                       iterations=2000, seed=42):
    """Monte Carlo по сделкам: берём реальный набор P&L% закрытых сделок
    и случайно переставляем их (bootstrap с возвращением), считаем
    распределение итогового баланса. Показывает разброс возможных исходов
    и вероятность убытка."""
    pnl_pcts = [t["pnl_pct"] for t in closed_trades if "pnl_pct" in t]
    if len(pnl_pcts) < 5:
        return {"error": "Слишком мало сделок для Monte Carlo (нужно хотя бы 5)"}

    rng = random.Random(seed)
    finals = []
    n_trades = len(pnl_pcts)
    for _ in range(iterations):
        balance = starting_balance
        for _ in range(n_trades):
            balance *= (1 + rng.choice(pnl_pcts) / 100.0)
        finals.append(balance)

    finals_sorted = sorted(finals)

    def percentile(p):
        idx = min(len(finals_sorted) - 1,
                  int(round(p / 100.0 * (len(finals_sorted) - 1))))
        return finals_sorted[idx]

    mean_final = sum(finals) / len(finals)
    prob_profit = sum(1 for f in finals if f > starting_balance) / len(finals) * 100
    worst = finals_sorted[0]
    best = finals_sorted[-1]

    # Гистограмма (25 корзин); последняя корзина включительна, чтобы
    # максимальное значение не терялось.
    hist_bins = 25
    hist_min, hist_max = worst, best
    width = (hist_max - hist_min) / hist_bins if hist_max > hist_min else 1
    labels = []
    counts = []
    for b in range(hist_bins):
        lo = hist_min + b * width
        hi = lo + width
        labels.append("%.0f" % lo)
        if b == hist_bins - 1:
            counts.append(sum(1 for f in finals if lo <= f <= hi))
        else:
            counts.append(sum(1 for f in finals if lo <= f < hi))

    return {
        "trades_count": len(pnl_pcts),
        "iterations": iterations,
        "starting_balance": starting_balance,
        "mean_final_balance": round(mean_final, 2),
        "median_final_balance": round(percentile(50), 2),
        "p5_final_balance": round(percentile(5), 2),
        "p95_final_balance": round(percentile(95), 2),
        "worst": round(worst, 2),
        "best": round(best, 2),
        "prob_profit_pct": round(prob_profit, 2),
        "histogram": {"labels": labels, "counts": counts},
    }


# ---------------------------------------------------------------------------
# Журнал бумажной торговли (paper trading journal)
# ---------------------------------------------------------------------------

def _ensure_paper_schema(conn):
    """Таблица сделок журнала бумажной торговли (добавляется в тот же
    SQLite-файл, что и кэш свечей)."""
    conn.execute(
        """CREATE TABLE IF NOT EXISTS paper_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date TEXT NOT NULL,
            symbol TEXT NOT NULL,
            entry REAL NOT NULL,
            exit_price REAL NOT NULL,
            signal_price REAL,
            latency_s REAL,
            note TEXT
        )"""
    )
    conn.commit()


def paper_list_trades():
    """Все сделки журнала, отсортированные по дате."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_paper_schema(conn)
        rows = conn.execute(
            "SELECT id, date, symbol, entry, exit_price, signal_price, "
            "latency_s, note FROM paper_trades ORDER BY date, id").fetchall()
        return [{"id": r[0], "date": r[1], "symbol": r[2], "entry": r[3],
                 "exit": r[4], "signal": r[5], "latency": r[6], "note": r[7]}
                for r in rows]
    finally:
        conn.close()


def paper_add_trade(date, symbol, entry, exit_price, signal=None,
                    latency=None, note=""):
    """Добавляет сделку в журнал, возвращает её id."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_paper_schema(conn)
        cur = conn.execute(
            "INSERT INTO paper_trades (date, symbol, entry, exit_price, "
            "signal_price, latency_s, note) VALUES (?,?,?,?,?,?,?)",
            (date, symbol, entry, exit_price, signal, latency, note))
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def paper_delete_trade(trade_id):
    """Удаляет сделку по id. Возвращает True, если удалена."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_paper_schema(conn)
        cur = conn.execute("DELETE FROM paper_trades WHERE id=?", (trade_id,))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def paper_clear_trades():
    """Полностью очищает журнал."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_paper_schema(conn)
        conn.execute("DELETE FROM paper_trades")
        conn.commit()
    finally:
        conn.close()


def _paper_median(values):
    if not values:
        return None
    s = sorted(values)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def paper_metrics(trades, starting_balance=1000.0, fee_pct=0.1):
    """Метрики журнала по внесённым сделкам: P&L, win rate, PF, просадка,
    недельные результаты, медианное проскальзывание и задержка."""
    if not trades:
        return {"error": "Журнал пуст: добавьте хотя бы одну сделку"}
    pnl_pcts = []
    slippages = []
    latencies = []
    dates = []
    for t in trades:
        entry = float(t["entry"])
        exit_price = float(t["exit"])
        if entry <= 0 or exit_price <= 0:
            return {"error": "Сделка %s: цены входа и выхода должны быть больше нуля" % t["symbol"]}
        pnl_pct = (exit_price / entry - 1) * 100
        pnl_pct -= fee_pct * 2  # комиссия за вход и выход
        pnl_pcts.append(pnl_pct)
        dates.append(t["date"])
        if t.get("signal"):
            try:
                sig = float(t["signal"])
                if sig > 0:
                    slippages.append((entry / sig - 1) * 100)
            except (TypeError, ValueError):
                pass
        if t.get("latency") is not None:
            try:
                latencies.append(float(t["latency"]))
            except (TypeError, ValueError):
                pass

    pairs = sorted(zip(dates, pnl_pcts), key=lambda x: x[0])
    equity = [starting_balance]
    for _, p in pairs:
        equity.append(equity[-1] * (1 + p / 100.0))

    peak = starting_balance
    max_dd = 0.0
    for eq in equity:
        if eq > peak:
            peak = eq
        dd = (eq - peak) / peak * 100 if peak > 0 else 0
        if dd < max_dd:
            max_dd = dd

    wins = [p for p in pnl_pcts if p > 0]
    losses = [p for p in pnl_pcts if p <= 0]
    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    # Как в build_result: при нуле убытков PF = валовый профит
    # (не 0.0, иначе всеприбыльный журнал не пройдёт порог PF >= 1.10)
    pf = (round(gross_profit / gross_loss, 2) if gross_loss > 0
          else (gross_profit if gross_profit > 0 else 0.0))

    # P&L% в порядке дат — согласованно с equity_curve
    pnl_sorted = [p for _, p in pairs]

    week_map = {}
    for date_str, p in pairs:
        try:
            dt = datetime.strptime(date_str, "%Y-%m-%d")
        except (TypeError, ValueError):
            continue
        wk = dt.isocalendar()[:2]
        week_map.setdefault(wk, 1.0)
        week_map[wk] *= (1 + p / 100.0)
    week_pcts = [(v - 1) * 100 for v in week_map.values()]

    final_balance = equity[-1]
    return {
        "starting_balance": starting_balance,
        "final_balance": round(final_balance, 2),
        "total_return_pct": round((final_balance / starting_balance - 1) * 100, 2) if starting_balance else 0,
        "total_trades": len(pnl_pcts),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": round(len(wins) / len(pnl_pcts) * 100, 1),
        "avg_trade_pct": round(sum(pnl_sorted) / len(pnl_sorted), 2),
        "profit_factor": pf,
        "max_drawdown_pct": round(max_dd, 2),
        "slippage_median_pct": round(_paper_median(slippages), 3) if slippages else None,
        "latency_median_s": round(_paper_median(latencies), 1) if latencies else None,
        "profitable_weeks": sum(1 for w in week_pcts if w > 0),
        "total_weeks": len(week_pcts),
        "worst_week_pct": round(min(week_pcts), 2) if week_pcts else None,
        "equity_curve": [round(e, 2) for e in equity],
        "pnl_pcts": [round(p, 2) for p in pnl_sorted],
    }


def monte_carlo_corridor(pnl_pcts, starting_balance=1000.0,
                         iterations=2000, seed=42):
    """MC-коридор: для каждого номера сделки — процентили распределения
    баланса (bootstrap с возвращением, как в monte_carlo_trades).
    Нужно для полосы p5–p95 на графике журнала. Ключи — строки:
    '5','10','25','50','75','90','95'."""
    n = len(pnl_pcts)
    if n < 5:
        return None
    rng = random.Random(seed)
    paths = []
    for _ in range(iterations):
        bal = starting_balance
        path = []
        for _ in range(n):
            bal *= (1 + rng.choice(pnl_pcts) / 100.0)
            path.append(bal)
        paths.append(path)

    def _pct(arr, p):
        idx = min(len(arr) - 1, int(round(p / 100.0 * (len(arr) - 1))))
        return arr[idx]

    # Строковые ключи, чтобы было единообразно с бумаг_гейт и фронтендом
    # (corridor['5'], corridor['25'] и т.д.).
    corridor = {key: [] for key in ("5", "10", "25", "50", "75", "90", "95")}
    for i in range(n):
        col = sorted(paths[j][i] for j in range(iterations))
        for key in corridor:
            corridor[key].append(round(_pct(col, int(key)), 2))
    return corridor


def paper_gate_checklist(metrics, corridor, trades_count, p10_breach,
                         window_probs, fill_confirmed, match_confirmed):
    """Чек-листы Gate 1 / Gate 2 из плана бумажной торговли.
    Возвращает списки пунктов с фактом/порогом/статусом и вердикт."""
    slip = metrics.get("slippage_median_pct")
    lat = metrics.get("latency_median_s")
    avg = metrics.get("avg_trade_pct", 0)
    pf = metrics.get("profit_factor", 0)
    winrate = metrics.get("win_rate_pct", 0)
    dd = metrics.get("max_drawdown_pct", 0)
    weeks = metrics.get("total_weeks", 0)
    prof_weeks = metrics.get("profitable_weeks", 0)
    worst = metrics.get("worst_week_pct")
    final_balance = metrics.get("final_balance", 0)
    has_mc = corridor is not None
    p25_final = corridor["25"][-1] if has_mc else None
    pct_weeks = (prof_weeks / weeks * 100) if weeks else 0.0
    mc_window_ok = bool(window_probs) and all(p >= 50 for p in window_probs)

    gate1 = [
        {"label": "Заполняемость сигналов ≥ 95%",
         "value": "подтверждено" if fill_confirmed else "не подтверждено",
         "threshold": "≥ 95%", "passed": fill_confirmed},
        {"label": "Медианное проскальзывание ≤ 0,10%",
         "value": ("%.3f%%" % slip) if slip is not None else "нет данных",
         "threshold": "≤ 0,10%", "passed": slip is not None and slip <= 0.10},
        {"label": "Медианная задержка ≤ 60 сек",
         "value": ("%.0f сек" % lat) if lat is not None else "нет данных",
         "threshold": "≤ 60 сек", "passed": lat is not None and lat <= 60},
        {"label": "Расхождение сигнал→вход ≤ 5%",
         "value": "подтверждено" if match_confirmed else "не подтверждено",
         "threshold": "≤ 5%", "passed": match_confirmed},
    ]
    gate2 = [
        {"label": "Сделок накоплено ≥ 40",
         "value": str(trades_count), "threshold": "≥ 40",
         "passed": trades_count >= 40},
        {"label": "Средняя сделка ≥ +0,20%",
         "value": ("%+.2f%%" % avg), "threshold": "≥ +0,20%",
         "passed": avg >= 0.20},
        {"label": "Profit Factor ≥ 1,10",
         "value": ("%.2f" % pf), "threshold": "≥ 1,10",
         "passed": pf >= 1.10},
        {"label": "Win rate ≥ 45%",
         "value": ("%.1f%%" % winrate), "threshold": "≥ 45%",
         "passed": winrate >= 45},
        {"label": "Макс. просадка ≤ 8%",
         "value": ("%.2f%%" % dd), "threshold": "≤ 8%",
         "passed": abs(dd) <= 8},
        {"label": "Итоговый баланс ≥ p25 MC",
         "value": ("$%.0f / p25 $%.0f" % (final_balance, p25_final)) if has_mc else "нет данных (<5 сделок)",
         "threshold": "≥ p25", "passed": has_mc and final_balance >= p25_final},
        {"label": "Кривая ни разу ниже p10",
         "value": "в норме" if not p10_breach else "нарушено",
         "threshold": "не ниже p10", "passed": has_mc and not p10_breach},
        {"label": "Прибыльных недель ≥ 60%",
         "value": ("%d/%d" % (prof_weeks, weeks)) if weeks else "нет данных",
         "threshold": "≥ 60%", "passed": weeks > 0 and pct_weeks >= 60},
        {"label": "Худшая неделя не хуже −4%",
         "value": ("%.2f%%" % worst) if worst is not None else "нет данных",
         "threshold": "≥ −4%", "passed": worst is not None and worst >= -4},
        {"label": "MC-вероятность по окнам ≥ 50%",
         "value": ("; ".join("%.0f%%" % p for p in window_probs)) if window_probs else "нет данных",
         "threshold": "каждое окно ≥ 50%", "passed": mc_window_ok},
    ]
    gate1_passed = all(g["passed"] for g in gate1)
    gate2_passed = all(g["passed"] for g in gate2)

    if trades_count < 40:
        verdict = "РАНО: накоплено %d/40 сделок (Gate 2 требует ≥ 40)" % trades_count
    elif not gate2_passed:
        verdict = "СТОП: Gate 2 не пройден — реальные деньги не вводить"
    elif not gate1_passed:
        verdict = "Gate 1 не подтверждён — сначала проверить исполнение"
    else:
        verdict = "ПРОЙДЕНО: можно переходить на реальные деньги малыми долями (Gate 3)"

    return {"gate1": gate1, "gate1_passed": gate1_passed,
            "gate2": gate2, "gate2_passed": gate2_passed,
            "verdict": verdict}


# ---------------------------------------------------------------------------
# Командный центр: список отслеживаемых пар/стратегий + журнал сигналов
# ---------------------------------------------------------------------------
#
# ВАЖНО: это НЕ подключение к бирже и не фоновый процесс. При каждом опросе
# /api/command_center дашборд честно пересчитывает стратегию каждого слота
# на СВЕЖИХ данных Binance (через тот же кэш, что и обычный бэктест) и
# сравнивает результат с тем, что уже было залогировано раньше. Новые
# сделки (с временем позже последнего залогированного) добавляются в
# журнал сигналов. Это НЕ настоящий live-поток — работает, только пока вы
# сами открыли страницу и она опрашивает сервер; для полноценной фоновой
# работы 24/7 нужен отдельный процесс (live_bot.py / signal_monitor.py).

def _ensure_watchlist_schema(conn):
    conn.execute(
        """CREATE TABLE IF NOT EXISTS watchlist (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL,
            interval TEXT NOT NULL,
            strategy TEXT NOT NULL,
            params_json TEXT NOT NULL,
            balance REAL NOT NULL DEFAULT 1000,
            fee_pct REAL NOT NULL DEFAULT 0.1,
            slippage_pct REAL NOT NULL DEFAULT 0.05,
            last_logged_time INTEGER,
            created_at TEXT NOT NULL
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS signal_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            watchlist_id INTEGER NOT NULL,
            time INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            strategy TEXT NOT NULL,
            event_type TEXT NOT NULL,
            price REAL,
            note TEXT
        )"""
    )
    conn.commit()


def watchlist_list():
    """Все слоты командного центра."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_watchlist_schema(conn)
        rows = conn.execute(
            "SELECT id, symbol, interval, strategy, params_json, balance, "
            "fee_pct, slippage_pct, last_logged_time, created_at "
            "FROM watchlist ORDER BY id").fetchall()
        return [{"id": r[0], "symbol": r[1], "interval": r[2], "strategy": r[3],
                 "params": json.loads(r[4]), "balance": r[5], "fee_pct": r[6],
                 "slippage_pct": r[7], "last_logged_time": r[8], "created_at": r[9]}
                for r in rows]
    finally:
        conn.close()


def watchlist_add(symbol, interval, strategy, params, balance=1000.0,
                  fee_pct=0.1, slippage_pct=0.05):
    """Добавляет слот в командный центр. Возвращает его id."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_watchlist_schema(conn)
        cur = conn.execute(
            "INSERT INTO watchlist (symbol, interval, strategy, params_json, "
            "balance, fee_pct, slippage_pct, last_logged_time, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (symbol, interval, strategy, json.dumps(params), balance, fee_pct,
             slippage_pct, None, datetime.now(timezone.utc).isoformat()))
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def watchlist_update_params(slot_id, params):
    """Обновляет параметры слота (после цикла агента)."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_watchlist_schema(conn)
        conn.execute("UPDATE watchlist SET params_json=? WHERE id=?",
                     (json.dumps(params), slot_id))
        conn.commit()
    finally:
        conn.close()


def watchlist_remove(slot_id):
    """Удаляет слот и его записи в журнале сигналов. True, если что-то удалено."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_watchlist_schema(conn)
        cur = conn.execute("DELETE FROM watchlist WHERE id=?", (slot_id,))
        conn.execute("DELETE FROM signal_log WHERE watchlist_id=?", (slot_id,))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def _update_last_logged_time(slot_id, t):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_watchlist_schema(conn)
        conn.execute("UPDATE watchlist SET last_logged_time=? WHERE id=?", (t, slot_id))
        conn.commit()
    finally:
        conn.close()


def _insert_signal_log(entries):
    if not entries:
        return
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_watchlist_schema(conn)
        conn.executemany(
            "INSERT INTO signal_log (watchlist_id, time, symbol, strategy, "
            "event_type, price, note) VALUES (?,?,?,?,?,?,?)", entries)
        conn.commit()
    finally:
        conn.close()


def recent_signal_log(limit=100):
    """Последние N событий журнала сигналов по ВСЕМ слотам, новые сверху."""
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_watchlist_schema(conn)
        rows = conn.execute(
            "SELECT time, symbol, strategy, event_type, price, note "
            "FROM signal_log ORDER BY time DESC, id DESC LIMIT ?", (limit,)).fetchall()
        return [{"time": r[0], "symbol": r[1], "strategy": r[2],
                 "event": r[3], "price": r[4], "note": r[5]} for r in rows]
    finally:
        conn.close()


def compute_slot_status(slot):
    """Пересчитывает стратегию слота на свежих данных и возвращает текущее
    состояние: в позиции или нет, нереализованный P&L, последний сигнал.
    Заодно логирует новые сделки в журнал сигналов (см. примечание выше)."""
    symbol = slot["symbol"]
    interval = slot["interval"]
    params = dict(slot["params"])
    params.setdefault("strategy", slot["strategy"])

    try:
        interval_ms = interval_to_ms(interval)
        candles = get_klines_cached(symbol, interval, limit=500)
    except Exception as e:
        return {"id": slot["id"], "symbol": symbol, "interval": interval,
                "strategy": slot["strategy"], "error": "Нет данных: %s" % e}

    result, error, status = _run_strategy_on_candles(
        candles, symbol, params, slot["balance"], slot["fee_pct"],
        slot["slippage_pct"], interval_ms)
    if error:
        return {"id": slot["id"], "symbol": symbol, "interval": interval,
                "strategy": slot["strategy"], "error": error.get("error", "ошибка стратегии")}

    trades = result["trades"]
    last_close = candles[-1]["close"]
    last_candle_time = candles[-1]["time"]

    # Логируем сделки, которых ещё не было в журнале (время > last_logged_time)
    last_logged = slot.get("last_logged_time")
    new_entries = []
    max_time_seen = last_logged
    for t in trades:
        if last_logged is not None and t["time"] <= last_logged:
            continue
        event = "Вход (BUY)" if t["type"] == "BUY" else t["type"]
        note = ("P&L %.2f%%" % t["pnl_pct"]) if "pnl_pct" in t else None
        new_entries.append((slot["id"], t["time"], symbol, slot["strategy"],
                            event, t["price"], note))
        if max_time_seen is None or t["time"] > max_time_seen:
            max_time_seen = t["time"]
    if new_entries:
        _insert_signal_log(new_entries)
        _update_last_logged_time(slot["id"], max_time_seen)

    in_position = bool(trades) and trades[-1]["type"] == "BUY"
    entry_price = trades[-1]["price"] if in_position else None
    unrealized_pct = ((last_close - entry_price) / entry_price * 100.0
                      if in_position and entry_price else None)
    last_trade = trades[-1] if trades else None

    return {
        "id": slot["id"], "symbol": symbol, "interval": interval,
        "strategy": slot["strategy"], "params": slot["params"],
        "price": round(last_close, 6),
        "candle_time": last_candle_time, "in_position": in_position,
        "entry_price": round(entry_price, 6) if entry_price else None,
        "unrealized_pct": round(unrealized_pct, 2) if unrealized_pct is not None else None,
        "last_trade_type": last_trade["type"] if last_trade else None,
        "last_trade_time": last_trade["time"] if last_trade else None,
        "total_trades": len(trades),
        "stats": result["stats"],
    }


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

def _date_to_ms(date_str, end_of_day=False):
    if not date_str:
        return None
    dt = datetime.strptime(date_str, "%Y-%m-%d")
    if end_of_day:
        dt = dt + timedelta(days=1) - timedelta(milliseconds=1)
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)


def _get_float(args, name, default):
    val = args.get(name, str(default)).strip()
    if val == "":
        return float(default)
    return float(val)


def _get_int(args, name, default):
    val = args.get(name, str(default)).strip()
    if val == "":
        return int(default)
    return int(val)


STRATEGIES = ("sma", "chaos", "donchian", "reversal", "classic")


def _run_strategy_on_candles(candles, symbol, args, balance, fee_pct,
                             slippage_pct, interval_ms):
    """Запускает выбранную стратегию на готовых свечах.
    Общий код для одиночной пары и портфеля.
    Возвращает (result, error, status)."""
    strategy = args.get("strategy", "sma")
    closes = [c["close"] for c in candles]

    if strategy == "chaos":
        try:
            risk_pct = _get_float(args, "risk", 2.0)
            stop_mode = args.get("stopmode", "pct")
            stop_loss_pct = _get_float(args, "stop", 3.0)
            atr_period = _get_int(args, "atrperiod", 14)
            atr_mult = _get_float(args, "atrmult", 3.0)
            take_profit_pct = _get_float(args, "tp", 0.0)
            trail_mult = _get_float(args, "trail", 0.0)
            mouth_min_pct = _get_float(args, "mouthfilt", 0.0)
            exit_line = args.get("exitline", "lips")
            mtf_interval = args.get("mtf", "").strip()
        except Exception as e:
            return None, {"error": "Некорректный параметр: %s" % e}, 400

        higher_trend = None
        if mtf_interval:
            try:
                higher_candles = get_klines_cached(symbol, mtf_interval, limit=300)
                higher_trend_pairs = compute_higher_tf_trend(higher_candles)
                higher_trend = map_higher_trend_to_candles(
                    candles, higher_trend_pairs, interval_to_ms(mtf_interval))
            except Exception as e:
                return None, {"error": "Не удалось получить данные старшего таймфрейма: %s" % e}, 500

        result = run_backtest_chaos(candles, starting_balance=balance,
                                    risk_pct=risk_pct, stop_loss_pct=stop_loss_pct,
                                    higher_trend=higher_trend,
                                    take_profit_pct=take_profit_pct,
                                    stop_mode=stop_mode, atr_period=atr_period,
                                    atr_mult=atr_mult, trail_mult=trail_mult,
                                    mouth_min_pct=mouth_min_pct, exit_line=exit_line,
                                    fee_pct=fee_pct, slippage_pct=slippage_pct,
                                    interval_ms=interval_ms)

        jaw, teeth, lips = compute_alligator(closes)
        fractal_high, fractal_low = compute_fractals(candles)
        ao = compute_ao(candles)
        result["indicators"] = {
            "jaw": [round(v, 2) if v is not None else None for v in jaw],
            "teeth": [round(v, 2) if v is not None else None for v in teeth],
            "lips": [round(v, 2) if v is not None else None for v in lips],
            "fractal_high": [round(v, 2) if v is not None else None for v in fractal_high],
            "fractal_low": [round(v, 2) if v is not None else None for v in fractal_low],
            "ao": [round(v, 4) if v is not None else None for v in ao],
        }
    elif strategy == "donchian":
        try:
            donchian_period = _get_int(args, "channel", 20)
            atr_filter_period = _get_int(args, "atrfilt", 20)
            atr_filter_mult = _get_float(args, "atrfm", 0.0)
            risk_pct = _get_float(args, "risk", 2.0)
            stop_mode = args.get("stopmode", "pct")
            stop_loss_pct = _get_float(args, "stop", 3.0)
            atr_period = _get_int(args, "atrperiod", 14)
            atr_mult = _get_float(args, "atrmult", 3.0)
            take_profit_pct = _get_float(args, "tp", 0.0)
            trail_mult = _get_float(args, "trail", 0.0)
        except Exception as e:
            return None, {"error": "Некорректный параметр: %s" % e}, 400

        result = run_backtest_donchian(candles, starting_balance=balance,
                                       donchian_period=donchian_period,
                                       risk_pct=risk_pct,
                                       stop_loss_pct=stop_loss_pct,
                                       take_profit_pct=take_profit_pct,
                                       stop_mode=stop_mode, atr_period=atr_period,
                                       atr_mult=atr_mult, trail_mult=trail_mult,
                                       atr_filter_period=atr_filter_period,
                                       atr_filter_mult=atr_filter_mult,
                                       fee_pct=fee_pct, slippage_pct=slippage_pct,
                                       interval_ms=interval_ms)

        dc_upper, dc_lower, dc_middle = compute_donchian(candles, donchian_period)
        dc_atr = compute_atr(candles, atr_period)
        result["indicators"] = {
            "dc_upper": [round(v, 2) if v is not None else None for v in dc_upper],
            "dc_lower": [round(v, 2) if v is not None else None for v in dc_lower],
            "dc_middle": [round(v, 2) if v is not None else None for v in dc_middle],
            "atr": [round(v, 4) if v is not None else None for v in dc_atr],
        }
    elif strategy == "reversal":
        try:
            rsi_period = _get_int(args, "rsiperiod", 14)
            oversold = _get_float(args, "oversold", 30.0)
            exit_rsi = _get_float(args, "exitrsi", 70.0)
            vol_filter_period = _get_int(args, "volfilt", 20)
            vol_filter_mult = _get_float(args, "volfm", 0.0)
            risk_pct = _get_float(args, "risk", 2.0)
            stop_mode = args.get("stopmode", "pct")
            stop_loss_pct = _get_float(args, "stop", 3.0)
            atr_period = _get_int(args, "atrperiod", 14)
            atr_mult = _get_float(args, "atrmult", 3.0)
            take_profit_pct = _get_float(args, "tp", 0.0)
            trail_mult = _get_float(args, "trail", 0.0)
            trend_ema_period = _get_int(args, "trendema", 0)
            trend_rsi_period = _get_int(args, "trendrsi", 0)
            regime_mode = args.get("regime", "off")
            if regime_mode not in ("off", "adx", "ema"):
                regime_mode = "off"
            regime_adx_period = _get_int(args, "regimeadxp", 14)
            regime_adx_threshold = _get_float(args, "regimeadxt", 25.0)
            regime_ema_period = _get_int(args, "regimeemap", 200)
            regime_ema_lookback = _get_int(args, "regimeemalb", 20)
        except Exception as e:
            return None, {"error": "Некорректный параметр: %s" % e}, 400

        result = run_backtest_reversal(candles, starting_balance=balance,
                                       rsi_period=rsi_period, oversold=oversold,
                                       exit_rsi=exit_rsi, risk_pct=risk_pct,
                                       stop_loss_pct=stop_loss_pct,
                                       take_profit_pct=take_profit_pct,
                                       stop_mode=stop_mode, atr_period=atr_period,
                                       atr_mult=atr_mult, trail_mult=trail_mult,
                                       vol_filter_period=vol_filter_period,
                                       vol_filter_mult=vol_filter_mult,
                                       trend_ema_period=trend_ema_period,
                                       trend_rsi_period=trend_rsi_period,
                                       regime_mode=regime_mode,
                                       regime_adx_period=regime_adx_period,
                                       regime_adx_threshold=regime_adx_threshold,
                                       regime_ema_period=regime_ema_period,
                                       regime_ema_lookback=regime_ema_lookback,
                                       fee_pct=fee_pct, slippage_pct=slippage_pct,
                                       interval_ms=interval_ms)

        result["indicators"] = {
            "rsi": [round(v, 2) if v is not None else None for v in compute_rsi(closes, rsi_period)],
        }
    elif strategy == "classic":
        try:
            trend_ema_period = _get_int(args, "trendema", 50)
            pattern = args.get("pattern", "engulfing")
            if pattern not in ("engulfing", "hammer", "morning", "any"):
                pattern = "engulfing"
            pullback_ema_period = _get_int(args, "pullback", 0)
            risk_pct = _get_float(args, "risk", 2.0)
            stop_mode = args.get("stopmode", "pct")
            stop_loss_pct = _get_float(args, "stop", 3.0)
            atr_period = _get_int(args, "atrperiod", 14)
            atr_mult = _get_float(args, "atrmult", 3.0)
            take_profit_pct = _get_float(args, "tp", 0.0)
            trail_mult = _get_float(args, "trail", 0.0)
        except Exception as e:
            return None, {"error": "Некорректный параметр: %s" % e}, 400

        result = run_backtest_classic(candles, starting_balance=balance,
                                      trend_ema_period=trend_ema_period,
                                      pattern=pattern,
                                      pullback_ema_period=pullback_ema_period,
                                      risk_pct=risk_pct,
                                      stop_loss_pct=stop_loss_pct,
                                      take_profit_pct=take_profit_pct,
                                      stop_mode=stop_mode, atr_period=atr_period,
                                      atr_mult=atr_mult, trail_mult=trail_mult,
                                      fee_pct=fee_pct, slippage_pct=slippage_pct,
                                      interval_ms=interval_ms)

        ema_line = compute_ema(closes, trend_ema_period) if trend_ema_period and trend_ema_period > 0 else None
        result["indicators"] = {
            "ema_trend": [round(v, 2) if v is not None else None for v in ema_line] if ema_line else None,
        }
    else:
        try:
            fast = _get_int(args, "fast", 10)
            slow = _get_int(args, "slow", 30)
            trend = _get_int(args, "trend", 0)
            stop_loss_pct = _get_float(args, "stop", 0.0)
            take_profit_pct = _get_float(args, "tp", 0.0)
        except Exception as e:
            return None, {"error": "Некорректный параметр: %s" % e}, 400

        result = run_backtest_sma(candles, fast_period=fast, slow_period=slow,
                                  starting_balance=balance, trend_period=trend,
                                  stop_loss_pct=stop_loss_pct,
                                  take_profit_pct=take_profit_pct,
                                  fee_pct=fee_pct, slippage_pct=slippage_pct,
                                  interval_ms=interval_ms)

        fast_ma = sma(closes, fast)
        slow_ma = sma(closes, slow)
        trend_ma = sma(closes, trend) if trend and trend > 0 else None
        result["indicators"] = {
            "fast_ma": [round(v, 2) if v is not None else None for v in fast_ma],
            "slow_ma": [round(v, 2) if v is not None else None for v in slow_ma],
            "trend_ma": [round(v, 2) if v is not None else None for v in trend_ma] if trend_ma else None,
        }

    return result, None, 200


def _run_backtest_from_args(args):
    """Общий запуск бэктеста из query-параметров запроса (одна пара).
    Возвращает (result, error, status)."""
    try:
        symbol = args.get("symbol", "BTCUSDT")
        interval = args.get("interval", "1h")
        strategy = args.get("strategy", "sma")
        if strategy not in STRATEGIES:
            return None, {"error": "Неизвестная стратегия: %s" % strategy}, 400
        limit = _get_int(args, "limit", 500)
        balance = _get_float(args, "balance", 1000)
        fee_pct = _get_float(args, "fee", 0.1)
        slippage_pct = _get_float(args, "slip", 0.05)
        start_ms = _date_to_ms(args.get("start", ""))
        end_ms = _date_to_ms(args.get("end", ""), end_of_day=True)
        interval_ms = interval_to_ms(interval)
    except Exception as e:
        return None, {"error": "Некорректный параметр: %s" % e}, 400

    try:
        candles = get_klines_cached(symbol, interval, limit=limit,
                                    start_time=start_ms, end_time=end_ms)
    except Exception as e:
        return None, {"error": "Не удалось получить данные с Binance: %s" % e}, 500
    if not candles:
        return None, {"error": "Не удалось получить данные с Binance"}, 500

    return _run_strategy_on_candles(candles, symbol, args, balance,
                                    fee_pct, slippage_pct, interval_ms)


def merge_equity_curves(curves):
    """Сшивает несколько кривых капитала (списки {time, equity}) в одну,
    суммируя капитал по каждому моменту времени (carry-forward для пропусков)."""
    all_times = sorted({p["time"] for c in curves for p in c})
    merged = []
    last_eq = [None] * len(curves)
    idx = [0] * len(curves)
    for t in all_times:
        total = 0.0
        for i, curve in enumerate(curves):
            while idx[i] < len(curve) and curve[idx[i]]["time"] <= t:
                last_eq[i] = curve[idx[i]]["equity"]
                idx[i] += 1
            if last_eq[i] is not None:
                total += last_eq[i]
        merged.append({"time": t, "equity": round(total, 2)})
    return merged


def run_portfolio_backtest(symbol_candles, args, balance, fee_pct,
                           slippage_pct, interval_ms):
    """Запускает стратегию на нескольких парах одновременно.
    Капитал делится поровну между парами, кривые капитала сшиваются по времени.
    Возвращает (result, error, status)."""
    n = len(symbol_candles)
    if n == 0:
        return None, {"error": "Не выбрано ни одной пары"}, 400
    sub_balance = balance / n
    results = {}
    trades = []
    for symbol, candles in symbol_candles.items():
        res, error, status = _run_strategy_on_candles(
            candles, symbol, args, sub_balance, fee_pct, slippage_pct, interval_ms)
        if error:
            return None, error, status
        results[symbol] = res
        for t in res["trades"]:
            tagged = dict(t)
            tagged["symbol"] = symbol
            trades.append(tagged)
    trades.sort(key=lambda t: t["time"])

    equity_curve = merge_equity_curves([r["equity_curve"] for r in results.values()])
    benchmark_curve = merge_equity_curves([r["benchmark_curve"] for r in results.values()])
    final_balance = equity_curve[-1]["equity"] if equity_curve else balance
    agg = build_result(trades, equity_curve, [], balance, final_balance, interval_ms)
    agg["benchmark_curve"] = benchmark_curve
    if benchmark_curve:
        bench_pct = round((benchmark_curve[-1]["equity"] / balance - 1) * 100, 2) if balance else 0.0
        agg["stats"]["benchmark_return_pct"] = bench_pct
        agg["stats"]["excess_return_pct"] = round(agg["stats"]["total_return_pct"] - bench_pct, 2)
    agg["per_symbol"] = [
        {"symbol": s, "stats": r["stats"]} for s, r in results.items()
    ]
    return agg, None, 200


def portfolio_walkforward_optimize(symbol_candles_list, strategy, train_bars=400,
                                   test_bars=100, balance=1000.0, fee_pct=0.1,
                                   slippage_pct=0.05, interval_ms=3600000):
    """Walk-forward по портфелю: на каждом окне параметры подбираются на
    train-окнах ВСЕХ пар одновременно (суммарная оценка), затем проверяются
    на OOS-окнах всех пар. Так видно, держится ли преимущество при
    одновременной торговле несколькими парами."""
    if not symbol_candles_list:
        return {"folds": [], "error": "Не выбрано ни одной пары"}
    n = min(len(c) for c in symbol_candles_list)
    if n < train_bars + 2 * test_bars:
        return {"folds": [], "error": "Недостаточно данных: нужно минимум %d баров (train %d + 2*test %d), получено %d. Увеличьте количество свечей или уменьшите окна." % (
            train_bars + 2 * test_bars, train_bars, test_bars, n)}
    step = test_bars
    folds = []
    start = 0
    n_symbols = len(symbol_candles_list)
    sub_balance = balance / n_symbols
    while start + train_bars + test_bars <= n:
        train_windows = [c[start:start + train_bars] for c in symbol_candles_list]
        test_windows = [c[start + train_bars:start + train_bars + test_bars]
                        for c in symbol_candles_list]

        best_params = None
        best_score = -1e18
        for params in WF_GRIDS[strategy]:
            score = 0.0
            for train in train_windows:
                res = _run_strategy(train, strategy, params, sub_balance,
                                    fee_pct, slippage_pct, interval_ms)
                score += _score_params(res)
            if score > best_score:
                best_score = score
                best_params = params
        if best_params is None:
            best_params = WF_GRIDS[strategy][0]

        # OOS на всех парах с выбранными параметрами
        oos_curves = []
        oos_trades = 0
        oos_per_symbol = []
        for test in test_windows:
            res = _run_strategy(test, strategy, best_params, sub_balance,
                                fee_pct, slippage_pct, interval_ms)
            oos_curves.append(res["equity_curve"])
            oos_trades += res["stats"]["total_trades"]
            oos_per_symbol.append(res["stats"]["total_return_pct"])
        merged = merge_equity_curves(oos_curves)
        oos_return_pct = round((merged[-1]["equity"] / balance - 1) * 100, 2) if merged else 0.0
        tmp = build_result([], merged, [], balance,
                           merged[-1]["equity"] if merged else balance, interval_ms)
        folds.append({
            "fold": len(folds) + 1,
            "train_start": train_windows[0][0]["time"],
            "train_end": train_windows[0][-1]["time"],
            "test_start": test_windows[0][0]["time"],
            "test_end": test_windows[0][-1]["time"],
            "params": best_params,
            "oos_return_pct": oos_return_pct,
            "oos_drawdown_pct": tmp["stats"]["max_drawdown_pct"],
            "oos_sharpe": tmp["stats"]["sharpe_ratio"],
            "oos_trades": oos_trades,
            "oos_per_symbol": oos_per_symbol,
        })
        start += step

    if not folds:
        return {"folds": [], "error": "Недостаточно данных для walk-forward по портфелю"}

    compounded = 1.0
    for f in folds:
        compounded *= (1 + f["oos_return_pct"] / 100.0)
    total_oos_return_pct = (compounded - 1) * 100
    avg_sharpe = sum(f["oos_sharpe"] for f in folds) / len(folds)
    positive_folds = sum(1 for f in folds if f["oos_return_pct"] > 0)
    total_trades = sum(f["oos_trades"] for f in folds)

    return {
        "folds": folds,
        "summary": {
            "folds": len(folds),
            "total_oos_return_pct": round(total_oos_return_pct, 2),
            "avg_oos_sharpe": round(avg_sharpe, 2),
            "positive_folds": positive_folds,
            "total_oos_trades": total_trades,
            "train_bars": train_bars,
            "test_bars": test_bars,
            "symbols": len(symbol_candles_list),
        },
    }


@app.route("/api/ticker")
def api_ticker():
    """Живая лента тикеров 5 пар (цена + 24h %). Кэш 15 сек, публичный."""
    return jsonify({"ok": True, "data": get_ticker_snapshot()})


@app.route("/api/backtest")
def api_backtest():
    result, error, status = _run_backtest_from_args(request.args)
    if error:
        return jsonify(error), status
    return jsonify(result)


def _run_portfolio_backtest_from_args(args):
    """Общая логика портфельного бэктеста из параметров запроса:
    парсинг, загрузка свечей по каждой паре, запуск стратегии.
    Возвращает (result, error, status)."""
    try:
        symbols_raw = args.get("symbols",
                               "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,DOGEUSDT")
        symbols = [s.strip().upper() for s in symbols_raw.split(",") if s.strip()]
        if not symbols:
            return None, {"error": "Не выбрано ни одной пары"}, 400
        interval = args.get("interval", "1h")
        strategy = args.get("strategy", "sma")
        if strategy not in STRATEGIES:
            return None, {"error": "Неизвестная стратегия: %s" % strategy}, 400
        limit = _get_int(args, "limit", 500)
        balance = _get_float(args, "balance", 1000)
        fee_pct = _get_float(args, "fee", 0.1)
        slippage_pct = _get_float(args, "slip", 0.05)
        start_ms = _date_to_ms(args.get("start", ""))
        end_ms = _date_to_ms(args.get("end", ""), end_of_day=True)
        interval_ms = interval_to_ms(interval)
    except Exception as e:
        return None, {"error": "Некорректный параметр: %s" % e}, 400

    symbol_candles = {}
    for symbol in symbols:
        try:
            candles = get_klines_cached(symbol, interval, limit=limit,
                                        start_time=start_ms, end_time=end_ms)
        except Exception as e:
            return None, {"error": "Не удалось получить данные %s: %s" % (symbol, e)}, 500
        if not candles:
            return None, {"error": "Не удалось получить данные %s" % symbol}, 500
        symbol_candles[symbol] = candles

    result, error, status = run_portfolio_backtest(
        symbol_candles, args, balance, fee_pct, slippage_pct, interval_ms)
    if error:
        return None, error, status
    result["symbols"] = symbols
    return result, None, 200


@app.route("/api/portfolio")
def api_portfolio():
    result, error, status = _run_portfolio_backtest_from_args(request.args)
    if error:
        return jsonify(error), status
    return jsonify(result)


@app.route("/api/portfolio_walkforward")
def api_portfolio_walkforward():
    try:
        symbols_raw = request.args.get("symbols",
                                       "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,DOGEUSDT")
        symbols = [s.strip().upper() for s in symbols_raw.split(",") if s.strip()]
        if not symbols:
            return jsonify({"error": "Не выбрано ни одной пары"}), 400
        interval = request.args.get("interval", "1h")
        strategy = request.args.get("strategy", "sma")
        if strategy not in STRATEGIES:
            return jsonify({"error": "Неизвестная стратегия: %s" % strategy}), 400
        balance = _get_float(request.args, "balance", 1000)
        fee_pct = _get_float(request.args, "fee", 0.1)
        slippage_pct = _get_float(request.args, "slip", 0.05)
        train_bars = _get_int(request.args, "train", 400)
        test_bars = _get_int(request.args, "test", 100)
        start_ms = _date_to_ms(request.args.get("start", ""))
        end_ms = _date_to_ms(request.args.get("end", ""), end_of_day=True)
        interval_ms = interval_to_ms(interval)
        needed = train_bars + 2 * test_bars
        limit = max(_get_int(request.args, "limit", 1000), min(needed, 1000))
    except Exception as e:
        return jsonify({"error": "Некорректный параметр: %s" % e}), 400

    symbol_candles_list = []
    for symbol in symbols:
        try:
            candles = get_klines_cached(symbol, interval, limit=limit,
                                        start_time=start_ms, end_time=end_ms)
        except Exception as e:
            return jsonify({"error": "Не удалось получить данные %s: %s" % (symbol, e)}), 500
        if not candles:
            return jsonify({"error": "Не удалось получить данные %s" % symbol}), 500
        symbol_candles_list.append(candles)

    result = portfolio_walkforward_optimize(
        symbol_candles_list, strategy, train_bars=train_bars, test_bars=test_bars,
        balance=balance, fee_pct=fee_pct, slippage_pct=slippage_pct,
        interval_ms=interval_ms)
    if "error" in result:
        return jsonify(result), 400
    result["symbols"] = symbols
    return jsonify(result)


@app.route("/api/portfolio_montecarlo")
def api_portfolio_montecarlo():
    """Monte Carlo по сделкам портфеля: прогоняет портфельный бэктест
    на всех выбранных парах, собирает объединённый набор P&L% закрытых
    сделок и оценивает разброс итогового баланса (bootstrap с возвращением)."""
    try:
        iterations = _get_int(request.args, "iterations", 2000)
    except Exception as e:
        return jsonify({"error": "Некорректный параметр: %s" % e}), 400

    result, error, status = _run_portfolio_backtest_from_args(request.args)
    if error:
        return jsonify(error), status

    closed = [t for t in result["trades"] if "pnl" in t]
    mc = monte_carlo_trades(closed, starting_balance=result["stats"]["starting_balance"],
                            iterations=iterations)
    if "error" in mc:
        return jsonify(mc), 400
    mc["stats"] = result["stats"]
    mc["symbols"] = result["symbols"]
    return jsonify(mc)


@app.route("/api/walkforward")
def api_walkforward():
    try:
        symbol = request.args.get("symbol", "BTCUSDT")
        interval = request.args.get("interval", "1h")
        strategy = request.args.get("strategy", "sma")
        if strategy not in STRATEGIES:
            return jsonify({"error": "Неизвестная стратегия: %s" % strategy}), 400
        balance = _get_float(request.args, "balance", 1000)
        fee_pct = _get_float(request.args, "fee", 0.1)
        slippage_pct = _get_float(request.args, "slip", 0.05)
        train_bars = _get_int(request.args, "train", 400)
        test_bars = _get_int(request.args, "test", 100)
        start_ms = _date_to_ms(request.args.get("start", ""))
        end_ms = _date_to_ms(request.args.get("end", ""), end_of_day=True)
        interval_ms = interval_to_ms(interval)
        # Для осмысленного walk-forward нужно минимум train + 2*test баров;
        # если в поле limit мало — автоматически запрашиваем больше.
        needed = train_bars + 2 * test_bars
        limit = max(_get_int(request.args, "limit", 1000), min(needed, 1000))
    except Exception as e:
        return jsonify({"error": "Некорректный параметр: %s" % e}), 400

    try:
        candles = get_klines_cached(symbol, interval, limit=limit,
                                    start_time=start_ms, end_time=end_ms)
    except Exception as e:
        return jsonify({"error": "Не удалось получить данные с Binance: %s" % e}), 500
    if not candles:
        return jsonify({"error": "Не удалось получить данные с Binance"}), 500

    result = walkforward_optimize(candles, strategy, train_bars=train_bars,
                                  test_bars=test_bars, balance=balance,
                                  fee_pct=fee_pct, slippage_pct=slippage_pct,
                                  interval_ms=interval_ms)
    if "error" in result:
        return jsonify(result), 400
    return jsonify(result)


@app.route("/api/montecarlo")
def api_montecarlo():
    try:
        iterations = _get_int(request.args, "iterations", 2000)
    except Exception as e:
        return jsonify({"error": "Некорректный параметр: %s" % e}), 400

    result, error, status = _run_backtest_from_args(request.args)
    if error:
        return jsonify(error), status

    closed = [t for t in result["trades"] if "pnl" in t]
    mc = monte_carlo_trades(closed, starting_balance=result["stats"]["starting_balance"],
                            iterations=iterations)
    if "error" in mc:
        return jsonify(mc), 400
    mc["stats"] = result["stats"]
    return jsonify(mc)


@app.route("/api/paper_state")
def api_paper_state():
    """Состояние журнала: сделки + метрики + MC-коридор + чек-листы Gate."""
    try:
        balance = _get_float(request.args, "balance", 1000)
        fee = _get_float(request.args, "fee", 0.1)
        iterations = _get_int(request.args, "iterations", 2000)
        fill = request.args.get("fill", "0") == "1"
        match = request.args.get("match", "0") == "1"
    except Exception as e:
        return jsonify({"error": "Некорректный параметр: %s" % e}), 400

    trades = paper_list_trades()
    metrics = paper_metrics(trades, starting_balance=balance, fee_pct=fee)
    if "error" in metrics:
        # Пустой журнал — не ошибка запроса: возвращаем нейтральную структуру,
        # чтобы фронтенд показал пустое состояние без красной ошибки.
        return jsonify({"trades": trades, "metrics": None, "corridor": None,
                        "window_probs": [],
                        "gates": {"gate1": [], "gate2": [],
                                   "gate1_passed": False, "gate2_passed": False,
                                   "verdict": "Журнал пуст: добавьте первую сделку"},
                        "verdict": "Журнал пуст: добавьте первую сделку",
                        "error": metrics["error"]})

    pnl = metrics["pnl_pcts"]
    corridor = monte_carlo_corridor(pnl, starting_balance=balance,
                                    iterations=iterations)
    p10_breach = False
    if corridor:
        eq = metrics["equity_curve"]
        for i, p10 in enumerate(corridor["10"]):
            if i + 1 < len(eq) and eq[i + 1] < p10:
                p10_breach = True
                break

    window_probs = []
    if len(pnl) >= 5:
        for start in range(0, len(pnl), 20):
            window = pnl[start:start + 20]
            if len(window) < 5:
                continue
            wmc = monte_carlo_trades(
                [{"pnl_pct": p} for p in window],
                starting_balance=balance, iterations=min(iterations, 1000))
            if "error" not in wmc:
                window_probs.append(wmc["prob_profit_pct"])

    gates = paper_gate_checklist(metrics, corridor, len(pnl), p10_breach,
                                 window_probs, fill, match)
    return jsonify({"trades": trades, "metrics": metrics,
                    "corridor": corridor, "window_probs": window_probs,
                    "gates": gates, "verdict": gates["verdict"]})


@app.route("/api/paper_trade", methods=["POST"])
def api_paper_add_trade():
    body = request.get_json(silent=True) or {}
    date = str(body.get("date", "")).strip()
    symbol = str(body.get("symbol", "BTCUSDT")).strip().upper()
    try:
        entry = float(body.get("entry"))
        exit_price = float(body.get("exit"))
        signal = body.get("signal")
        signal = float(signal) if signal not in (None, "") else None
        latency = body.get("latency")
        latency = float(latency) if latency not in (None, "") else None
    except (TypeError, ValueError):
        return jsonify({"error": "Цены должны быть числами"}), 400
    if not date:
        return jsonify({"error": "Укажите дату закрытия сделки (ГГГГ-ММ-ДД)"}), 400
    if entry <= 0 or exit_price <= 0:
        return jsonify({"error": "Цены входа и выхода должны быть больше нуля"}), 400
    trade_id = paper_add_trade(date, symbol, entry, exit_price, signal,
                               latency, str(body.get("note", "")))
    return jsonify({"id": trade_id, "ok": True})


@app.route("/api/paper_delete", methods=["POST"])
def api_paper_delete():
    body = request.get_json(silent=True) or {}
    try:
        trade_id = int(body.get("id"))
    except (TypeError, ValueError):
        return jsonify({"error": "Некорректный id"}), 400
    ok = paper_delete_trade(trade_id)
    return jsonify({"ok": ok})


@app.route("/api/paper_clear", methods=["POST"])
def api_paper_clear():
    paper_clear_trades()
    return jsonify({"ok": True})


@app.route("/api/watchlist")
def api_watchlist():
    return jsonify({"slots": watchlist_list()})


@app.route("/api/watchlist_add", methods=["POST"])
def api_watchlist_add():
    body = request.get_json(silent=True) or {}
    symbol = (body.get("symbol") or "").strip().upper()
    interval = (body.get("interval") or "1h").strip()
    strategy = (body.get("strategy") or "sma").strip()
    params = body.get("params") or {}
    if not symbol:
        return jsonify({"error": "Не указана пара"}), 400
    if strategy not in STRATEGIES:
        return jsonify({"error": "Неизвестная стратегия: %s" % strategy}), 400
    if not isinstance(params, dict):
        return jsonify({"error": "params должен быть объектом"}), 400
    try:
        interval_to_ms(interval)
    except ValueError:
        return jsonify({"error": "Неизвестный таймфрейм: %s" % interval}), 400
    try:
        balance = float(body.get("balance", 1000))
        fee_pct = float(body.get("fee_pct", 0.1))
        slippage_pct = float(body.get("slippage_pct", 0.05))
    except (TypeError, ValueError):
        return jsonify({"error": "Некорректный balance/fee_pct/slippage_pct"}), 400
    slot_id = watchlist_add(symbol, interval, strategy, params,
                            balance=balance, fee_pct=fee_pct, slippage_pct=slippage_pct)
    return jsonify({"ok": True, "id": slot_id})


@app.route("/api/watchlist_remove", methods=["POST"])
def api_watchlist_remove():
    body = request.get_json(silent=True) or {}
    try:
        slot_id = int(body.get("id"))
    except (TypeError, ValueError):
        return jsonify({"error": "Некорректный id"}), 400
    ok = watchlist_remove(slot_id)
    return jsonify({"ok": ok})


@app.route("/api/command_center")
def api_command_center():
    slots = watchlist_list()
    statuses = [compute_slot_status(slot) for slot in slots]
    open_positions = [s for s in statuses if s.get("in_position")]
    errors = [s for s in statuses if s.get("error")]
    return jsonify({
        "slots": statuses,
        "summary": {
            "total_slots": len(slots),
            "open_positions": len(open_positions),
            "errors": len(errors),
        },
        "log": recent_signal_log(100),
    })


# ---------------------------------------------------------------------------
# AI Ассистент: агент (циклы), карточки пар, конфликты позиций, чат
# ---------------------------------------------------------------------------
#
# Идея (как у "AI Торговый ассистент", но на нашем стеке):
#  - АГЕНТ: на каждый ЗАПУЩЕННЫЙ слот командного центра прогоняет walk-forward
#    на свежих данных, берёт лучшие параметры и логирует «цикл #N»
#    с изменениями — ровно как в логе коллеги (stopLossPct +1.5, ...).
#  - КАРТОЧКИ ПАР: статус running/stopped, P&L, win rate, стратегия.
#  - КОНФЛИКТЫ: если две стратегии открыли сделку на одной паре одного
#    кошелька — предупреждение и блокировка новых входов до согласования.
#  - ЧАТ: rule-based разбор команд (без внешнего LLM-ключа) поверх наших API.

AGENT_STRATEGY_LABELS = {
    "sma": "SMA Crossover",
    "chaos": "Chaos: Аллигатор+Фракталы+AO",
    "donchian": "Donchian: канал + ATR",
    "reversal": "Reversal: RSI + ATR",
    "classic": "Classic: Мэрфи+Нисон+Швагер",
}

# Ключи WF-сетки -> ключи UI слота (чтобы цикл применял подобранные
# параметры в правильных именах, и слот продолжал корректно считаться).
GRID_TO_UI_KEYS = {
    "sma": {},
    "chaos": {"mouth": "mouthfilt"},
    "donchian": {},
    "reversal": {"rsi": "rsiperiod"},  # volfm — это множитель и в сетке, и в слоте (identity)
    "classic": {"ema": "trendema", "pat": "pattern", "pull": "pullback"},
}

AGENT_DEFAULT_PARAMS = {
    "sma": {"fast": "10", "slow": "30", "trend": "0", "stop": "0", "tp": "0"},
    "chaos": {"risk": "2", "stop": "3", "mouthfilt": "0.0",
               "exitline": "lips", "stopmode": "pct", "atrperiod": "14",
               "atrmult": "3.0", "trail": "0", "tp": "0"},
    "donchian": {"channel": "20"},
    "reversal": {"rsiperiod": "14", "oversold": "30", "exitrsi": "70",
                  "volfilt": "20", "volfm": "1.0", "trendema": "0",
                  "trendrsi": "50", "risk": "2", "stop": "3"},
    "classic": {"trendema": "50", "pattern": "engulfing", "pullback": "0",
                 "risk": "2", "stop": "3"},
}


def _ensure_agent_schema(conn):
    conn.execute(
        """CREATE TABLE IF NOT EXISTS agent_cycles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cycle_num INTEGER NOT NULL,
            ts TEXT NOT NULL,
            summary TEXT NOT NULL,
            details_json TEXT NOT NULL
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS agent_state (
            slot_id INTEGER PRIMARY KEY,
            running INTEGER NOT NULL DEFAULT 0,
            profit_target REAL,
            last_cycle INTEGER,
            updated_at TEXT
        )"""
    )
    conn.commit()


def _agent_setting(slot_id, key, value):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_agent_schema(conn)
        cols = {"running": "running", "profit_target": "profit_target",
                "last_cycle": "last_cycle"}
        col = cols.get(key)
        if col is None:
            return
        cur = conn.execute(
            "SELECT 1 FROM agent_state WHERE slot_id=?", (slot_id,)).fetchone()
        if cur:
            conn.execute(
                "UPDATE agent_state SET %s=?, updated_at=? WHERE slot_id=?" % col,
                (value, datetime.now(timezone.utc).isoformat(), slot_id))
        else:
            conn.execute(
                "INSERT INTO agent_state (slot_id, %s, updated_at) VALUES (?,?,?)" % col,
                (slot_id, value, datetime.now(timezone.utc).isoformat()))
        conn.commit()
    finally:
        conn.close()


def _agent_get(slot_id, key, default=None):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_agent_schema(conn)
        row = conn.execute(
            "SELECT running, profit_target, last_cycle FROM agent_state "
            "WHERE slot_id=?", (slot_id,)).fetchone()
        if not row:
            return default
        idx = {"running": 0, "profit_target": 1, "last_cycle": 2}[key]
        val = row[idx]
        return default if val is None else val
    finally:
        conn.close()


def agent_is_running(slot_id):
    return bool(_agent_get(slot_id, "running", 0))


def agent_set_running(slot_id, running):
    _agent_setting(slot_id, "running", 1 if running else 0)


def agent_profit_target(slot_id):
    return _agent_get(slot_id, "profit_target", None)


def agent_set_profit_target(slot_id, target):
    _agent_setting(slot_id, "profit_target", target)


def agent_log_cycle(cycle_num, summary, details):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_agent_schema(conn)
        conn.execute(
            "INSERT INTO agent_cycles (cycle_num, ts, summary, details_json) "
            "VALUES (?,?,?,?)",
            (cycle_num, datetime.now(timezone.utc).isoformat(), summary,
             json.dumps(details, ensure_ascii=False)))
        conn.commit()
    finally:
        conn.close()


def agent_recent_cycles(limit=30):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_agent_schema(conn)
        rows = conn.execute(
            "SELECT cycle_num, ts, summary, details_json FROM agent_cycles "
            "ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [{"cycle_num": r[0], "ts": r[1], "summary": r[2],
                 "details": json.loads(r[3])} for r in rows]
    finally:
        conn.close()


def _slot_params_for_strategy(strategy, params):
    """Приводит params слота к виду _run_strategy_on_candles (строковые ключи)."""
    p = dict(params or {})
    p.setdefault("strategy", strategy)
    for k in list(p.keys()):
        if isinstance(p[k], (int, float)):
            p[k] = str(p[k])
    return p


def run_agent_cycle(slot=None):
    """Один цикл агента: для каждого запущенного слота — свежий walk-forward,
    лучшие параметры, лог «Cycle #N» с изменениями (как у коллеги).
    Возвращает словарь с циклом и изменениями по слотам."""
    if global_pause_status():
        return {"error": "Торговля на паузе (Пульт) — снимите паузу, чтобы "
                          "запускать циклы агента."}
    slots = watchlist_list()
    targets = [slot] if slot is not None else [
        s for s in slots if agent_is_running(s["id"])]
    if not targets:
        return {"error": "Нет запущенных слотов — включите слот на карточке пар."}

    conn = sqlite3.connect(DB_PATH)
    try:
        row = conn.execute(
            "SELECT COALESCE(MAX(cycle_num),0)+1 FROM agent_cycles").fetchone()
        cycle_num = row[0]
    finally:
        conn.close()

    details = []
    for s in targets:
        symbol, interval, strategy = s["symbol"], s["interval"], s["strategy"]
        try:
            interval_ms = interval_to_ms(interval)
            candles = get_klines_cached(symbol, interval, limit=1000)
            wf = walkforward_optimize(candles, strategy, train_bars=400,
                                      test_bars=100, balance=s["balance"],
                                      fee_pct=s["fee_pct"],
                                      slippage_pct=s["slippage_pct"],
                                      interval_ms=interval_ms)
            if "error" in wf or not wf.get("folds"):
                details.append({"slot_id": s["id"], "symbol": symbol,
                                "strategy": strategy,
                                "status": "skip",
                                "note": wf.get("error", "нет данных")})
                continue
            # Лучшие параметры = последний фолд (самый свежий OOS)
            best = wf["folds"][-1]["params"]
            mapping = GRID_TO_UI_KEYS.get(strategy, {})
            ui_params = {mapping.get(k, k): v for k, v in best.items()}
            old = dict(s["params"] or {})
            changes = {}
            for k, v in ui_params.items():
                sv = str(old.get(k)) if old.get(k) is not None else None
                if sv != str(v):
                    changes[k] = {"from": sv, "to": v}
            # Применяем подобранные параметры к слоту (остальное сохраняем)
            merged = dict(old)
            merged.update({k: str(v) for k, v in ui_params.items()})
            watchlist_update_params(s["id"], merged)
            summary_f = wf["summary"]
            details.append({
                "slot_id": s["id"], "symbol": symbol, "strategy": strategy,
                "status": "ok", "params": ui_params, "changes": changes,
                "oos_return_pct": summary_f.get("total_oos_return_pct"),
                "oos_trades": summary_f.get("total_oos_trades"),
                "positive_folds": summary_f.get("positive_folds"),
                "folds": summary_f.get("folds"),
            })
            _agent_setting(s["id"], "last_cycle", cycle_num)
        except Exception as e:
            details.append({"slot_id": s["id"], "symbol": symbol,
                            "strategy": strategy, "status": "error",
                            "note": str(e)})

    ok_count = sum(1 for d in details if d.get("status") == "ok")
    summary = "Cycle #%d complete — %d/%d слотов" % (
        cycle_num, ok_count, len(targets))
    agent_log_cycle(cycle_num, summary, details)
    return {"cycle_num": cycle_num, "summary": summary, "details": details}


def _conflict_text(symbol, slots):
    names = ", ".join("🐺 %s %s" % (s["symbol"], AGENT_STRATEGY_LABELS.get(
        s["strategy"], s["strategy"])) for s in slots)
    return ("Конфликт позиций на %s: одновременно открыты сделки у %s. "
            "На SPOT-кошельке это ломает учёт — закройте лишние позиции "
            "вручную." % (symbol, names))


def detect_position_conflicts(statuses):
    """Две и более стратегии с ОТКРЫТОЙ позицией на одной паре = конфликт."""
    by_symbol = {}
    for st in statuses:
        if st.get("error") or not st.get("in_position"):
            continue
        by_symbol.setdefault(st["symbol"], []).append(st)
    conflicts = []
    for symbol, slots in by_symbol.items():
        if len(slots) >= 2:
            conflicts.append({"symbol": symbol,
                              "text": _conflict_text(symbol, slots),
                              "slots": [{"id": s["id"],
                                          "strategy": s["strategy"]}
                                         for s in slots]})
    return conflicts


def agent_state_payload():
    """Карточки пар + лог циклов + конфликты (для вкладки «AI Ассистент»)."""
    slots = watchlist_list()
    statuses = [compute_slot_status(s) for s in slots]
    conflicts = detect_position_conflicts(statuses)
    recent = agent_recent_cycles(1)
    cards = []
    for s, st in zip(slots, statuses):
        trades = st.get("total_trades", 0)
        stats = st.get("stats") or {}
        wins = stats.get("wins", 0)
        cards.append({
            "id": s["id"], "symbol": st.get("symbol", s["symbol"]),
            "interval": s["interval"], "strategy": s["strategy"],
            "strategy_label": AGENT_STRATEGY_LABELS.get(
                s["strategy"], s["strategy"]),
            "running": agent_is_running(s["id"]),
            "in_position": st.get("in_position", False),
            "unrealized_pct": st.get("unrealized_pct"),
            "price": st.get("price"),
            "total_trades": trades,
            "win_rate_pct": round(wins / trades * 100, 1) if trades else None,
            "total_return_pct": stats.get("total_return_pct"),
            "profit_target": agent_profit_target(s["id"]),
            "last_cycle": _agent_get(s["id"], "last_cycle"),
            "error": st.get("error"),
        })
    return {
        "cards": cards,
        "conflicts": conflicts,
        "cycles": agent_recent_cycles(30),
        "paused": global_pause_status(),
        "summary": {
            "total_slots": len(cards),
            "running": sum(1 for c in cards if c["running"]),
            "open_positions": sum(1 for c in cards if c["in_position"]),
            "conflicts": len(conflicts),
            "cycles_total": recent[0]["cycle_num"] if recent else 0,
            "paused": global_pause_status(),
        },
    }


# --- Чат: rule-based разбор команд (без внешнего LLM-ключа) ---

ASSISTANT_HELP = (
    "Я — торговый ассистент. Умею:\n"
    "• «Создай BTC тренд-стратегию» — добавить слот в командный центр\n"
    "• «Запусти цикл» / «Запусти агента» — прогнать walk-forward по слотам\n"
    "• «Статус агента» — карточки пар, циклы, конфликты\n"
    "• «Покажи баланс» — метрики бумажного журнала и Gate-вердикт\n"
    "• «Прогони walk-forward BTC» — WF по конкретной паре\n"
    "• «Конфликты» — проверить конфликты позиций\n"
    "• «Помощь» — этот список."
)


_STRATEGY_KEYWORDS = [
    ("classic", ["классик", "мэрфи", "мерфи", "нисон", "швагер", "свечн"]),
    ("reversal", ["reversal", "разворот", "rsi"]),
    ("donchian", ["дончиан", "donchian", "канал"]),
    ("chaos", ["хаос", "chaos", "аллигатор"]),
    ("sma", ["sma", "кроссовер", "тренд", "скользящ"]),
]


def _detect_symbol(text):
    for base in ("BTC", "ETH", "SOL", "BNB", "DOGE", "XRP"):
        if base.lower() in text.lower():
            return base + "USDT"
    return None


def _detect_strategy(text):
    low = text.lower()
    for strat, words in _STRATEGY_KEYWORDS:
        for w in words:
            if w in low:
                return strat
    return None


def _fmt_pct(v):
    return ("%+.2f%%" % v) if v is not None else "—"


def assistant_respond(message):
    """Rule-based чат: команда -> действие -> текст ответа."""
    text = (message or "").strip()
    low = text.lower()
    if not text:
        return ASSISTANT_HELP

    if any(k in low for k in ("помощь", "help", "что умеешь", "команды")):
        return ASSISTANT_HELP

    if "конфликт" in low:
        st = agent_state_payload()
        if not st["conflicts"]:
            return "✅ Конфликтов позиций нет — все открытые позиции согласованы."
        return "🚨 Найдено конфликтов: %d\n\n%s" % (
            len(st["conflicts"]),
            "\n".join("• " + c["text"] for c in st["conflicts"]))

    if "запусти" in low and any(k in low for k in ("цикл", "агент", "агента", "ассистент", "бота", "бот")):
        res = run_agent_cycle()
        if "error" in res:
            return "⚠️ " + res["error"]
        lines = ["**" + res["summary"] + "**"]
        for d in res["details"]:
            if d.get("status") != "ok":
                lines.append("➤ %s-%s: %s" % (d["symbol"], d["strategy"],
                                                d.get("note", "пропущен")))
                continue
            ch = d.get("changes", {})
            if ch:
                parts = ["%s %s→%s" % (k, v["from"], v["to"])
                         for k, v in ch.items()]
                lines.append("➤ %s-%s: %s · OOS %s (%d сд.)" % (
                    d["symbol"], d["strategy"], ", ".join(parts),
                    _fmt_pct(d["oos_return_pct"]), d["oos_trades"]))
            else:
                lines.append("➤ %s-%s: параметры без изменений · OOS %s" % (
                    d["symbol"], d["strategy"],
                    _fmt_pct(d["oos_return_pct"])))
        return "\n".join(lines)

    if "статус" in low or "агент" in low:
        st = agent_state_payload()
        lines = ["**Статус агента**",
                 "Слотов: %d · Запущено: %d · Открытых позиций: %d · Конфликтов: %d"
                 % (st["summary"]["total_slots"], st["summary"]["running"],
                    st["summary"]["open_positions"],
                    st["summary"]["conflicts"])]
        for c in st["cards"]:
            status = "🟢 running" if c["running"] else "⏸ stopped"
            line = "%s %s · %s · %s" % (c["symbol"], status,
                                          c["strategy_label"],
                                          _fmt_pct(c["total_return_pct"]))
            if c["win_rate_pct"] is not None:
                line += " · %s%% WR" % c["win_rate_pct"]
            lines.append(line)
        if st["cycles"]:
            lines.append("\nПоследний: %s" % st["cycles"][0]["summary"])
        return "\n".join(lines)

    if "баланс" in low or "бумаг" in low:
        trades = paper_list_trades()
        m = paper_metrics(trades, starting_balance=1000.0, fee_pct=0.1)
        if "error" in m:
            return "Журнал бумаги пуст — добавьте первую сделку или запустите бота в режиме paper."
        return ("**Бумажный журнал**\n"
                "Баланс: $%.2f (%s)\nСделок: %d · Win rate: %s%%\n"
                "Средняя сделка: %s · Profit Factor: %s\n"
                "Просадка: %s" % (
                    m["final_balance"], _fmt_pct(m["total_return_pct"]),
                    m["total_trades"], m["win_rate_pct"],
                    _fmt_pct(m["avg_trade_pct"]),
                    m["profit_factor"], _fmt_pct(m["max_drawdown_pct"])))

    if "walk" in low or "walk-forward" in low or "валк" in low:
        symbol = _detect_symbol(text) or "BTCUSDT"
        strategy = _detect_strategy(text) or "reversal"
        try:
            candles = get_klines_cached(symbol, "1h", limit=1000)
            wf = walkforward_optimize(candles, strategy, train_bars=400,
                                      test_bars=100, balance=1000.0,
                                      fee_pct=0.1, slippage_pct=0.05,
                                      interval_ms=3_600_000)
            if "error" in wf:
                return "⚠️ " + wf["error"]
            s = wf["summary"]
            return ("**Walk-forward %s · %s**\n"
                    "OOS доходность: %s · фолдов: %d (плюс %d)\n"
                    "Сделок OOS: %d" % (
                        symbol, AGENT_STRATEGY_LABELS.get(
                            strategy, strategy), _fmt_pct(
                            s["total_oos_return_pct"]), s["folds"],
                        s["positive_folds"], s["total_oos_trades"]))
        except Exception as e:
            return "⚠️ Ошибка: %s" % e

    if any(k in low for k in ("создай", "добавь слот", "новая стратегия")):
        symbol = _detect_symbol(text) or "BTCUSDT"
        strategy = _detect_strategy(text) or "sma"
        params = AGENT_DEFAULT_PARAMS[strategy]
        slot_id = watchlist_add(symbol, "1h", strategy, params)
        return ("✅ Добавил слот: %s · %s · %s\n"
                "Параметры: %s\n\n"
                "Включите его на карточке пар и запустите цикл — "
                "агент подберёт параметры walk-forward'ом." % (
                    symbol, AGENT_STRATEGY_LABELS[strategy],
                    json.dumps(params, ensure_ascii=False), slot_id))

    return ("Я не понял команду. Попробуйте:\n" + ASSISTANT_HELP)


@app.route("/api/assistant", methods=["POST"])
def api_assistant():
    body = request.get_json(silent=True) or {}
    reply = assistant_respond(body.get("message", ""))
    return jsonify({"reply": reply})


@app.route("/api/agent_state")
def api_agent_state():
    return jsonify(agent_state_payload())


@app.route("/api/agent_cycle", methods=["POST"])
def api_agent_cycle():
    body = request.get_json(silent=True) or {}
    slot_id = body.get("slot_id")
    if slot_id is not None:
        slot = next((s for s in watchlist_list() if s["id"] == int(slot_id)),
                    None)
        if slot is None:
            return jsonify({"error": "Слот не найден"}), 404
        res = run_agent_cycle(slot=slot)
    else:
        res = run_agent_cycle()
    if "error" in res:
        return jsonify(res), 400
    return jsonify(res)


@app.route("/api/agent_toggle", methods=["POST"])
def api_agent_toggle():
    body = request.get_json(silent=True) or {}
    try:
        slot_id = int(body.get("slot_id"))
        running = bool(body.get("running"))
    except (TypeError, ValueError):
        return jsonify({"error": "Некорректный запрос"}), 400
    slot = next((s for s in watchlist_list() if s["id"] == slot_id), None)
    if slot is None:
        return jsonify({"error": "Слот не найден"}), 404
    agent_set_running(slot_id, running)
    return jsonify({"ok": True, "running": running})


@app.route("/api/agent_goal", methods=["POST"])
def api_agent_goal():
    body = request.get_json(silent=True) or {}
    try:
        slot_id = int(body.get("slot_id"))
        target = float(body.get("profit_target")) if body.get("profit_target") else None
    except (TypeError, ValueError):
        return jsonify({"error": "Некорректный запрос"}), 400
    slot = next((s for s in watchlist_list() if s["id"] == slot_id), None)
    if slot is None:
        return jsonify({"error": "Слот не найден"}), 404
    agent_set_profit_target(slot_id, target)
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# Пульт: глобальная пауза торговли (блокирует новые входы везде)
# ---------------------------------------------------------------------------

def global_pause_status():
    """True — торговля на паузе (новые входы заблокированы во всех слотах
    и в live_bot). Открытые позиции не закрываются — только входы."""
    return _get_setting("global_pause", "0") == "1"


def set_global_pause(paused):
    """Включает/снимает глобальную паузу + пишет событие в журнал аудита.
    Вызывается и из роутов, и напрямую (live_bot/тесты), поэтому IP берём
    только при наличии request-контекста."""
    _set_setting("global_pause", "1" if paused else "0")
    audit_log("pause_%s" % ("on" if paused else "off"),
              "торговля %s" % ("на паузе" if paused else "разрешена"),
              client_ip() if has_request_context() else "")


# ---------------------------------------------------------------------------
# Пресеты стратегий («Мои стратегии»): сохранить проверенную конфигурацию
# ---------------------------------------------------------------------------

def _ensure_presets_schema(conn):
    conn.execute(
        """CREATE TABLE IF NOT EXISTS strategy_presets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            symbol TEXT NOT NULL,
            interval TEXT NOT NULL,
            strategy TEXT NOT NULL,
            params_json TEXT NOT NULL,
            balance REAL NOT NULL DEFAULT 1000,
            fee_pct REAL NOT NULL DEFAULT 0.1,
            slippage_pct REAL NOT NULL DEFAULT 0.05,
            created_at TEXT NOT NULL) """
    )
    # Миграция для БД, созданных до добавления колонок баланса/комиссий:
    # ALTER TABLE не умеет ADD COLUMN IF NOT EXISTS, поэтому проверяем PRAGMA.
    # После CREATE TABLE IF NOT EXISTS таблица гарантированно существует.
    cols = {r[1] for r in conn.execute(
        "PRAGMA table_info(strategy_presets)").fetchall()}
    for col, ddl in (("balance", "REAL NOT NULL DEFAULT 1000"),
                     ("fee_pct", "REAL NOT NULL DEFAULT 0.1"),
                     ("slippage_pct", "REAL NOT NULL DEFAULT 0.05")):
        if col not in cols:
            conn.execute("ALTER TABLE strategy_presets "
                         "ADD COLUMN %s %s" % (col, ddl))
    conn.commit()


def preset_save(name, symbol, interval, strategy, params,
                balance=1000.0, fee_pct=0.1, slippage_pct=0.05):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_presets_schema(conn)
        cur = conn.execute(
            "INSERT INTO strategy_presets (name, symbol, interval, strategy, "
            "params_json, balance, fee_pct, slippage_pct, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (name, symbol, interval, strategy, json.dumps(params),
             float(balance), float(fee_pct), float(slippage_pct),
             datetime.now(timezone.utc).isoformat()))
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def preset_list():
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_presets_schema(conn)
        rows = conn.execute(
            "SELECT id, name, symbol, interval, strategy, params_json, "
            "balance, fee_pct, slippage_pct, created_at "
            "FROM strategy_presets ORDER BY id DESC").fetchall()
        return [{"id": r[0], "name": r[1], "symbol": r[2], "interval": r[3],
                 "strategy": r[4], "params": json.loads(r[5]),
                 "balance": r[6], "fee_pct": r[7], "slippage_pct": r[8],
                 "created_at": r[9]} for r in rows]
    finally:
        conn.close()


def preset_delete(preset_id):
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_presets_schema(conn)
        cur = conn.execute(
            "DELETE FROM strategy_presets WHERE id=?", (int(preset_id),))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def preset_apply(preset_id):
    """Создаёт слот командного центра из сохранённого пресета (с его
    балансом/комиссиями, чтобы слот в точности повторял проверенный прогон).
    Возвращает id нового слота или None, если пресет не найден."""
    preset = next((p for p in preset_list() if p["id"] == int(preset_id)),
                  None)
    if preset is None:
        return None
    return watchlist_add(preset["symbol"], preset["interval"],
                         preset["strategy"], preset["params"],
                         balance=preset.get("balance", 1000.0),
                         fee_pct=preset.get("fee_pct", 0.1),
                         slippage_pct=preset.get("slippage_pct", 0.05))


@app.route("/api/global_pause")
def api_global_pause_get():
    return jsonify({"paused": global_pause_status()})


@app.route("/api/global_pause", methods=["POST"])
def api_global_pause_set():
    body = request.get_json(silent=True) or {}
    paused = bool(body.get("paused"))
    set_global_pause(paused)
    return jsonify({"ok": True, "paused": paused})


@app.route("/api/presets")
def api_presets_list():
    return jsonify({"presets": preset_list()})


@app.route("/api/presets", methods=["POST"])
def api_presets_save():
    body = request.get_json(silent=True) or {}
    name = str(body.get("name", "")).strip()
    symbol = str(body.get("symbol", "BTCUSDT")).strip()
    interval = str(body.get("interval", "1h")).strip()
    strategy = str(body.get("strategy", "sma")).strip()
    params = body.get("params") or {}
    if not name:
        return jsonify({"error": "Укажите имя пресета"}), 400
    try:
        balance = float(body.get("balance", 1000.0))
        fee_pct = float(body.get("fee_pct", 0.1))
        slippage_pct = float(body.get("slippage_pct", 0.05))
    except (TypeError, ValueError):
        return jsonify({"error": "Некорректные баланс/комиссии"}), 400
    preset_id = preset_save(name, symbol, interval, strategy, params,
                            balance=balance, fee_pct=fee_pct,
                            slippage_pct=slippage_pct)
    audit_log("preset_saved", "%s · %s" % (name, symbol), client_ip())
    return jsonify({"ok": True, "id": preset_id})


@app.route("/api/presets_delete", methods=["POST"])
def api_presets_delete():
    body = request.get_json(silent=True) or {}
    try:
        preset_id = int(body.get("id"))
    except (TypeError, ValueError):
        return jsonify({"error": "Некорректный id пресета"}), 400
    if not preset_delete(preset_id):
        return jsonify({"error": "Пресет не найден"}), 404
    audit_log("preset_deleted", "id=%s" % preset_id, client_ip())
    return jsonify({"ok": True})


@app.route("/api/presets_apply", methods=["POST"])
def api_presets_apply():
    body = request.get_json(silent=True) or {}
    try:
        preset_id = int(body.get("id"))
    except (TypeError, ValueError):
        return jsonify({"error": "Некорректный id пресета"}), 400
    slot_id = preset_apply(preset_id)
    if slot_id is None:
        return jsonify({"error": "Пресет не найден"}), 404
    return jsonify({"ok": True, "slot_id": slot_id})


INDEX_HTML = """<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<title>Skoll Trading — терминал алготрейдинга</title>
<link rel="icon" type="image/svg+xml" href="/static/favicon.svg">
<link rel="manifest" href="/manifest.json">
<meta name="theme-color" content="#0b0e14">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-title" content="Skoll">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="description" content="Терминал алготрейдинга: бэктесты, walk-forward, Monte Carlo, портфель, бумажная торговля и торговый агент.">
<link rel="apple-touch-icon" href="/static/icon-180.png">
<script src="/static/chart.umd.min.js"></script>
<script>
  if (!window.Chart) {
    document.write('<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.0/chart.umd.min.js"><\\/script>');
  }
</script>
<style>
  :root {
    --bg:#0b0e14; --bg-panel:#141a26; --bg-panel-2:#161a20; --bg-soft:#232833;
    --border:#232a3d; --border-soft:#2a2f38;
    --text:#e6e6e6; --text-dim:#9aa0a6; --text-faint:#6b7280;
    --accent:#3b82f6; --accent-2:#8b5cf6; --accent-cyan:#06b6d4;
    --ok:#22c55e; --danger:#ef4444; --warn:#f59e0b;
    --radius:14px; --radius-sm:10px; --gap:12px;
    --shadow:0 4px 20px rgba(0,0,0,.35);
  }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--text); font-family:-apple-system, Segoe UI, Arial, sans-serif; }
  ::-webkit-scrollbar { width:10px; } ::-webkit-scrollbar-thumb { background:var(--border-soft); border-radius:6px; }

  /* Layout: цветная боковая панель + контент */
  .layout { display:flex; min-height:100vh; }
  .sidebar {
    width:264px; flex-shrink:0; padding:20px 14px; display:flex; flex-direction:column; gap:18px;
    position:sticky; top:0; height:100vh; overflow-y:auto;
    background:linear-gradient(180deg,#141a2e 0%, #1c1642 55%, #131b31 100%);
    border-right:1px solid #232a3d;
    transition:width .22s ease, padding .22s ease;
  }
  .sidebar.collapsed { width:68px; padding:20px 9px; }
  .sidebar.collapsed .brand-text,
  .sidebar.collapsed .nav-label,
  .sidebar.collapsed .side-title,
  .sidebar.collapsed .strat-name,
  .sidebar.collapsed .strat-hint,
  .sidebar.collapsed .logout-label { display:none; }
  .sidebar.collapsed .brand { justify-content:center; padding:2px 0 14px; }
  .sidebar.collapsed .brand-logo { width:36px; height:36px; font-size:18px; }
  .sidebar.collapsed .tab-btn { justify-content:center; padding:11px 0; gap:0; }
  .sidebar.collapsed .nav-ico { width:auto; font-size:17px; }
  .sidebar.collapsed .strat-toggle { justify-content:center; padding:9px 0; }
  .sidebar.collapsed .strat-dot { width:10px; height:10px; }
  .sidebar.collapsed .switch { display:none; }
  .sidebar.collapsed .collapse-btn { justify-content:center; padding:8px 0; gap:0; }
  .brand { display:flex; align-items:center; gap:12px; padding:2px 4px 14px; border-bottom:1px solid rgba(255,255,255,.08); }
  .brand-logo {
    width:42px; height:42px; border-radius:12px; flex-shrink:0; font-size:22px;
    display:flex; align-items:center; justify-content:center;
    background:linear-gradient(135deg,#ff8c42,#f43f5e 55%,#8b5cf6);
    box-shadow:0 4px 18px rgba(244,63,94,.45), inset 0 1px 0 rgba(255,255,255,.25);
    animation:brand-glow 3.5s ease-in-out infinite;
  }
  @keyframes brand-glow {
    0%,100% { box-shadow:0 4px 18px rgba(244,63,94,.4), inset 0 1px 0 rgba(255,255,255,.25); }
    50% { box-shadow:0 4px 26px rgba(139,92,246,.65), inset 0 1px 0 rgba(255,255,255,.25); }
  }
  .login-card {
    width:370px; padding:30px 28px; border-radius:18px;
    background:rgba(18,22,32,.82); border:1px solid rgba(255,255,255,.1);
    backdrop-filter:blur(14px); -webkit-backdrop-filter:blur(14px);
    box-shadow:0 24px 70px rgba(0,0,0,.6);
  }
  .login-brand { display:flex; align-items:center; gap:14px; margin-bottom:16px; }
  .login-brand .brand-logo { width:52px; height:52px; font-size:28px; }
  .page-head { display:flex; align-items:center; justify-content:space-between; gap:18px; flex-wrap:wrap; }
  .page-head h1 { margin:0; }
  .ticker-strip { display:grid; grid-template-columns:repeat(auto-fit, minmax(150px, 1fr)); gap:10px; }
  .net-badge { display:none; align-items:center; gap:6px; font-size:11px; font-weight:600; letter-spacing:.4px; color:#fda4af; background:rgba(244,63,94,.12); border:1px solid rgba(244,63,94,.35); padding:4px 10px; border-radius:999px; white-space:nowrap; }
  .net-badge.show { display:inline-flex; }
  .net-badge .dot { width:7px; height:7px; border-radius:50%; background:#f43f5e; animation:brand-glow 1.6s infinite; }
  .ticker-chip {
    display:flex; align-items:center; gap:9px; padding:8px 13px; border-radius:12px;
    background:rgba(255,255,255,.05); border:1px solid rgba(255,255,255,.09);
    transition:border-color .2s ease, transform .2s ease;
  }
  .ticker-chip:hover { border-color:rgba(139,92,246,.5); transform:translateY(-2px); }
  .ticker-chip .t-sym { font-weight:700; color:#e6e6e6; font-size:13px; }
  .ticker-chip .t-price { font-family:Consolas, monospace; color:#fff; font-size:14px; }
  .ticker-chip .t-chg { font-size:12px; font-weight:600; padding:2px 7px; border-radius:7px; }
  .ticker-chip .t-chg.up { color:#4ade80; background:rgba(34,197,94,.14); }
  .ticker-chip .t-chg.down { color:#f87171; background:rgba(248,113,113,.14); }
  .ticker-chip .t-chg.flat { color:#9aa0a6; background:rgba(255,255,255,.07); }
  .brand h1 { font-size:17px; margin:0; color:#fff; }
  .brand .sub { font-size:11px; color:#9aa0a6; margin:2px 0 0; }
  .side-nav { display:flex; flex-direction:column; gap:6px; }
  .tab-btn {
    display:flex; align-items:center; gap:11px; width:100%; text-align:left;
    background:rgba(255,255,255,.04); color:#9aa0a6; border:1px solid transparent;
    padding:11px 14px; border-radius:10px; font-size:14px; cursor:pointer;
    transition:all .18s ease;
  }
  .tab-btn:hover { background:rgba(255,255,255,.09); color:#fff; transform:translateX(3px); }
  .tab-btn.active {
    background:linear-gradient(135deg, rgba(59,130,246,.28), rgba(139,92,246,.22));
    color:#fff; border-color:rgba(99,102,241,.55);
    box-shadow:0 4px 14px rgba(99,102,241,.28);
  }
  .nav-ico { font-size:16px; width:22px; text-align:center; }
  .side-title { font-size:11px; text-transform:uppercase; letter-spacing:.8px; color:#9aa0a6; padding:0 4px 8px; }
  .strat-toggles { display:flex; flex-direction:column; gap:8px; }
  .strat-toggle {
    display:flex; align-items:center; gap:10px; padding:9px 12px; border-radius:10px;
    background:rgba(255,255,255,.05); border:1px solid rgba(255,255,255,.08);
    cursor:pointer; user-select:none; transition:all .15s ease;
  }
  .strat-toggle:hover { background:rgba(255,255,255,.09); transform:translateX(3px); }
  .strat-dot { width:9px; height:9px; border-radius:50%; flex-shrink:0; }
  .strat-name { flex:1; font-size:13px; color:#d1d5db; }
  .switch { width:36px; height:20px; border-radius:20px; background:#2a2f38; position:relative; transition:background .2s ease; flex-shrink:0; }
  .switch.on { background:linear-gradient(135deg,#22c55e,#10b981); }
  .switch .knob { position:absolute; top:2px; left:2px; width:16px; height:16px; border-radius:50%; background:#fff; transition:left .2s ease; box-shadow:0 1px 3px rgba(0,0,0,.4); }
  .switch.on .knob { left:18px; }
  .logout { margin-top:auto; background:rgba(248,113,113,.12); color:#f87171; border:1px solid rgba(248,113,113,.25); }
  .logout:hover { background:rgba(248,113,113,.2); color:#fca5a5; }
  .pause-btn { margin-top:4px; background:rgba(34,197,94,.1); color:#4ade80; border:1px solid rgba(34,197,94,.3); position:relative; }
  .pause-btn:hover { background:rgba(34,197,94,.18); color:#86efac; }
  .pause-btn.paused { background:rgba(248,113,113,.14); color:#f87171; border:1px solid rgba(248,113,113,.4); animation:pulse-red 2s infinite; }
  .pause-btn.paused:hover { background:rgba(248,113,113,.22); color:#fca5a5; }
  @keyframes pulse-red { 0%,100%{box-shadow:0 0 0 rgba(248,113,113,0);} 50%{box-shadow:0 0 14px rgba(248,113,113,.35);} }
  .pause-dot { position:absolute; right:10px; top:50%; transform:translateY(-50%); width:8px; height:8px; border-radius:50%; background:#f87171; box-shadow:0 0 8px #f87171; }
  .mobile-topbar { display:none; }
  .side-overlay { display:none; }
  .collapse-btn { background:rgba(255,255,255,.06); color:#9aa0a6; border:1px solid rgba(255,255,255,.1); }
  .collapse-btn:hover { background:rgba(255,255,255,.12); color:#fff; }
  .switch.shake { animation:strat-shake .4s ease; }
  @keyframes strat-shake { 0%,100%{transform:translateX(0);} 25%{transform:translateX(-4px);} 75%{transform:translateX(4px);} }

  /* Мобильная версия: фиксированный drawer + верхняя панель с hamburger */
  @media (max-width: 900px) {
    .mobile-topbar {
      display:flex; align-items:center; gap:12px; position:sticky; top:0; z-index:70;
      background:#0e1220; border-bottom:1px solid #232a3d; padding:10px 14px;
    }
    .hamburger {
      background:none; border:none; padding:6px; display:flex; flex-direction:column; gap:4px;
      box-shadow:none; align-self:center; cursor:pointer;
    }
    .hamburger span { width:22px; height:2px; background:#e6e6e6; border-radius:2px; display:block; }
    .hamburger:hover span { background:#fff; }
    .mt-brand { color:#e6e6e6; font-size:15px; flex:1; }
    .mt-pause { font-size:16px; padding:6px 10px; border-radius:8px; background:rgba(34,197,94,.12); }
    .mt-pause.paused { background:rgba(248,113,113,.18); }
    .layout { display:block; }
    .sidebar {
      position:fixed; top:0; left:0; bottom:0; width:280px; z-index:80;
      height:100vh; overflow-y:auto; padding:20px 14px;
      transform:translateX(-105%); transition:transform .25s ease;
      border-right:1px solid #232a3d;
    }
    .sidebar.mobile-open { transform:translateX(0); box-shadow:0 0 40px rgba(0,0,0,.6); }
    .side-overlay.show { display:block; position:fixed; inset:0; background:rgba(0,0,0,.55); z-index:75; }
    .sidebar.collapsed { width:280px; padding:20px 14px; }
    .sidebar.collapsed .brand-text,
    .sidebar.collapsed .nav-label,
    .sidebar.collapsed .side-title,
    .sidebar.collapsed .strat-name,
    .sidebar.collapsed .strat-hint,
    .sidebar.collapsed .logout-label { display:inline; }
    .sidebar.collapsed .brand { justify-content:flex-start; }
    .sidebar.collapsed .tab-btn { justify-content:flex-start; gap:11px; padding:9px 12px; }
    .sidebar.collapsed .nav-ico { width:22px; font-size:16px; }
    .sidebar.collapsed .strat-toggle { justify-content:flex-start; padding:7px 10px; }
    .sidebar.collapsed .switch { display:block; }
    .sidebar.collapsed .collapse-btn { justify-content:flex-start; gap:11px; padding:9px 12px; }
    .side-nav { flex-direction:column; align-items:stretch; }
    .tab-btn { width:100%; }
    .strat-toggles { flex-direction:column; }
    .strat-toggle { width:100%; }
    .logout { margin-top:8px; }
    .content { padding:16px; }
    .controls { padding:12px; }
    .chart-box { height:260px; }
    .stats { grid-template-columns:repeat(auto-fill, minmax(130px, 1fr)); }
    .card { min-width:0; }
    .controls { grid-template-columns:1fr; }
    .strategy-group.active { grid-template-columns:1fr; }
    .ticker-strip { grid-template-columns:repeat(auto-fit, minmax(120px, 1fr)); }
    table { display:block; overflow-x:auto; white-space:nowrap; }
    #ai-cards { display:flex; flex-direction:column; }
    #ai-cards .card { width:100%; min-width:0; }
  }

  .content { flex:1; min-width:0; padding:24px 28px 40px; }
  h1 { font-size:22px; margin:0 0 6px; }
  .sub { color:#9aa0a6; margin-bottom:20px; font-size:13px; }
  .controls {
    display:grid; grid-template-columns:repeat(auto-fill, minmax(160px, 1fr));
    gap:12px; margin-bottom:20px; align-items:end;
    background:var(--bg-panel); border:1px solid var(--border); padding:16px; border-radius:var(--radius);
  }
  .controls .field { min-width:0; }
  .controls .field input, .controls .field select { width:100%; }
  .controls button { justify-self:start; }
  .controls-actions { display:flex; flex-wrap:wrap; align-items:center; gap:12px; }
  .controls-actions button { align-self:center; }
  .btn-emerald { background:linear-gradient(135deg,#34d399,#10b981) !important; box-shadow:0 3px 10px rgba(16,185,129,.3) !important; }
  #atr-fields, #dc-atr-fields, #rv-atr-fields, #cl-atr-fields,
  #rv-regime-adx-fields, #rv-regime-ema-fields { grid-column:1 / -1; }
  .field { display:flex; flex-direction:column; gap:4px; font-size:12px; color:var(--text-dim); min-width:0; }
  .field-group { display:flex; gap:12px; flex-wrap:wrap; }
  input, select {
    background:#0b0e14; border:1px solid #2a2f38; color:#e6e6e6;
    padding:8px 10px; border-radius:8px; font-size:14px; transition:border-color .15s ease;
  }
  input:focus, select:focus { outline:none; border-color:#3b82f6; box-shadow:0 0 0 2px rgba(59,130,246,.2); }
  input[type=date] { color-scheme: dark; }
  button {
    background:linear-gradient(135deg,#3b82f6,#2563eb); color:#fff; border:none;
    padding:10px 18px; border-radius:9px; font-size:14px; font-weight:500; cursor:pointer;
    align-self:flex-end; transition:all .18s ease; box-shadow:0 3px 10px rgba(59,130,246,.25);
  }
  button:hover { filter:brightness(1.12); transform:translateY(-1px); }
  button.secondary { background:#232a38; color:#9aa0a6; box-shadow:none; }
  button.secondary:hover { background:#2a3242; color:#e6e6e6; transform:none; }
  button:disabled { opacity:0.5; cursor:default; transform:none; }
  .stats { display:grid; grid-template-columns:repeat(auto-fill, minmax(140px, 1fr)); gap:12px; margin-bottom:20px; }
  .card {
    background:var(--bg-panel); border:1px solid var(--border); border-radius:var(--radius); padding:12px 16px;
    min-width:0; border-top:3px solid var(--accent); transition:transform .15s ease, border-color .15s ease;
  }
  .card:hover { transform:translateY(-2px); border-color:#3b82f6; }
  .card .label { font-size:11px; color:#9aa0a6; text-transform:uppercase; letter-spacing:.5px; }
  .card .value { font-size:18px; font-weight:600; margin-top:4px; }
  .positive { color:#22c55e; } .negative { color:#ef4444; }
  .chart-wrap { background:#141a26; border:1px solid #232a3d; border-radius:14px; padding:14px; margin-bottom:20px; }
  .chart-box { position:relative; height:340px; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { text-align:left; padding:8px 10px; border-bottom:1px solid #232a3d; }
  tr:hover td { background:rgba(255,255,255,.03); }
  th { color:#9aa0a6; font-weight:500; }
  .buy { color:#3b82f6; } .sell { color:#f59e0b; }
  #error { color:#ef4444; margin-bottom:12px; }
  #loading { color:#9aa0a6; margin-bottom:12px; }
  .strategy-group { display:none; }
  .strategy-group.active { display:grid; grid-template-columns:repeat(auto-fill, minmax(160px, 1fr)); gap:12px; align-items:end; }
  .strategy-group.active .field { min-width:0; }
  .strategy-group.active .field input, .strategy-group.active .field select { width:100%; }
  .panel { background:var(--bg-panel-2); border:1px solid var(--border); border-radius:var(--radius-sm); padding:14px; }
  h3 { margin:0 0 12px; font-size:15px; color:var(--text); display:flex; align-items:center; gap:8px; letter-spacing:.2px; }
  h3::before { content:''; width:3px; height:15px; border-radius:2px; background:linear-gradient(180deg, var(--accent), var(--accent-2)); flex-shrink:0; }
  th { font-size:11px; letter-spacing:.5px; }
  .btn-violet { background:linear-gradient(135deg,#a78bfa,#8b5cf6) !important; box-shadow:0 3px 10px rgba(139,92,246,.3) !important; }
  .btn-cyan { background:linear-gradient(135deg,#22d3ee,#06b6d4) !important; box-shadow:0 3px 10px rgba(6,182,212,.3) !important; }
  .btn-danger { background:linear-gradient(135deg,#f87171,#ef4444) !important; box-shadow:0 3px 10px rgba(239,68,68,.3) !important; }
  .btn-ghost { background:var(--bg-soft) !important; color:var(--text-dim) !important; box-shadow:none !important; }
  .badge { display:inline-block; background:#232a38; color:#9aa0a6; padding:2px 8px; border-radius:6px; font-size:11px; margin-left:6px; }
  .hint { color:#6b7280; font-size:12px; margin-top:2px; }
  .pf-label { display:flex; align-items:center; gap:5px; color:#e6e6e6; font-size:13px; cursor:pointer; background:#0b0e14; border:1px solid #2a2f38; padding:6px 10px; border-radius:8px; transition:border-color .15s ease; }
  .pf-label:hover { border-color:#06b6d4; }
  .pf-label input { accent-color:#06b6d4; }
  .ai-user { background:#1d4ed8; color:#fff; align-self:flex-end; padding:9px 12px; border-radius:12px 12px 2px 12px; margin:4px 0 4px auto; max-width:80%; }
  .ai-bot { background:#1f2638; color:#e6e6e6; align-self:flex-start; padding:9px 12px; border-radius:12px 12px 12px 2px; margin:4px auto 4px 0; max-width:90%; line-height:1.45; }
  #ai-chat { display:flex; flex-direction:column; }
</style>
</head>
<body>
  <div id="login-overlay" style="display:none; position:fixed; inset:0; z-index:999; align-items:center; justify-content:center; background:radial-gradient(900px 500px at 15% -10%, rgba(244,63,94,.22), transparent 60%), radial-gradient(800px 480px at 90% 110%, rgba(139,92,246,.25), transparent 60%), radial-gradient(600px 400px at 60% 120%, rgba(59,130,246,.15), transparent 60%), #0a0c12;">
    <div class="login-card">
      <div class="login-brand">
        <div class="brand-logo">🐺</div>
        <div>
          <h2 style="margin:0;">Skoll Trading</h2>
          <div class="sub" style="margin:2px 0 0;">Терминал алготрейдинга и бэктестов</div>
        </div>
      </div>
      <div class="sub" style="margin-bottom:16px;">Авторизация требуется для просмотра и управления API-ключами Binance.</div>
      <div class="field" style="margin-bottom:14px;">Пароль
        <input id="login-password" type="password" placeholder="Введите пароль" style="width:100%; box-sizing:border-box;">
      </div>
      <div id="login-error" style="color:#ef4444; font-size:13px; margin-bottom:10px;"></div>
      <button onclick="doLogin()" style="width:100%;">Войти</button>
      <div class="hint" style="margin-top:12px;">Пароль задаётся при запуске сервера переменной окружения DASH_PASSWORD.</div>
    </div>
  </div>
  <div class="mobile-topbar">
    <button class="hamburger" onclick="toggleMobileNav()" aria-label="Меню"><span></span><span></span><span></span></button>
    <div class="mt-brand">🐺 <b>Skoll Trading</b></div>
    <div class="mt-pause" id="mt-pause">⏸️</div>
  </div>
  <div class="side-overlay" id="side-overlay" onclick="toggleMobileNav()"></div>
  <div class="layout">
  <aside class="sidebar" id="sidebar">
    <div class="brand">
      <div class="brand-logo">🐺</div>
      <div class="brand-text">
        <h1>Skoll Trading</h1>
        <div class="sub">Терминал алготрейдинга</div>
      </div>
    </div>
    <nav class="side-nav">
      <button class="tab-btn active" id="tab-btn-backtest" onclick="switchTab('backtest')"><span class="nav-ico">🧪</span><span class="nav-label">Бэктест</span></button>
      <button class="tab-btn" id="tab-btn-presets" onclick="switchTab('presets')"><span class="nav-ico">📦</span><span class="nav-label">Пресеты</span></button>
      <button class="tab-btn" id="tab-btn-paper" onclick="switchTab('paper')"><span class="nav-ico">📒</span><span class="nav-label">Журнал бумаги</span></button>
      <button class="tab-btn" id="tab-btn-cc" onclick="switchTab('cc')"><span class="nav-ico">🎛️</span><span class="nav-label">Командный центр</span></button>
      <button class="tab-btn" id="tab-btn-keys" onclick="switchTab('keys')"><span class="nav-ico">🔑</span><span class="nav-label">Ключи API</span></button>
      <button class="tab-btn" id="tab-btn-telegram" onclick="switchTab('telegram')"><span class="nav-ico">✈️</span><span class="nav-label">Telegram</span></button>
      <button class="tab-btn" id="tab-btn-audit" onclick="switchTab('audit')"><span class="nav-ico">🛡️</span><span class="nav-label">Безопасность</span></button>
      <button class="tab-btn" id="tab-btn-ai" onclick="switchTab('ai')"><span class="nav-ico">🤖</span><span class="nav-label">AI Ассистент</span></button>
      <button class="tab-btn" id="tab-btn-checks" onclick="switchTab('checks')"><span class="nav-ico">🩺</span><span class="nav-label">Проверки</span></button>
    </nav>
    <button class="tab-btn pause-btn" id="btn-pause" onclick="pauseToggle()">
      <span class="nav-ico" id="pause-ico">⏸️</span><span class="nav-label" id="pause-label">Загружаю…</span>
      <span class="pause-dot" id="pause-dot" style="display:none;"></span>
    </button>
    <div>
      <div class="side-title">Активные стратегии</div>
      <div class="strat-toggles" id="strat-toggles"></div>
      <div class="hint strat-hint" style="padding:8px 4px 0;">Выключенные стратегии исчезнут из списков выбора</div>
    </div>
    <button class="tab-btn collapse-btn" id="btn-collapse" onclick="toggleSidebar()" title="Свернуть панель"><span class="nav-ico">◀</span><span class="nav-label">Свернуть</span></button>
    <button class="tab-btn logout" id="btn-logout" onclick="doLogout()"><span class="nav-ico">🚪</span><span class="logout-label">Выйти</span></button>
  </aside>
  <main class="content">
    <div class="page-head">
      <div>
        <h1>Skoll Trading</h1>
        <div class="sub">Терминал бэктестов и алготрейдинга на данных Binance. Сигналы исполняются на открытии следующего бара — без заглядывания в будущее.</div>
      </div>
      <div class="ticker-strip" id="ticker-strip" title="Цены Binance, 24h изменение"></div>
      <span class="net-badge" id="net-badge" title="Нет соединения — показываем кэш Skoll"><span class="dot"></span>Оффлайн</span>
    </div>

  <div id="tab-backtest">
  <div class="controls">
    <div class="field">Стратегия
      <select id="strategy" onchange="toggleStrategyFields()">
        <option value="sma">SMA Crossover</option>
        <option value="chaos">Chaos: Аллигатор+Фракталы+AO</option>
        <option value="donchian">Donchian: канал + ATR-фильтр</option>
        <option value="reversal">Reversal: RSI + волатильность</option>
        <option value="classic">Classic: Мэрфи+Нисон+Швагер</option>
      </select>
    </div>
    <div class="field">Пара
      <select id="symbol">
        <option value="BTCUSDT">BTC/USDT</option>
        <option value="ETHUSDT">ETH/USDT</option>
        <option value="SOLUSDT">SOL/USDT</option>
        <option value="BNBUSDT">BNB/USDT</option>
        <option value="DOGEUSDT">DOGE/USDT</option>
      </select>
    </div>
    <div class="field">Таймфрейм
      <select id="interval">
        <option value="15m">15 минут</option>
        <option value="1h" selected>1 час</option>
        <option value="4h">4 часа</option>
        <option value="1d">1 день</option>
      </select>
    </div>
    <div class="field">Кол-во свечей
      <input id="limit" type="number" value="500" min="60" max="1000">
      <div class="hint">если выбран период дат — игнорируется</div>
    </div>
    <div class="field">Стартовый баланс ($)
      <input id="balance" type="number" value="1000" min="10">
    </div>
    <div class="field">Комиссия (% на сделку)
      <input id="fee" type="number" value="0.1" min="0" max="5" step="0.05">
    </div>
    <div class="field">Проскальзывание (%)
      <input id="slip" type="number" value="0.05" min="0" max="5" step="0.05">
    </div>
    <div class="field">Начало периода
      <input id="start" type="date">
      <div class="hint">пусто — от последних N свечей</div>
    </div>
    <div class="field">Конец периода
      <input id="end" type="date">
      <div class="hint">пусто — сейчас</div>
    </div>
  </div>

  <div id="sma-fields" class="controls strategy-group active">
    <div class="field">Быстрая SMA
      <input id="fast" type="number" value="10" min="2" max="200">
    </div>
    <div class="field">Медленная SMA
      <input id="slow" type="number" value="30" min="3" max="400">
    </div>
    <div class="field">Фильтр тренда (SMA, 0=выкл)
      <input id="trend" type="number" value="0" min="0" max="500">
    </div>
    <div class="field">Стоп-лосс (%, 0=выкл)
      <input id="sma-stop" type="number" value="0" min="0" max="50" step="0.5">
    </div>
    <div class="field">Тейк-профит (%, 0=выкл)
      <input id="sma-tp" type="number" value="0" min="0" max="100" step="0.5">
    </div>
  </div>

  <div id="chaos-fields" class="controls strategy-group">
    <div class="field">Риск на сделку (%)
      <input id="risk" type="number" value="2" min="0.1" max="20" step="0.1">
    </div>
    <div class="field">Тип стоп-лосса
      <select id="stopmode" onchange="toggleStopModeFields()">
        <option value="pct">Фиксированный %</option>
        <option value="atr">По ATR</option>
      </select>
    </div>
    <div class="field">Стоп-лосс (%)
      <input id="chaos-stop" type="number" value="3" min="0.5" max="30" step="0.5">
    </div>
    <div id="atr-fields" style="display:none">
      <div class="field-group">
        <div class="field">ATR период
          <input id="atrperiod" type="number" value="14" min="2" max="100">
        </div>
        <div class="field">ATR множитель стопа
          <input id="atrmult" type="number" value="3" min="0.5" max="10" step="0.5">
        </div>
      </div>
    </div>
    <div class="field">Тейк-профит (%, 0=выкл)
      <input id="chaos-tp" type="number" value="0" min="0" max="100" step="0.5">
    </div>
    <div class="field">Трейлинг-стоп (x ATR, 0=выкл)
      <input id="trail" type="number" value="0" min="0" max="20" step="0.5">
    </div>
    <div class="field">Тройной экран: старший ТФ
      <select id="mtf">
        <option value="">Выключен</option>
        <option value="4h">4 часа</option>
        <option value="1d">1 день</option>
        <option value="1w">1 неделя</option>
      </select>
    </div>
    <div class="field">Мин. ширина пасти Аллигатора (%, 0=выкл)
      <input id="mouthfilt" type="number" value="0" min="0" max="10" step="0.1">
    </div>
    <div class="field">Линия выхода по сигналу
      <select id="exitline">
        <option value="lips">Lips (быстрая, больше сделок)</option>
        <option value="teeth">Teeth (медленнее, меньше шума)</option>
      </select>
    </div>
  </div>

  <div id="donchian-fields" class="controls strategy-group">
    <div class="field">Период канала (N баров)
      <input id="dc-channel" type="number" value="20" min="5" max="200">
      <div class="hint">вход при пробое максимума последних N закрытых баров</div>
    </div>
    <div class="field">ATR-фильтр: период
      <input id="dc-atrfilt" type="number" value="20" min="2" max="200">
    </div>
    <div class="field">ATR-фильтр: множитель (0=выкл)
      <input id="dc-atrfm" type="number" value="1.0" min="0" max="10" step="0.25">
      <div class="hint">вход только при ATR &gt; множитель × средний ATR — фильтрует ложные пробои</div>
    </div>
    <div class="field">Риск на сделку (%)
      <input id="dc-risk" type="number" value="2" min="0.1" max="20" step="0.1">
    </div>
    <div class="field">Тип стоп-лосса
      <select id="dc-stopmode" onchange="toggleStopModeFields()">
        <option value="pct">Фиксированный %</option>
        <option value="atr">По ATR</option>
      </select>
    </div>
    <div class="field">Стоп-лосс (%)
      <input id="dc-stop" type="number" value="3" min="0.5" max="30" step="0.5">
    </div>
    <div id="dc-atr-fields" style="display:none">
      <div class="field-group">
        <div class="field">ATR период
          <input id="dc-atrperiod" type="number" value="14" min="2" max="100">
        </div>
        <div class="field">ATR множитель стопа
          <input id="dc-atrmult" type="number" value="3" min="0.5" max="10" step="0.5">
        </div>
      </div>
    </div>
    <div class="field">Тейк-профит (%, 0=выкл)
      <input id="dc-tp" type="number" value="0" min="0" max="100" step="0.5">
    </div>
    <div class="field">Трейлинг-стоп (x ATR, 0=выкл)
      <input id="dc-trail" type="number" value="0" min="0" max="20" step="0.5">
    </div>
  </div>

  <div id="reversal-fields" class="controls strategy-group">
    <div class="field">RSI период
      <input id="rv-rsiperiod" type="number" value="14" min="2" max="50">
      <div class="hint">индекс относительной силы (Уайлдер)</div>
    </div>
    <div class="field">Перепроданность (RSI ниже)
      <input id="rv-oversold" type="number" value="30" min="5" max="50">
      <div class="hint">вход при развороте RSI вверх через этот уровень</div>
    </div>
    <div class="field">Перекупленность (RSI выше)
      <input id="rv-exitrsi" type="number" value="70" min="50" max="95">
      <div class="hint">выход по сигналу, когда отскок завершён</div>
    </div>
    <div class="field">Фильтр волатильности: период
      <input id="rv-volfilt" type="number" value="20" min="2" max="200">
    </div>
    <div class="field">Фильтр волатильности: множитель (0=выкл)
      <input id="rv-volfm" type="number" value="1.0" min="0" max="10" step="0.25">
      <div class="hint">вход только при ATR &gt; множитель × средний ATR — отсекает тихие боковики</div>
    </div>
    <div class="field">Тренд-фильтр: EMA период (0=выкл)
      <input id="rv-trendema" type="number" value="0" min="0" max="200">
      <div class="hint">вход только если EMA этого периода растёт (наклон ≥ 0) — не ловит падающий нож, но торгует боковики и отскоки. Мягче, чем «цена выше EMA»</div>
    </div>
    <div class="field">Тренд-фильтр RSI: период (0=выкл)
      <input id="rv-trendrsi" type="number" value="0" min="0" max="200">
      <div class="hint">не входить, пока RSI этого периода ниже 40 (устойчивый даунтренд). Мягче EMA-фильтров: в боковике RSI(50) держится выше 40, отскоки проходят</div>
    </div>
    <div class="field">Режимный фильтр (тренд vs боковик)
      <select id="rv-regime" onchange="toggleRegimeFields()">
        <option value="off">Выкл</option>
        <option value="adx">ADX + DI (не входить в сильный даунтренд)</option>
        <option value="ema">Наклон EMA (не входить в падающую EMA)</option>
      </select>
      <div class="hint">распознаёт рыночный режим: отсекает входы в устойчивом даунтренде, но оставляет торговлю в боковиках</div>
    </div>
    <div id="rv-regime-adx-fields" style="display:none">
      <div class="field-group">
        <div class="field">ADX период
          <input id="rv-regimeadxp" type="number" value="14" min="2" max="60">
        </div>
        <div class="field">ADX порог (выше = тренд)
          <input id="rv-regimeadxt" type="number" value="25" min="10" max="60" step="1">
        </div>
      </div>
      <div class="hint">не входить, пока ADX ≥ порога И DI- &gt; DI+ — устойчивый даунтренд; в боковике ADX низкий, входы проходят</div>
    </div>
    <div id="rv-regime-ema-fields" style="display:none">
      <div class="field-group">
        <div class="field">EMA период
          <input id="rv-regimeemap" type="number" value="200" min="20" max="500">
        </div>
        <div class="field">Окно наклона (баров)
          <input id="rv-regimeemalb" type="number" value="20" min="2" max="100">
        </div>
      </div>
      <div class="hint">не входить, пока EMA за это окно падает; в боковике EMA200 почти горизонтальна — входы проходят</div>
    </div>
    <div class="field">Риск на сделку (%)
      <input id="rv-risk" type="number" value="2" min="0.1" max="20" step="0.1">
    </div>
    <div class="field">Тип стоп-лосса
      <select id="rv-stopmode" onchange="toggleStopModeFields()">
        <option value="pct">Фиксированный %</option>
        <option value="atr">По ATR</option>
      </select>
    </div>
    <div class="field">Стоп-лосс (%)
      <input id="rv-stop" type="number" value="3" min="0.5" max="30" step="0.5">
    </div>
    <div id="rv-atr-fields" style="display:none">
      <div class="field-group">
        <div class="field">ATR период
          <input id="rv-atrperiod" type="number" value="14" min="2" max="100">
        </div>
        <div class="field">ATR множитель стопа
          <input id="rv-atrmult" type="number" value="3" min="0.5" max="10" step="0.5">
        </div>
      </div>
    </div>
    <div class="field">Тейк-профит (%, 0=выкл)
      <input id="rv-tp" type="number" value="0" min="0" max="100" step="0.5">
    </div>
    <div class="field">Трейлинг-стоп (x ATR, 0=выкл)
      <input id="rv-trail" type="number" value="0" min="0" max="20" step="0.5">
    </div>
  </div>

  <div id="classic-fields" class="controls strategy-group">
    <div class="field">Тренд-фильтр: EMA период (0=выкл)
      <input id="cl-trendema" type="number" value="50" min="0" max="500">
      <div class="hint">Мэрфи: вход только при цене выше EMA (тренд — твой друг), выход при пробое вниз</div>
    </div>
    <div class="field">Свечной паттерн входа
      <select id="cl-pattern">
        <option value="engulfing" selected>Бычье поглощение</option>
        <option value="hammer">Молот</option>
        <option value="morning">Утренняя звезда</option>
        <option value="any">Любой из трёх</option>
      </select>
      <div class="hint">Нисон: бычьи разворотные паттерны на закрытии бара</div>
    </div>
    <div class="field">Откат к EMA (0=выкл)
      <input id="cl-pullback" type="number" value="0" min="0" max="200">
      <div class="hint">вход только когда цена откатилась ниже этой EMA — покупать на откате в тренде</div>
    </div>
    <div class="field">Риск на сделку (%)
      <input id="cl-risk" type="number" value="2" min="0.1" max="20" step="0.1">
    </div>
    <div class="field">Тип стоп-лосса
      <select id="cl-stopmode" onchange="toggleStopModeFields()">
        <option value="pct">Фиксированный %</option>
        <option value="atr">По ATR</option>
      </select>
    </div>
    <div class="field">Стоп-лосс (%)
      <input id="cl-stop" type="number" value="3" min="0.5" max="30" step="0.5">
    </div>
    <div id="cl-atr-fields" style="display:none">
      <div class="field-group">
        <div class="field">ATR период
          <input id="cl-atrperiod" type="number" value="14" min="2" max="100">
        </div>
        <div class="field">ATR множитель стопа
          <input id="cl-atrmult" type="number" value="3" min="0.5" max="10" step="0.5">
        </div>
      </div>
    </div>
    <div class="field">Тейк-профит (%, 0=выкл)
      <input id="cl-tp" type="number" value="0" min="0" max="100" step="0.5">
    </div>
    <div class="field">Трейлинг-стоп (x ATR, 0=выкл)
      <input id="cl-trail" type="number" value="0" min="0" max="20" step="0.5">
    </div>
  </div>

  <div class="controls controls-actions">
    <button onclick="runBacktest()">Запустить бэктест</button>
    <button class="secondary btn-violet" onclick="runWalkForward()">Walk-forward</button>
    <button class="secondary btn-emerald" onclick="runMonteCarlo()">Monte Carlo</button>
    <button class="secondary" id="btn-trades-csv" onclick="exportTradesCSV()" disabled>Скачать сделки (CSV)</button>
    <button class="secondary" id="btn-equity-csv" onclick="exportEquityCSV()" disabled>Скачать кривую (CSV)</button>
  </div>
  <div class="controls" id="robust-params">
    <div class="field">Walk-forward: окно обучения (баров)
      <input id="wf-train" type="number" value="400" min="100" max="900" step="50">
      <div class="hint">Walk-forward перебирает параметры сам (SMA: 5–30/60–150, Chaos: риск 1–5%, стоп 2–5%, Donchian: канал 20–50, ATR-фильтр 0–1.5, Reversal: RSI 7–21, перепроданность 25–35, ATR-фильтр 0–1.5, RSI-фильтр тренда 0/50). EMA-тренд-фильтр и режимный фильтр из UI в walk-forward не участвуют. Тройной экран и SL/TP из UI не используются</div>
    </div>
    <div class="field">Walk-forward: окно теста (баров)
      <input id="wf-test" type="number" value="100" min="50" max="400" step="50">
    </div>
    <div class="field">Monte Carlo: итераций
      <input id="mc-iter" type="number" value="2000" min="100" max="10000" step="100">
      <div class="hint">Использует сделки последнего бэктеста (текущие параметры). Для Chaos P&amp;L — от позиции, а не всего баланса: оценка приблизительная</div>
    </div>
  </div>

  <div class="controls" id="portfolio-row">
    <div class="field">Портфель: пары (одна стратегия на всех)
      <div class="field-group">
        <label class="pf-label"><input type="checkbox" class="pf-sym" value="BTCUSDT" checked> BTC</label>
        <label class="pf-label"><input type="checkbox" class="pf-sym" value="ETHUSDT" checked> ETH</label>
        <label class="pf-label"><input type="checkbox" class="pf-sym" value="SOLUSDT" checked> SOL</label>
        <label class="pf-label"><input type="checkbox" class="pf-sym" value="BNBUSDT" checked> BNB</label>
        <label class="pf-label"><input type="checkbox" class="pf-sym" value="DOGEUSDT" checked> DOGE</label>
      </div>
      <div class="hint">капитал делится поровну между выбранными парами</div>
    </div>
    <button class="secondary btn-cyan" onclick="runPortfolio()">Портфель (бэктест)</button>
    <button class="secondary btn-cyan" onclick="runPortfolioWalkForward()">Портфель walk-forward</button>
    <button class="secondary btn-cyan" onclick="runPortfolioMonteCarlo()">Портфель Monte Carlo</button>
  </div>

  <div id="error"></div>
  <div id="loading"></div>

  <div class="stats" id="stats" style="display:none">
    <div class="card"><div class="label">Итоговый баланс</div><div class="value" id="s-final">-</div></div>
    <div class="card"><div class="label">Доходность</div><div class="value" id="s-return">-</div></div>
    <div class="card"><div class="label">Buy &amp; Hold</div><div class="value" id="s-bh">-</div></div>
    <div class="card"><div class="label">Превышение</div><div class="value" id="s-excess">-</div></div>
    <div class="card"><div class="label">Макс. просадка</div><div class="value" id="s-drawdown">-</div></div>
    <div class="card"><div class="label">Длит. просадки</div><div class="value" id="s-ddlen">-</div></div>
    <div class="card"><div class="label">Sharpe</div><div class="value" id="s-sharpe">-</div></div>
    <div class="card"><div class="label">Sortino</div><div class="value" id="s-sortino">-</div></div>
    <div class="card"><div class="label">Calmar</div><div class="value" id="s-calmar">-</div></div>
    <div class="card"><div class="label">CAGR</div><div class="value" id="s-cagr">-</div></div>
    <div class="card"><div class="label">Сделок</div><div class="value" id="s-trades">-</div></div>
    <div class="card"><div class="label">Win rate</div><div class="value" id="s-winrate">-</div></div>
    <div class="card"><div class="label">Profit factor</div><div class="value" id="s-pf">-</div></div>
    <div class="card"><div class="label">Средняя сделка</div><div class="value" id="s-avgtrade">-</div></div>
    <div class="card"><div class="label">Expectancy</div><div class="value" id="s-expect">-</div></div>
    <div class="card"><div class="label">Убытков подряд</div><div class="value" id="s-streak">-</div></div>
    <div class="card"><div class="label">Payoff ratio</div><div class="value" id="s-payoff">-</div></div>
    <div class="card"><div class="label">Келли (½, рекоменд.)</div><div class="value" id="s-kelly">-</div></div>
    <div class="card"><div class="label">Риск разорения</div><div class="value" id="s-ror">-</div></div>
  </div>

  <div class="chart-wrap" id="price-wrap" style="display:none">
    <div class="chart-box"><canvas id="priceChart"></canvas></div>
  </div>
  <div class="chart-wrap" id="equity-wrap" style="display:none">
    <div class="chart-box"><canvas id="equityChart"></canvas></div>
  </div>
  <div class="chart-wrap" id="dd-wrap" style="display:none">
    <div class="chart-box"><canvas id="drawdownChart"></canvas></div>
  </div>

  <div id="wf-wrap" style="display:none; margin-bottom:20px;">
    <h3>Walk-forward: вневыборочная проверка</h3>
    <div class="stats" id="wf-summary"></div>
    <div class="panel">
      <table>
        <thead><tr><th>Фолд</th><th>Обучение</th><th>Тест (OOS)</th><th>Лучшие параметры</th><th>OOS доходность</th><th>OOS просадка</th><th>OOS Sharpe</th><th>Сделок</th></tr></thead>
        <tbody id="wf-body"></tbody>
      </table>
    </div>
  </div>

  <div id="mc-wrap" style="display:none; margin-bottom:20px;">
    <h3>Monte Carlo: разброс возможных исходов</h3>
    <div class="stats" id="mc-summary"></div>
    <div class="chart-wrap">
      <div class="chart-box" style="height:300px;"><canvas id="mcChart"></canvas></div>
    </div>
  </div>

  <div id="pf-wrap" style="display:none; margin-bottom:20px;">
    <h3>Портфель: агрегированные метрики</h3>
    <div class="stats" id="pf-stats"></div>
    <div class="panel" style="margin-bottom:14px;">
      <table>
        <thead><tr><th>Пара</th><th>Доходность</th><th>Сделок</th><th>Win rate</th><th>Sharpe</th><th>Макс. просадка</th></tr></thead>
        <tbody id="pf-symbols-body"></tbody>
      </table>
    </div>
  </div>

  <div id="pf-wf-wrap" style="display:none; margin-bottom:20px;">
    <h3>Walk-forward портфеля: вневыборочная проверка</h3>
    <div class="stats" id="pf-wf-summary"></div>
    <div class="panel">
      <table>
        <thead><tr><th>Фолд</th><th>Тест (OOS)</th><th>Лучшие параметры</th><th>OOS доходность</th><th>OOS просадка</th><th>OOS Sharpe</th><th>Сделок</th></tr></thead>
        <tbody id="pf-wf-body"></tbody>
      </table>
    </div>
  </div>

  <div id="tables" style="display:none">
    <h3>Сделки</h3>
    <table>
      <thead><tr><th>Время</th><th>Тип</th><th>Пара</th><th>Цена</th><th>Кол-во</th><th>P&amp;L ($)</th><th>P&amp;L (%)</th><th>Причина</th></tr></thead>
      <tbody id="trades-body"></tbody>
    </table>
  </div>
  </div> <!-- /tab-backtest -->

  <div id="tab-paper" style="display:none">
    <h3>Журнал бумажной торговли</h3>
    <div class="sub">Вноси фактические сделки демо-счёта. Кривая капитала накладывается на MC-коридор (p5–p95), а чек-листы Gate 1/Gate 2 автоматически показывают, можно ли переходить на реальные деньги. Данные хранятся в klines_cache.db.</div>

    <div class="controls">
      <button class="secondary btn-violet" id="btn-rec-config" onclick="loadRecommendedConfig()">Загрузить рекомендованную конфигурацию</button>
      <div class="hint" style="align-self:center; max-width:420px;">Reversal, 5 пар, trendrsi=50, RSI 14/30/70, волатильность ×1.0 — настроит форму бэктеста и запустит портфельный прогон-ориентир.</div>
    </div>

    <div class="controls" id="paper-add-form">
      <div class="field">Дата закрытия
        <input id="pp-date" type="date">
      </div>
      <div class="field">Пара
        <select id="pp-symbol">
          <option value="BTCUSDT">BTC/USDT</option>
          <option value="ETHUSDT">ETH/USDT</option>
          <option value="SOLUSDT">SOL/USDT</option>
          <option value="BNBUSDT">BNB/USDT</option>
          <option value="DOGEUSDT">DOGE/USDT</option>
        </select>
      </div>
      <div class="field">Цена входа ($)
        <input id="pp-entry" type="number" step="any" min="0">
      </div>
      <div class="field">Цена выхода ($)
        <input id="pp-exit" type="number" step="any" min="0">
      </div>
      <div class="field">Цена сигнала ($, опц.)
        <input id="pp-signal" type="number" step="any" min="0">
        <div class="hint">для расчёта проскальзывания</div>
      </div>
      <div class="field">Задержка (сек, опц.)
        <input id="pp-latency" type="number" min="0">
        <div class="hint">время от сигнала до исполнения</div>
      </div>
      <div class="field">Заметка
        <input id="pp-note" type="text">
      </div>
      <button onclick="paperAddTrade()">Добавить сделку</button>
      <button class="secondary" onclick="paperClearAll()">Очистить журнал</button>
    </div>

    <div class="controls" id="paper-config">
      <div class="field">Стартовый баланс ($)
        <input id="pp-balance" type="number" value="1000" min="10">
      </div>
      <div class="field">Комиссия (%/сторона)
        <input id="pp-fee" type="number" value="0.1" min="0" step="0.05">
      </div>
      <div class="field">MC итераций
        <input id="pp-iter" type="number" value="2000" min="100" step="100">
      </div>
      <label class="pf-label"><input type="checkbox" id="pp-fill"> Заполняемость ≥95% (подтверждено)</label>
      <label class="pf-label"><input type="checkbox" id="pp-match"> Расхождение сигнал→вход ≤5% (подтверждено)</label>
      <button class="secondary" onclick="paperLoad()">Пересчитать</button>
    </div>

    <div id="paper-error"></div>
    <div id="paper-loading" style="color:#9aa0a6; margin-bottom:12px;"></div>

    <div id="pp-verdict" class="card" style="display:none; margin-bottom:16px; border-top-color:#8b5cf6; min-width:280px;">
      <div class="label">Вердикт Gate 1 / Gate 2</div>
      <div class="value" id="pp-verdict-text">-</div>
    </div>

    <div class="stats" id="pp-metrics" style="display:none"></div>

    <div class="chart-wrap" id="pp-chart-wrap" style="display:none">
      <h3>Кривая капитала журнала против MC-коридора (p5–p95)</h3>
      <div class="chart-box" style="height:340px;"><canvas id="ppChart"></canvas></div>
    </div>

    <div id="pp-gates" style="display:none; margin-bottom:20px;">
      <h3>Gate 1 — Инфраструктура (день ~30)</h3>
      <div class="panel" style="margin-bottom:14px;">
        <table>
          <thead><tr><th>Условие</th><th>Факт</th><th>Порог</th><th>Статус</th></tr></thead>
          <tbody id="pp-gate1-body"></tbody>
        </table>
      </div>
      <h3>Gate 2 — Результат (день ~60, минимум 40 сделок)</h3>
      <div class="panel">
        <table>
          <thead><tr><th>Условие</th><th>Факт</th><th>Порог</th><th>Статус</th></tr></thead>
          <tbody id="pp-gate2-body"></tbody>
        </table>
      </div>
    </div>

    <div class="panel">
      <h3>Сделки журнала (<span id="pp-count">0</span>)</h3>
      <table>
        <thead><tr><th>Дата</th><th>Пара</th><th>Вход</th><th>Выход</th><th>P&L %</th><th></th></tr></thead>
        <tbody id="pp-trades-body"></tbody>
      </table>
    </div>
  </div>

<div id="tab-presets" style="display:none">
    <h3>Пресеты стратегий</h3>
    <div class="sub">Сохраняйте проверенные конфигурации (пара, таймфрейм, стратегия,
      параметры) и разворачивайте их в командный центр в один клик. Пресеты берутся из
      текущих полей вкладки «Бэктест» — того, что вы только что прогнали.</div>
    <div class="controls">
      <div class="field">Имя пресета
        <input id="ps-name" type="text" placeholder="например, Reversal BTC 1h trendrsi=50">
      </div>
      <button onclick="presetSaveCurrent()">💾 Сохранить текущую конфигурацию</button>
      <button class="secondary" onclick="presetsLoad()">Обновить список</button>
    </div>
    <div id="ps-error" style="color:#ef4444; font-size:13px; margin-bottom:10px;"></div>
    <div id="ps-cards" style="display:grid; grid-template-columns:repeat(auto-fill, minmax(300px, 1fr)); gap:12px; margin-bottom:20px;"></div>
  </div>

  <div id="tab-cc" style="display:none">
    <div class="controls">
      <div class="field">Пара
        <input id="cc-symbol" type="text" value="BTCUSDT" placeholder="BTCUSDT">
      </div>
      <div class="field">Таймфрейм
        <select id="cc-interval">
          <option value="15m">15 мин</option>
          <option value="1h" selected>1 час</option>
          <option value="4h">4 часа</option>
          <option value="1d">1 день</option>
        </select>
      </div>
      <div class="field">Стратегия
        <select id="cc-strategy">
          <option value="sma">SMA Crossover</option>
          <option value="chaos">Chaos: Аллигатор+Фракталы+AO</option>
          <option value="donchian">Donchian: канал+ATR</option>
          <option value="reversal">Reversal: RSI+ATR</option>
          <option value="classic">Classic: Мэрфи+Нисон+Швагер</option>
        </select>
      </div>
      <div class="field">Стартовый баланс слота ($)
        <input id="cc-balance" type="number" value="1000" min="1">
      </div>
    </div>
    <div style="margin:6px 0 16px;">
      <button onclick="ccAddSlot()">+ Добавить в командный центр</button>
      <span class="sub" style="margin-left:8px;">Параметры слота берутся из текущих полей вкладки «Бэктест» (та же конфигурация, что и в последнем прогоне) — например, Reversal с trendrsi=50. Комиссии тоже оттуда.</span>
    </div>

    <div class="stats">
      <div class="card"><div class="label">Слотов</div><div class="value" id="cc-total-slots">0</div></div>
      <div class="card"><div class="label">Открытых позиций</div><div class="value" id="cc-open-positions">0</div></div>
      <div class="card"><div class="label">Ошибок</div><div class="value" id="cc-errors">0</div></div>
    </div>

    <div id="cc-cards" style="display:grid; grid-template-columns:repeat(auto-fill, minmax(260px, 1fr)); gap:12px; margin-bottom:20px;"></div>

    <div class="panel">
      <h3>Журнал сигналов (живой пересчёт при каждом обновлении)</h3>
      <div class="sub" style="margin-bottom:8px;">Это НЕ поток с биржи — при каждом нажатии «Обновить» дашборд честно пересчитывает каждую стратегию на свежих свечах Binance и записывает новые сделки сюда.</div>
      <button class="secondary" onclick="ccLoad()">Обновить</button>
      <table style="margin-top:10px;">
        <thead><tr><th>Время</th><th>Пара</th><th>Стратегия</th><th>Событие</th><th>Цена</th><th>Примечание</th></tr></thead>
        <tbody id="cc-log-body"></tbody>
      </table>
    </div>
  </div>

  <div id="tab-audit" style="display:none">
    <h3>Журнал безопасности</h3>
    <div class="sub">Последние 50 событий: входы и попытки входа, выходы,
      сохранение/удаление API-ключей, сгенерированные пароли — с IP и временем
      (UTC). Журнал пишется автоматически в таблицу audit базы klines_cache.db.</div>
    <div class="controls controls-actions" style="max-width:900px;">
      <button class="secondary" onclick="auditLoad()">Обновить</button>
      <button class="secondary btn-ghost" onclick="auditClear()">Очистить журнал</button>
    </div>
    <div id="audit-error" style="color:#ef4444; font-size:13px; margin-bottom:10px;"></div>
    <div class="chart-wrap" style="max-width:900px;">
      <table>
        <thead><tr><th>Время (UTC)</th><th>Событие</th><th>Детали</th><th>IP</th></tr></thead>
        <tbody id="audit-body"><tr><td colspan="4" style="color:#6b7280;">Загрузка…</td></tr></tbody>
      </table>
    </div>
  </div>

  <div id="tab-ai" style="display:none">
    <h3>AI Торговый ассистент</h3>
    <div class="sub">Создавайте стратегии, анализируйте рынок и управляйте сделками
      через чат. Агент гонит walk-forward по запущенным слотам командного центра,
      подбирает параметры и логирует «циклы»; конфликты позиций выявляются и помечаются.</div>

    <div id="ai-pause-banner"></div>
    <div class="controls controls-actions" style="align-items:center; flex-wrap:wrap;">
      <div class="field">Команда
        <input id="ai-input" placeholder="Спросите AI о стратегиях, рынке, бэктестах…"
               style="width:340px;" onkeydown="if(event.key==='Enter')aiSend()">
      </div>
      <button onclick="aiSend()">➤ Отправить</button>
      <button class="secondary" onclick="aiRunCycle()">▶ Запустить цикл</button>
      <button class="secondary" onclick="aiLoad()">Статус</button>
    </div>
    <div class="hint" style="margin:-8px 0 14px;">Попробуйте: «Создай BTC тренд-стратегию», «Запусти агента», «Статус агента», «Покажи баланс», «Прогони walk-forward ETH»</div>

    <div id="ai-chat" class="chart-wrap" style="max-height:300px; overflow-y:auto;"></div>

    <div class="stats" id="ai-summary">
      <div class="card"><div class="label">Слотов</div><div class="value" id="ai-total">-</div></div>
      <div class="card"><div class="label">Запущено</div><div class="value" id="ai-running">-</div></div>
      <div class="card"><div class="label">Открыто позиций</div><div class="value" id="ai-open">-</div></div>
      <div class="card"><div class="label">Конфликтов</div><div class="value" id="ai-conflicts">-</div></div>
      <div class="card"><div class="label">Циклов всего</div><div class="value" id="ai-cycles">-</div></div>
    </div>

    <h3>Карточки пар</h3>
    <div class="stats" id="ai-cards" style="justify-content:flex-start;"></div>

    <h3>Последние циклы</h3>
    <div class="chart-wrap" id="ai-cycles-log" style="max-width:900px;"><div class="sub">Загрузка…</div></div>

    <h3 style="color:#f87171;">Конфликты позиций</h3>
    <div class="chart-wrap" id="ai-conflict-box" style="max-width:900px;"><div class="sub">Загрузка…</div></div>
  </div>

  <div id="tab-checks" style="display:none">
    <h3>Проверки системы</h3>
    <div class="sub">Запуск скриптов проверки прямо из дашборда, без терминала:
      канал алертов (реальная доставка) и симулятор отказов live_bot.
      Отчёт выводится в окно ниже; exit 0 = всё в порядке.</div>
    <div id="checks-list" class="controls controls-actions" style="max-width:900px;">
      <div class="sub" style="color:#6b7280;">Загрузка списка проверок…</div>
    </div>
    <div class="controls controls-actions" style="max-width:900px; margin-top:8px;">
      <button class="secondary" onclick="checksLoad()">Обновить список</button>
      <button class="btn-ghost" onclick="checksClear()">Очистить вывод</button>
    </div>
    <div id="checks-error" style="color:#ef4444; font-size:13px; margin-bottom:10px;"></div>
    <div class="chart-wrap" style="max-width:900px;">
      <pre id="checks-output" style="background:#0b1120; color:#e2e8f0; border:1px solid #1e293b;
        border-radius:10px; padding:14px; font-size:12px; line-height:1.55; max-height:480px;
        overflow:auto; white-space:pre-wrap; margin:0;">Запустите проверку, чтобы увидеть отчёт.</pre>
    </div>
  </div>

  <div id="tab-keys" style="display:none">
    <h3>API-ключи Binance</h3>
    <div class="sub">Ключи сохраняются локально в БД дашборда (klines_cache.db) и
      используются торговым ботом live_bot.py. Остаются, пока вы их не удалите.
      Сервер показывает только маску ключа — полный Secret никуда не выводится.</div>

    <div class="controls" id="keys-form" style="max-width:620px;">
      <div class="field" style="flex:2;">API Key
        <input id="key-api" type="text" placeholder="Вставьте API Key" autocomplete="off">
      </div>
      <div class="field" style="flex:2;">Secret Key
        <input id="key-secret" type="password" placeholder="Вставьте Secret Key" autocomplete="off">
      </div>
      <button onclick="keysSave()" style="align-self:flex-end;">Сохранить ключи</button>
    </div>

    <div class="controls" id="keys-status" style="display:none; max-width:620px;">
      <div class="field" style="flex:1;">Текущий API Key
        <div id="key-mask" style="color:#e6e6e6; font-size:14px;">—</div>
      </div>
      <div class="field" style="flex:1;">Secret Key
        <div id="secret-mask" style="color:#e6e6e6; font-size:14px;">—</div>
      </div>
      <button class="secondary btn-danger" onclick="keysDelete()">Удалить ключи</button>
    </div>
    <div id="keys-error" style="color:#ef4444; font-size:13px; margin-bottom:10px;"></div>
  </div>

  <div id="tab-telegram" style="display:none">
    <h3>Telegram-бот</h3>
    <div class="sub">Токен бота (@BotFather) и chat id сохраняются локально в БД
      дашборда (klines_cache.db) и используются ботом live_bot.py как fallback
      к переменным окружения LIVE_BOT_TELEGRAM_TOKEN / LIVE_BOT_TELEGRAM_CHAT_ID —
      ключи можно вписать здесь, а не в .env. Остаются, пока вы их не удалите.
      Сервер показывает только маску токена — полный токен никуда не выводится.</div>

    <div class="controls" id="telegram-form" style="max-width:620px;">
      <div class="field" style="flex:2;">Токен бота
        <input id="tg-token" type="text" placeholder="123456:ABC-DEF..." autocomplete="off">
      </div>
      <div class="field" style="flex:2;">Chat ID
        <input id="tg-chat" type="text" placeholder="123456789 или -100..." autocomplete="off">
      </div>
      <div class="field" style="flex:2;">Webhook URL (необязательно, Discord/Slack)
        <input id="tg-webhook" type="text" placeholder="https://discord.com/api/webhooks/..." autocomplete="off">
      </div>
      <button onclick="tgSave()" style="align-self:flex-end;">Сохранить</button>
      <button class="secondary" onclick="tgTest()" style="align-self:flex-end;">Проверить</button>
    </div>

    <div class="controls" id="telegram-status" style="display:none; max-width:620px;">
      <div class="field" style="flex:1;">Токен
        <div id="tg-token-mask" style="color:#e6e6e6; font-size:14px;">—</div>
      </div>
      <div class="field" style="flex:1;">Chat ID
        <div id="tg-chat-mask" style="color:#e6e6e6; font-size:14px;">—</div>
      </div>
      <div class="field" style="flex:1;">Webhook
        <div id="tg-webhook-mask" style="color:#e6e6e6; font-size:14px;">—</div>
      </div>
      <button class="secondary btn-danger" onclick="tgDelete()">Удалить</button>
    </div>
    <div id="telegram-error" style="color:#ef4444; font-size:13px; margin-bottom:10px;"></div>
  </div>
  </main>
  </div>

<script>
let lastData = null;
const charts = {};
const SETTINGS_KEY = 'backtest_settings_v1';
const STRAT_PREFS_KEY = 'enabled_strategies_v1';
const STRATEGY_DEFS = [
  {key:'sma',      name:'SMA Crossover',           color:'#3b82f6'},
  {key:'chaos',    name:'Chaos',                   color:'#a855f7'},
  {key:'donchian', name:'Donchian: канал+ATR',     color:'#06b6d4'},
  {key:'reversal', name:'Reversal: RSI+ATR',       color:'#f59e0b'},
  {key:'classic',  name:'Classic: Мэрфи+Нисон+Швагер', color:'#22c55e'},
];
const STRATEGY_SELECTS = ['strategy', 'cc-strategy'];

function stratPrefs() {
  try { return JSON.parse(localStorage.getItem(STRAT_PREFS_KEY) || '{}'); } catch (e) { return {}; }
}
function saveStratPrefs(p) { try { localStorage.setItem(STRAT_PREFS_KEY, JSON.stringify(p)); } catch (e) {} }
function enabledStrategyKeys() {
  const p = stratPrefs();
  return STRATEGY_DEFS.filter(s => p[s.key] !== false).map(s => s.key);
}

const SIDEBAR_KEY = 'sidebar_collapsed_v1';
function toggleSidebar() {
  const sb = document.getElementById('sidebar');
  if (!sb) return;
  const collapsed = sb.classList.toggle('collapsed');
  try { localStorage.setItem(SIDEBAR_KEY, collapsed ? '1' : '0'); } catch (e) {}
  const btn = document.getElementById('btn-collapse');
  if (btn) {
    btn.title = collapsed ? 'Развернуть панель' : 'Свернуть панель';
    btn.querySelector('.nav-ico').textContent = collapsed ? '▶' : '◀';
  }
}
function initSidebar() {
  const sb = document.getElementById('sidebar');
  if (!sb) return;
  let collapsed = false;
  try { collapsed = localStorage.getItem(SIDEBAR_KEY) === '1'; } catch (e) {}
  if (collapsed) sb.classList.add('collapsed');
  const btn = document.getElementById('btn-collapse');
  if (btn) {
    btn.title = collapsed ? 'Развернуть панель' : 'Свернуть панель';
    btn.querySelector('.nav-ico').textContent = collapsed ? '▶' : '◀';
  }
}

function renderStrategyToggles() {
  const p = stratPrefs();
  document.getElementById('strat-toggles').innerHTML = STRATEGY_DEFS.map(s => {
    const on = p[s.key] !== false;
    return `<div class="strat-toggle" data-key="${s.key}" onclick="toggleStrategy('${s.key}')" title="${on ? 'Выключить' : 'Включить'}: ${s.name}">
      <span class="strat-dot" style="background:${s.color}; box-shadow:0 0 8px ${s.color};"></span>
      <span class="strat-name">${s.name}</span>
      <span class="switch ${on ? 'on' : ''}"><span class="knob"></span></span>
    </div>`;
  }).join('');
}

function toggleStrategy(key) {
  const p = stratPrefs();
  const next = p[key] === false ? true : false;
  // Не даём выключить последнюю активную стратегию — иначе селекты останутся пустыми
  if (!next && enabledStrategyKeys().length <= 1) {
    const el = document.querySelector(`.strat-toggle[data-key="${key}"] .switch`);
    if (el) { el.classList.add('shake'); setTimeout(() => el.classList.remove('shake'), 400); }
    return;
  }
  p[key] = next;
  saveStratPrefs(p);
  renderStrategyToggles();
  applyStrategyFilters();
}

function applyStrategyFilters() {
  const enabled = enabledStrategyKeys();
  STRATEGY_SELECTS.forEach(selId => {
    const sel = document.getElementById(selId);
    if (!sel) return;
    Array.from(sel.options).forEach(opt => {
      const ok = enabled.includes(opt.value);
      opt.disabled = !ok;
      opt.style.display = ok ? '' : 'none';
    });
    if (!enabled.includes(sel.value)) {
      const first = Array.from(sel.options).find(o => enabled.includes(o.value));
      if (first) sel.value = first.value;
    }
  });
  if (document.getElementById('strategy')) toggleStrategyFields();
}
const FIELDS = ['strategy','symbol','interval','limit','balance','fee','slip','start','end',
                'fast','slow','trend','sma-stop','sma-tp',
                'risk','stopmode','chaos-stop','atrperiod','atrmult','chaos-tp','trail','mtf',
                'mouthfilt','exitline',
                'dc-channel','dc-atrfilt','dc-atrfm','dc-risk','dc-stopmode','dc-stop',
                'dc-atrperiod','dc-atrmult','dc-tp','dc-trail',
                'rv-rsiperiod','rv-oversold','rv-exitrsi','rv-volfilt','rv-volfm',
                'rv-trendema','rv-trendrsi',
                'rv-regime','rv-regimeadxp','rv-regimeadxt','rv-regimeemap','rv-regimeemalb',
                'rv-risk','rv-stopmode','rv-stop','rv-atrperiod','rv-atrmult','rv-tp','rv-trail',
                'cl-trendema','cl-pattern','cl-pullback','cl-risk','cl-stopmode','cl-stop',
                'cl-atrperiod','cl-atrmult','cl-tp','cl-trail'];

const REASON_LABEL = {stop:'Стоп-лосс', tp:'Тейк-профит', signal:'Сигнал', end:'Конец периода'};

function toggleStrategyFields() {
  const strategy = document.getElementById('strategy').value;
  document.getElementById('sma-fields').className = 'controls strategy-group' + (strategy === 'sma' ? ' active' : '');
  document.getElementById('chaos-fields').className = 'controls strategy-group' + (strategy === 'chaos' ? ' active' : '');
  document.getElementById('donchian-fields').className = 'controls strategy-group' + (strategy === 'donchian' ? ' active' : '');
  document.getElementById('reversal-fields').className = 'controls strategy-group' + (strategy === 'reversal' ? ' active' : '');
  document.getElementById('classic-fields').className = 'controls strategy-group' + (strategy === 'classic' ? ' active' : '');
}

function toggleStopModeFields() {
  const atrFields = document.getElementById('atr-fields');
  if (atrFields) atrFields.style.display = document.getElementById('stopmode').value === 'atr' ? 'block' : 'none';
  const dcAtrFields = document.getElementById('dc-atr-fields');
  if (dcAtrFields) dcAtrFields.style.display = document.getElementById('dc-stopmode').value === 'atr' ? 'block' : 'none';
  const rvAtrFields = document.getElementById('rv-atr-fields');
  if (rvAtrFields) rvAtrFields.style.display = document.getElementById('rv-stopmode').value === 'atr' ? 'block' : 'none';
  const clAtrFields = document.getElementById('cl-atr-fields');
  if (clAtrFields) clAtrFields.style.display = document.getElementById('cl-stopmode').value === 'atr' ? 'block' : 'none';
}

function toggleRegimeFields() {
  const mode = document.getElementById('rv-regime') ? document.getElementById('rv-regime').value : 'off';
  const adx = document.getElementById('rv-regime-adx-fields');
  const ema = document.getElementById('rv-regime-ema-fields');
  if (adx) adx.style.display = mode === 'adx' ? 'block' : 'none';
  if (ema) ema.style.display = mode === 'ema' ? 'block' : 'none';
}

function saveSettings() {
  const o = {};
  FIELDS.forEach(id => { const el = document.getElementById(id); if (el) o[id] = el.value; });
  try { localStorage.setItem(SETTINGS_KEY, JSON.stringify(o)); } catch (e) {}
}

function loadSettings() {
  try {
    const o = JSON.parse(localStorage.getItem(SETTINGS_KEY) || '{}');
    FIELDS.forEach(id => {
      const el = document.getElementById(id);
      if (el && o[id] !== undefined) el.value = o[id];
    });
  } catch (e) {}
}

function strategyParams() {
  const v = id => document.getElementById(id).value;
  const s = document.getElementById('strategy').value;
  if (s === 'sma') {
    return `&fast=${v('fast')}&slow=${v('slow')}&trend=${v('trend')}` +
           `&stop=${v('sma-stop')}&tp=${v('sma-tp')}`;
  }
  if (s === 'donchian') {
    return `&channel=${v('dc-channel')}&atrfilt=${v('dc-atrfilt')}&atrfm=${v('dc-atrfm')}` +
           `&risk=${v('dc-risk')}&stopmode=${v('dc-stopmode')}&stop=${v('dc-stop')}` +
           `&atrperiod=${v('dc-atrperiod')}&atrmult=${v('dc-atrmult')}` +
           `&tp=${v('dc-tp')}&trail=${v('dc-trail')}`;
  }
  if (s === 'reversal') {
    return `&rsiperiod=${v('rv-rsiperiod')}&oversold=${v('rv-oversold')}&exitrsi=${v('rv-exitrsi')}` +
           `&volfilt=${v('rv-volfilt')}&volfm=${v('rv-volfm')}` +
           `&trendema=${v('rv-trendema')}&trendrsi=${v('rv-trendrsi')}` +
           `&regime=${v('rv-regime')}&regimeadxp=${v('rv-regimeadxp')}&regimeadxt=${v('rv-regimeadxt')}` +
           `&regimeemap=${v('rv-regimeemap')}&regimeemalb=${v('rv-regimeemalb')}` +
           `&risk=${v('rv-risk')}&stopmode=${v('rv-stopmode')}&stop=${v('rv-stop')}` +
           `&atrperiod=${v('rv-atrperiod')}&atrmult=${v('rv-atrmult')}` +
           `&tp=${v('rv-tp')}&trail=${v('rv-trail')}`;
  }
  if (s === 'classic') {
    return `&trendema=${v('cl-trendema')}&pattern=${v('cl-pattern')}&pullback=${v('cl-pullback')}` +
           `&risk=${v('cl-risk')}&stopmode=${v('cl-stopmode')}&stop=${v('cl-stop')}` +
           `&atrperiod=${v('cl-atrperiod')}&atrmult=${v('cl-atrmult')}` +
           `&tp=${v('cl-tp')}&trail=${v('cl-trail')}`;
  }
  return `&risk=${v('risk')}&stopmode=${v('stopmode')}&stop=${v('chaos-stop')}` +
         `&atrperiod=${v('atrperiod')}&atrmult=${v('atrmult')}` +
         `&tp=${v('chaos-tp')}&trail=${v('trail')}&mtf=${v('mtf')}` +
         `&mouthfilt=${v('mouthfilt')}&exitline=${v('exitline')}`;
}

async function runBacktest() {
  const strategy = document.getElementById('strategy').value;
  const symbol = document.getElementById('symbol').value;
  const interval = document.getElementById('interval').value;
  const limit = document.getElementById('limit').value;
  const balance = document.getElementById('balance').value;
  const fee = document.getElementById('fee').value;
  const slip = document.getElementById('slip').value;
  const start = document.getElementById('start').value;
  const end = document.getElementById('end').value;

  saveSettings();

  document.getElementById('error').textContent = '';
  document.getElementById('loading').textContent = 'Загружаю данные и считаю бэктест...';
  document.getElementById('stats').style.display = 'none';
  document.getElementById('price-wrap').style.display = 'none';
  document.getElementById('equity-wrap').style.display = 'none';
  document.getElementById('dd-wrap').style.display = 'none';
  document.getElementById('tables').style.display = 'none';
  document.getElementById('btn-trades-csv').disabled = true;
  document.getElementById('btn-equity-csv').disabled = true;

  let url = `/api/backtest?symbol=${encodeURIComponent(symbol)}&interval=${encodeURIComponent(interval)}` +
            `&limit=${limit}&balance=${balance}&fee=${fee}&slip=${slip}&strategy=${strategy}` +
            `&start=${start}&end=${end}`;

  if (strategy === 'sma') {
    url += `&fast=${document.getElementById('fast').value}` +
           `&slow=${document.getElementById('slow').value}` +
           `&trend=${document.getElementById('trend').value}` +
           `&stop=${document.getElementById('sma-stop').value}` +
           `&tp=${document.getElementById('sma-tp').value}`;
  } else if (strategy === 'donchian' || strategy === 'reversal') {
    url += strategyParams();
  } else {
    url += `&risk=${document.getElementById('risk').value}` +
           `&stopmode=${document.getElementById('stopmode').value}` +
           `&stop=${document.getElementById('chaos-stop').value}` +
           `&atrperiod=${document.getElementById('atrperiod').value}` +
           `&atrmult=${document.getElementById('atrmult').value}` +
           `&tp=${document.getElementById('chaos-tp').value}` +
           `&trail=${document.getElementById('trail').value}` +
           `&mtf=${document.getElementById('mtf').value}` +
           `&mouthfilt=${document.getElementById('mouthfilt').value}` +
           `&exitline=${document.getElementById('exitline').value}`;
  }

  try {
    const resp = await fetch(url);
    const data = await resp.json();
    document.getElementById('loading').textContent = '';

    if (data.error) {
      document.getElementById('error').textContent = data.error;
      return;
    }

    lastData = data;
    renderStats(data.stats);
    renderPriceChart(data);
    renderEquityChart(data);
    renderDrawdownChart(data.equity_curve);
    renderTrades(data.trades);
    document.getElementById('btn-trades-csv').disabled = false;
    document.getElementById('btn-equity-csv').disabled = false;
  } catch (e) {
    document.getElementById('loading').textContent = '';
    document.getElementById('error').textContent = 'Ошибка запроса: ' + e;
  }
}

function renderStats(s) {
  document.getElementById('stats').style.display = 'grid';
  const set = (id, v, cls) => {
    const el = document.getElementById(id);
    el.textContent = v;
    el.className = 'value' + (cls ? ' ' + cls : '');
  };
  const money = v => '$' + Number(v).toLocaleString('ru-RU', {maximumFractionDigits: 2});
  const signed = v => (v >= 0 ? '+' : '') + v + '%';
  set('s-final', money(s.final_balance));
  set('s-return', signed(s.total_return_pct), s.total_return_pct >= 0 ? 'positive' : 'negative');
  set('s-bh', signed(s.benchmark_return_pct), s.benchmark_return_pct >= 0 ? 'positive' : 'negative');
  set('s-excess', signed(s.excess_return_pct), s.excess_return_pct >= 0 ? 'positive' : 'negative');
  set('s-drawdown', s.max_drawdown_pct + '%', 'negative');
  set('s-ddlen', s.max_drawdown_duration_bars + ' бар (' + s.max_drawdown_duration_days + ' дн.)');
  set('s-sharpe', s.sharpe_ratio);
  set('s-sortino', s.sortino_ratio);
  set('s-calmar', s.calmar_ratio);
  set('s-cagr', s.cagr_pct + '%');
  set('s-trades', s.total_trades);
  set('s-winrate', s.win_rate_pct + '%');
  set('s-pf', s.profit_factor);
  set('s-avgtrade', signed(s.avg_trade_pct), s.avg_trade_pct >= 0 ? 'positive' : 'negative');
  set('s-expect', signed(s.expectancy_pct), s.expectancy_pct >= 0 ? 'positive' : 'negative');
  set('s-streak', s.max_consecutive_losses);
  set('s-payoff', s.payoff_ratio != null ? s.payoff_ratio : '—');
  set('s-kelly', s.kelly_fraction != null ? (s.kelly_fraction / 2 * 100).toFixed(1) + '%' : '—',
      s.kelly_fraction > 0 ? 'positive' : '');
  set('s-ror', s.risk_of_ruin_pct != null ? s.risk_of_ruin_pct + '%' : '—',
      s.risk_of_ruin_pct >= 20 ? 'negative' : '');
}

function renderOrUpdate(name, cfg) {
  if (charts[name]) charts[name].destroy();
  charts[name] = new Chart(document.getElementById(name), cfg);
}

function placeMarkers(times, points, valueOf) {
  const idxMap = new Map(times.map((t, i) => [t, i]));
  const data = new Array(times.length).fill(null);
  const radius = new Array(times.length).fill(0);
  points.forEach(p => {
    const i = idxMap.get(p.time);
    if (i !== undefined) { data[i] = valueOf(p); radius[i] = 5; }
  });
  return {data, radius};
}

function renderPriceChart(data) {
  const candles = data.candles;
  const times = candles.map(c => c.time);
  const labels = times.map(t => new Date(t));
  const closes = candles.map(c => c.close);
  const ind = data.indicators || {};
  const datasets = [];

  if (ind.ao) {
    datasets.push({
      type: 'bar', yAxisID: 'y1', label: 'AO',
      data: ind.ao, borderWidth: 0, order: 6,
      backgroundColor: ind.ao.map(v => v == null ? 'transparent' : (v >= 0 ? 'rgba(34,197,94,0.25)' : 'rgba(239,68,68,0.25)')),
    });
  }
  datasets.push({label: 'Цена (close)', data: closes, borderColor: '#94a3b8',
                 pointRadius: 0, borderWidth: 1.5, order: 2});
  if (ind.fast_ma) datasets.push({label: 'SMA быстрая', data: ind.fast_ma, borderColor: '#f59e0b', pointRadius: 0, borderWidth: 1.5, order: 2});
  if (ind.slow_ma) datasets.push({label: 'SMA медленная', data: ind.slow_ma, borderColor: '#3b82f6', pointRadius: 0, borderWidth: 1.5, order: 2});
  if (ind.trend_ma) datasets.push({label: 'SMA тренд', data: ind.trend_ma, borderColor: '#a855f7', borderDash: [5, 4], pointRadius: 0, borderWidth: 1.2, order: 2});
  if (ind.jaw) datasets.push({label: 'Alligator Jaw', data: ind.jaw, borderColor: '#3b82f6', pointRadius: 0, borderWidth: 1.3, order: 2});
  if (ind.teeth) datasets.push({label: 'Alligator Teeth', data: ind.teeth, borderColor: '#ef4444', pointRadius: 0, borderWidth: 1.3, order: 2});
  if (ind.lips) datasets.push({label: 'Alligator Lips', data: ind.lips, borderColor: '#22c55e', pointRadius: 0, borderWidth: 1.3, order: 2});

  if (ind.fractal_high) {
    const fh = ind.fractal_high;
    datasets.push({label: 'Фрактал вверх', data: fh, showLine: false, pointStyle: 'triangle',
                   pointRadius: fh.map(v => v == null ? 0 : 5),
                   pointBackgroundColor: fh.map(v => v == null ? 'transparent' : '#f59e0b'), order: 1});
  }
  if (ind.fractal_low) {
    const fl = ind.fractal_low;
    datasets.push({label: 'Фрактал вниз', data: fl, showLine: false, pointStyle: 'triangleRot',
                   pointRadius: fl.map(v => v == null ? 0 : 5),
                   pointBackgroundColor: fl.map(v => v == null ? 'transparent' : '#22c55e'), order: 1});
  }
  if (ind.dc_upper) {
    datasets.push({label: 'Donchian верх', data: ind.dc_upper, borderColor: '#22c55e',
                   borderDash: [6, 3], pointRadius: 0, borderWidth: 1.3, order: 2});
    datasets.push({label: 'Donchian низ', data: ind.dc_lower, borderColor: '#ef4444',
                   borderDash: [6, 3], pointRadius: 0, borderWidth: 1.3, order: 2});
    datasets.push({label: 'Donchian центр', data: ind.dc_middle, borderColor: '#f59e0b',
                   borderDash: [3, 3], pointRadius: 0, borderWidth: 1.1, order: 2});
  }
  if (ind.rsi) {
    datasets.push({
      type: 'line', yAxisID: 'y1', label: 'RSI',
      data: ind.rsi, borderColor: '#a855f7', pointRadius: 0, borderWidth: 1.5, order: 3,
    });
  }

  const buys = data.trades.filter(t => t.type.startsWith('BUY'));
  const sells = data.trades.filter(t => !t.type.startsWith('BUY'));
  const bm = placeMarkers(times, buys, p => p.price);
  const sm = placeMarkers(times, sells, p => p.price);
  if (bm.data.some(v => v !== null))
    datasets.push({label: 'BUY', data: bm.data, showLine: false, pointStyle: 'triangle',
                   pointRadius: bm.radius, pointBackgroundColor: '#22c55e', borderColor: '#22c55e', order: 1});
  if (sm.data.some(v => v !== null))
    datasets.push({label: 'SELL', data: sm.data, showLine: false, pointStyle: 'rectRot',
                   pointRadius: sm.radius, pointBackgroundColor: '#ef4444', borderColor: '#ef4444', order: 1});

  renderOrUpdate('priceChart', {
    type: 'line',
    data: {labels, datasets},
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      interaction: {mode: 'index', intersect: false},
      scales: {
        x: {ticks: {color: '#9aa0a6', maxTicksLimit: 12, maxRotation: 0, autoSkip: true}, grid: {color: '#232833'}},
        y: {ticks: {color: '#9aa0a6'}, grid: {color: '#232833'}},
        y1: {position: 'right', ticks: {color: '#9aa0a6'}, grid: {display: false}},
      },
      plugins: {legend: {labels: {color: '#e6e6e6', boxWidth: 12, font: {size: 11}}}}
    }
  });
  document.getElementById('price-wrap').style.display = 'block';
}

function renderEquityChart(data) {
  const equity = data.equity_curve;
  const benchmark = data.benchmark_curve || [];
  const times = equity.map(p => p.time);
  const labels = times.map(t => new Date(t));
  const datasets = [
    {label: 'Стратегия', data: equity.map(p => p.equity), borderColor: '#3b82f6',
     backgroundColor: 'rgba(59,130,246,0.08)', fill: true, pointRadius: 0, borderWidth: 2, order: 2},
    {label: 'Buy & Hold', data: benchmark.map(p => p.equity), borderColor: '#64748b',
     borderDash: [6, 4], pointRadius: 0, borderWidth: 1.5, order: 2},
  ];
  const buys = data.trades.filter(t => t.type.startsWith('BUY'));
  const sells = data.trades.filter(t => !t.type.startsWith('BUY'));
  const timeToIdx = new Map(times.map((t, idx) => [t, idx]));
  const eqAt = p => {
    const i = timeToIdx.get(p.time);
    return i === undefined ? null : equity[i].equity;
  };
  const bm = placeMarkers(times, buys, eqAt);
  const sm = placeMarkers(times, sells, eqAt);
  if (bm.data.some(v => v !== null))
    datasets.push({label: 'BUY', data: bm.data, showLine: false, pointStyle: 'triangle',
                   pointRadius: bm.radius, pointBackgroundColor: '#22c55e', order: 1});
  if (sm.data.some(v => v !== null))
    datasets.push({label: 'SELL', data: sm.data, showLine: false, pointStyle: 'rectRot',
                   pointRadius: sm.radius, pointBackgroundColor: '#ef4444', order: 1});

  renderOrUpdate('equityChart', {
    type: 'line',
    data: {labels, datasets},
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      interaction: {mode: 'index', intersect: false},
      scales: {
        x: {ticks: {color: '#9aa0a6', maxTicksLimit: 12, maxRotation: 0, autoSkip: true}, grid: {color: '#232833'}},
        y: {ticks: {color: '#9aa0a6'}, grid: {color: '#232833'}},
      },
      plugins: {legend: {labels: {color: '#e6e6e6', boxWidth: 12, font: {size: 11}}}}
    }
  });
  document.getElementById('equity-wrap').style.display = 'block';
}

function renderDrawdownChart(equity) {
  const labels = equity.map(p => new Date(p.time));
  let peak = -Infinity;
  const dd = equity.map(p => {
    peak = Math.max(peak, p.equity);
    return peak > 0 ? (p.equity / peak - 1) * 100 : 0;
  });
  renderOrUpdate('drawdownChart', {
    type: 'line',
    data: {labels, datasets: [{
      label: 'Просадка (%)',
      data: dd,
      borderColor: '#ef4444', backgroundColor: 'rgba(239,68,68,0.15)',
      fill: true, pointRadius: 0, borderWidth: 1.5,
    }]},
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      scales: {
        x: {ticks: {color: '#9aa0a6', maxTicksLimit: 12, maxRotation: 0, autoSkip: true}, grid: {color: '#232833'}},
        y: {ticks: {color: '#9aa0a6'}, grid: {color: '#232833'}},
      },
      plugins: {legend: {labels: {color: '#e6e6e6'}}}
    }
  });
  document.getElementById('dd-wrap').style.display = 'block';
}

function renderTrades(trades) {
  document.getElementById('tables').style.display = 'block';
  const body = document.getElementById('trades-body');
  body.innerHTML = '';
  trades.slice().reverse().forEach(t => {
    const tr = document.createElement('tr');
    const isBuy = t.type.startsWith('BUY');
    const pnlText = ('pnl' in t) ? ('$' + t.pnl) : '-';
    const pnlPct = ('pnl_pct' in t) ? (t.pnl_pct + '%') : '-';
    const pnlClass = ('pnl' in t) ? (t.pnl >= 0 ? 'positive' : 'negative') : '';
    const reason = ('reason' in t) ? (REASON_LABEL[t.reason] || t.reason) : '';
    const sym = t.symbol ? `<span class="badge">${t.symbol}</span>` : '';
    tr.innerHTML = `
      <td>${new Date(t.time).toLocaleString('ru-RU')}</td>
      <td class="${isBuy ? 'buy' : 'sell'}">${t.type}</td>
      <td>${sym}</td>
      <td>$${t.price}</td>
      <td>${t.qty != null ? t.qty : '-'}</td>
      <td class="${pnlClass}">${pnlText}</td>
      <td class="${pnlClass}">${pnlPct}</td>
      <td><span class="badge">${reason}</span></td>
    `;
    body.appendChild(tr);
  });
}

function downloadCSV(filename, rows) {
  const csv = rows.map(r => r.map(v => {
    if (typeof v === 'number') return String(v).replace('.', ',');
    return '"' + String(v).replace(/"/g, '""') + '"';
  }).join(';')).join('\\r\\n');
  const blob = new Blob(['\\ufeff' + csv], {type: 'text/csv;charset=utf-8'});
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = filename;
  a.click();
}

function exportTradesCSV() {
  if (!lastData) return;
  const rows = [['Время', 'Тип', 'Пара', 'Цена', 'Кол-во', 'P&L $', 'P&L %', 'Причина']];
  lastData.trades.forEach(t => {
    rows.push([new Date(t.time).toLocaleString('ru-RU'), t.type, t.symbol || '', t.price,
               t.qty != null ? t.qty : '', ('pnl' in t) ? t.pnl : '',
               ('pnl_pct' in t) ? t.pnl_pct : '',
               ('reason' in t) ? (REASON_LABEL[t.reason] || t.reason) : '']);
  });
  downloadCSV('trades.csv', rows);
}

function exportEquityCSV() {
  if (!lastData) return;
  const rows = [['Время', 'Капитал $', 'Buy&Hold $']];
  const bhByTime = new Map((lastData.benchmark_curve || []).map(p => [p.time, p.equity]));
  lastData.equity_curve.forEach(p => {
    rows.push([new Date(p.time).toLocaleString('ru-RU'), p.equity,
               bhByTime.get(p.time) != null ? bhByTime.get(p.time) : '']);
  });
  downloadCSV('equity.csv', rows);
}

function buildRobustUrl(kind) {
  const strategy = document.getElementById('strategy').value;
  const symbol = document.getElementById('symbol').value;
  const interval = document.getElementById('interval').value;
  const limit = document.getElementById('limit').value;
  const balance = document.getElementById('balance').value;
  const fee = document.getElementById('fee').value;
  const slip = document.getElementById('slip').value;
  const start = document.getElementById('start').value;
  const end = document.getElementById('end').value;

  let url = `/api/${kind}?symbol=${encodeURIComponent(symbol)}&interval=${encodeURIComponent(interval)}` +
            `&limit=${limit}&balance=${balance}&fee=${fee}&slip=${slip}&strategy=${strategy}` +
            `&start=${start}&end=${end}`;

  if (kind === 'walkforward') {
    url += `&train=${document.getElementById('wf-train').value}` +
           `&test=${document.getElementById('wf-test').value}`;
  } else {
    url += `&iterations=${document.getElementById('mc-iter').value}`;
  }

  if (strategy === 'sma') {
    url += `&fast=${document.getElementById('fast').value}` +
           `&slow=${document.getElementById('slow').value}` +
           `&trend=${document.getElementById('trend').value}` +
           `&stop=${document.getElementById('sma-stop').value}` +
           `&tp=${document.getElementById('sma-tp').value}`;
  } else if (strategy === 'donchian' || strategy === 'reversal') {
    url += strategyParams();
  } else {
    url += `&risk=${document.getElementById('risk').value}` +
           `&stopmode=${document.getElementById('stopmode').value}` +
           `&stop=${document.getElementById('chaos-stop').value}` +
           `&atrperiod=${document.getElementById('atrperiod').value}` +
           `&atrmult=${document.getElementById('atrmult').value}` +
           `&tp=${document.getElementById('chaos-tp').value}` +
           `&trail=${document.getElementById('trail').value}` +
           `&mtf=${document.getElementById('mtf').value}` +
           `&mouthfilt=${document.getElementById('mouthfilt').value}` +
           `&exitline=${document.getElementById('exitline').value}`;
  }
  return url;
}

async function runWalkForward() {
  document.getElementById('error').textContent = '';
  document.getElementById('loading').textContent = 'Считаю walk-forward (перебор параметров по окнам)...';
  document.getElementById('wf-wrap').style.display = 'none';
  try {
    const resp = await fetch(buildRobustUrl('walkforward'));
    const data = await resp.json();
    document.getElementById('loading').textContent = '';
    if (data.error) { document.getElementById('error').textContent = data.error; return; }
    renderWalkForward(data);
  } catch (e) {
    document.getElementById('loading').textContent = '';
    document.getElementById('error').textContent = 'Ошибка запроса: ' + e;
  }
}

function renderWalkForward(data) {
  const s = data.summary;
  const cards = [
    ['Вневыбор. доходность', s.total_oos_return_pct + '%', s.total_oos_return_pct >= 0 ? 'positive' : 'negative'],
    ['Средний OOS Sharpe', s.avg_oos_sharpe, ''],
    ['Прибыльных фолдов', s.positive_folds + ' из ' + s.folds, ''],
    ['Сделок (OOS)', s.total_oos_trades, ''],
  ];
  document.getElementById('wf-summary').innerHTML = cards.map(c =>
    `<div class="card"><div class="label">${c[0]}</div><div class="value ${c[2]}">${c[1]}</div></div>`
  ).join('');

  const body = document.getElementById('wf-body');
  body.innerHTML = '';
  data.folds.forEach(f => {
    const tr = document.createElement('tr');
    const params = Object.entries(f.params).map(([k, v]) => `${k}=${v}`).join(' ');
    const retCls = f.oos_return_pct >= 0 ? 'positive' : 'negative';
    tr.innerHTML = `
      <td>${f.fold}</td>
      <td>${new Date(f.train_start).toLocaleDateString('ru-RU')} – ${new Date(f.train_end).toLocaleDateString('ru-RU')}</td>
      <td>${new Date(f.test_start).toLocaleDateString('ru-RU')} – ${new Date(f.test_end).toLocaleDateString('ru-RU')}</td>
      <td>${params}</td>
      <td class="${retCls}">${f.oos_return_pct}%</td>
      <td class="negative">${f.oos_drawdown_pct}%</td>
      <td>${f.oos_sharpe}</td>
      <td>${f.oos_trades}</td>
    `;
    body.appendChild(tr);
  });
  document.getElementById('wf-wrap').style.display = 'block';
}

async function runMonteCarlo() {
  document.getElementById('error').textContent = '';
  document.getElementById('loading').textContent = 'Считаю Monte Carlo (перестановки сделок)...';
  document.getElementById('mc-wrap').style.display = 'none';
  try {
    const resp = await fetch(buildRobustUrl('montecarlo'));
    const data = await resp.json();
    document.getElementById('loading').textContent = '';
    if (data.error) { document.getElementById('error').textContent = data.error; return; }
    renderMonteCarlo(data);
  } catch (e) {
    document.getElementById('loading').textContent = '';
    document.getElementById('error').textContent = 'Ошибка запроса: ' + e;
  }
}

function renderMonteCarlo(data) {
  const money = v => '$' + Number(v).toLocaleString('ru-RU', {maximumFractionDigits: 0});
  const probCls = data.prob_profit_pct >= 50 ? 'positive' : 'negative';
  const cards = [
    ['Сделок', data.trades_count, ''],
    ['Итераций', data.iterations, ''],
    ['Вероятность прибыли', data.prob_profit_pct + '%', probCls],
    ['Медиана баланса', money(data.median_final_balance), ''],
    ['Средний баланс', money(data.mean_final_balance), ''],
    ['5-й процентиль', money(data.p5_final_balance), 'negative'],
    ['95-й процентиль', money(data.p95_final_balance), 'positive'],
    ['Худший исход', money(data.worst), 'negative'],
  ];
  document.getElementById('mc-summary').innerHTML = cards.map(c =>
    `<div class="card"><div class="label">${c[0]}</div><div class="value ${c[2]}">${c[1]}</div></div>`
  ).join('');

  const hist = data.histogram;
  renderOrUpdate('mcChart', {
    type: 'bar',
    data: {
      labels: hist.labels,
      datasets: [{
        label: 'Частота исхода',
        data: hist.counts,
        backgroundColor: '#10b981',
        borderWidth: 0,
      }]
    },
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      scales: {
        x: {ticks: {color: '#9aa0a6', maxRotation: 0, autoSkip: true}, grid: {color: '#232833'}},
        y: {ticks: {color: '#9aa0a6'}, grid: {color: '#232833'}},
      },
      plugins: {legend: {labels: {color: '#e6e6e6'}}}
    }
  });
  document.getElementById('mc-wrap').style.display = 'block';
}

function buildPortfolioUrl(kind) {
  const symbols = [...document.querySelectorAll('.pf-sym:checked')].map(c => c.value);
  if (!symbols.length) {
    document.getElementById('error').textContent = 'Выберите хотя бы одну пару для портфеля';
    return null;
  }
  const interval = document.getElementById('interval').value;
  const limit = document.getElementById('limit').value;
  const balance = document.getElementById('balance').value;
  const fee = document.getElementById('fee').value;
  const slip = document.getElementById('slip').value;
  const start = document.getElementById('start').value;
  const end = document.getElementById('end').value;
  const strategy = document.getElementById('strategy').value;
  let url = `/api/${kind}?symbols=${encodeURIComponent(symbols.join(','))}` +
            `&interval=${encodeURIComponent(interval)}&limit=${limit}&balance=${balance}` +
            `&fee=${fee}&slip=${slip}&strategy=${strategy}&start=${start}&end=${end}`;
  if (kind === 'portfolio_walkforward') {
    url += `&train=${document.getElementById('wf-train').value}` +
           `&test=${document.getElementById('wf-test').value}`;
  }
  url += strategyParams();
  return url;
}

function money(v) { return '$' + Number(v).toLocaleString('ru-RU', {maximumFractionDigits: 2}); }
function signed(v) { return (v >= 0 ? '+' : '') + v + '%'; }

async function runPortfolio() {
  const url = buildPortfolioUrl('portfolio');
  if (!url) return;
  document.getElementById('error').textContent = '';
  document.getElementById('loading').textContent = 'Считаю портфель (капитал делится между парами)...';
  document.getElementById('pf-wrap').style.display = 'none';
  document.getElementById('pf-wf-wrap').style.display = 'none';
  try {
    const resp = await fetch(url);
    const data = await resp.json();
    document.getElementById('loading').textContent = '';
    if (data.error) { document.getElementById('error').textContent = data.error; return; }
    lastData = data;
    renderPortfolio(data);
  } catch (e) {
    document.getElementById('loading').textContent = '';
    document.getElementById('error').textContent = 'Ошибка запроса: ' + e;
  }
}

function renderPortfolio(data) {
  renderStats(data.stats);
  renderEquityChart(data);
  renderDrawdownChart(data.equity_curve);
  renderTrades(data.trades);
  document.getElementById('btn-trades-csv').disabled = false;
  document.getElementById('btn-equity-csv').disabled = false;

  const cards = [
    ['Итоговый баланс', money(data.stats.final_balance), ''],
    ['Доходность', signed(data.stats.total_return_pct), data.stats.total_return_pct >= 0 ? 'positive' : 'negative'],
    ['Buy & Hold', signed(data.stats.benchmark_return_pct), data.stats.benchmark_return_pct >= 0 ? 'positive' : 'negative'],
    ['Превышение', signed(data.stats.excess_return_pct), data.stats.excess_return_pct >= 0 ? 'positive' : 'negative'],
    ['Сделок всего', data.stats.total_trades, ''],
    ['Макс. просадка', data.stats.max_drawdown_pct + '%', 'negative'],
    ['Sharpe', data.stats.sharpe_ratio, ''],
    ['Пар', data.symbols.length, ''],
  ];
  document.getElementById('pf-stats').innerHTML = cards.map(c =>
    `<div class="card"><div class="label">${c[0]}</div><div class="value ${c[2]}">${c[1]}</div></div>`
  ).join('');

  const body = document.getElementById('pf-symbols-body');
  body.innerHTML = '';
  data.per_symbol.forEach(p => {
    const s = p.stats;
    const tr = document.createElement('tr');
    const retCls = s.total_return_pct >= 0 ? 'positive' : 'negative';
    tr.innerHTML = `
      <td><span class="badge">${p.symbol}</span></td>
      <td class="${retCls}">${signed(s.total_return_pct)}</td>
      <td>${s.total_trades}</td>
      <td>${s.win_rate_pct}%</td>
      <td>${s.sharpe_ratio}</td>
      <td class="negative">${s.max_drawdown_pct}%</td>
    `;
    body.appendChild(tr);
  });
  document.getElementById('pf-wrap').style.display = 'block';
}

async function runPortfolioMonteCarlo() {
  const url = buildPortfolioUrl('portfolio_montecarlo');
  if (!url) return;
  document.getElementById('error').textContent = '';
  document.getElementById('loading').textContent = 'Считаю Monte Carlo по портфелю (перестановки сделок всех пар)...';
  document.getElementById('mc-wrap').style.display = 'none';
  try {
    const resp = await fetch(url);
    const data = await resp.json();
    document.getElementById('loading').textContent = '';
    if (data.error) { document.getElementById('error').textContent = data.error; return; }
    renderMonteCarlo(data);
  } catch (e) {
    document.getElementById('loading').textContent = '';
    document.getElementById('error').textContent = 'Ошибка запроса: ' + e;
  }
}

async function runPortfolioWalkForward() {
  const url = buildPortfolioUrl('portfolio_walkforward');
  if (!url) return;
  document.getElementById('error').textContent = '';
  document.getElementById('loading').textContent = 'Считаю walk-forward по портфелю (перебор параметров на всех парах)...';
  document.getElementById('pf-wf-wrap').style.display = 'none';
  try {
    const resp = await fetch(url);
    const data = await resp.json();
    document.getElementById('loading').textContent = '';
    if (data.error) { document.getElementById('error').textContent = data.error; return; }
    renderPortfolioWalkForward(data);
  } catch (e) {
    document.getElementById('loading').textContent = '';
    document.getElementById('error').textContent = 'Ошибка запроса: ' + e;
  }
}

function renderPortfolioWalkForward(data) {
  const s = data.summary;
  const cards = [
    ['Вневыбор. доходность', signed(s.total_oos_return_pct), s.total_oos_return_pct >= 0 ? 'positive' : 'negative'],
    ['Средний OOS Sharpe', s.avg_oos_sharpe, ''],
    ['Прибыльных фолдов', s.positive_folds + ' из ' + s.folds, ''],
    ['Сделок (OOS)', s.total_oos_trades, ''],
    ['Пар', s.symbols, ''],
  ];
  document.getElementById('pf-wf-summary').innerHTML = cards.map(c =>
    `<div class="card"><div class="label">${c[0]}</div><div class="value ${c[2]}">${c[1]}</div></div>`
  ).join('');

  const body = document.getElementById('pf-wf-body');
  body.innerHTML = '';
  data.folds.forEach(f => {
    const tr = document.createElement('tr');
    const params = Object.entries(f.params).map(([k, v]) => `${k}=${v}`).join(' ');
    const retCls = f.oos_return_pct >= 0 ? 'positive' : 'negative';
    tr.innerHTML = `
      <td>${f.fold}</td>
      <td>${new Date(f.test_start).toLocaleDateString('ru-RU')} – ${new Date(f.test_end).toLocaleDateString('ru-RU')}</td>
      <td>${params}</td>
      <td class="${retCls}">${f.oos_return_pct}%</td>
      <td class="negative">${f.oos_drawdown_pct}%</td>
      <td>${f.oos_sharpe}</td>
      <td>${f.oos_trades}</td>
    `;
    body.appendChild(tr);
  });
  document.getElementById('pf-wf-wrap').style.display = 'block';
}

function switchTab(name) {
  const tabs = ['backtest','presets','paper','cc','keys','telegram','audit','ai','checks'];
  if (name === 'checks') checksLoad();
  tabs.forEach(t => {
    const el = document.getElementById('tab-' + t);
    if (el) el.style.display = t === name ? 'block' : 'none';
    const btn = document.getElementById('tab-btn-' + t);
    if (btn) btn.className = 'tab-btn' + (t === name ? ' active' : '');
  });
  document.getElementById('sidebar').classList.remove('mobile-open');
  const ov = document.getElementById('side-overlay');
  if (ov) ov.classList.remove('show');
  if (name === 'presets') presetsLoad();
  if (name === 'paper') paperLoad();
  if (name === 'cc') ccLoad();
  if (name === 'keys') keysLoad();
  if (name === 'telegram') tgLoad();
  if (name === 'audit') auditLoad();
  if (name === 'ai') aiLoad();
}

function ccStrategyParams(strategy) {
  // Собирает параметры выбранной стратегии из ТЕКУЩИХ полей вкладки «Бэктест»,
  // чтобы слот командного центра отслеживал именно проверенную конфигурацию
  // (например, Reversal с trendrsi=50), а не дефолты.
  const v = id => { const el = document.getElementById(id); return el ? el.value : undefined; };
  const pick = defs => {
    const params = {};
    defs.forEach(([apiKey, fieldId]) => {
      const val = v(fieldId);
      if (val !== undefined && val !== '') params[apiKey] = val;
    });
    return params;
  };
  if (strategy === 'sma') {
    return pick([['fast','fast'],['slow','slow'],['trend','trend'],
                 ['stop','sma-stop'],['tp','sma-tp']]);
  }
  if (strategy === 'chaos') {
    return pick([['risk','risk'],['stopmode','stopmode'],['stop','chaos-stop'],
                 ['atrperiod','atrperiod'],['atrmult','atrmult'],['tp','chaos-tp'],
                 ['trail','trail'],['mtf','mtf'],['mouthfilt','mouthfilt'],
                 ['exitline','exitline']]);
  }
  if (strategy === 'donchian') {
    return pick([['channel','dc-channel'],['atrfilt','dc-atrfilt'],['atrfm','dc-atrfm'],
                 ['risk','dc-risk'],['stopmode','dc-stopmode'],['stop','dc-stop'],
                 ['atrperiod','dc-atrperiod'],['atrmult','dc-atrmult'],
                 ['tp','dc-tp'],['trail','dc-trail']]);
  }
  if (strategy === 'reversal') {
    return pick([['rsiperiod','rv-rsiperiod'],['oversold','rv-oversold'],
                 ['exitrsi','rv-exitrsi'],['volfilt','rv-volfilt'],['volfm','rv-volfm'],
                 ['trendema','rv-trendema'],['trendrsi','rv-trendrsi'],
                 ['regime','rv-regime'],['regimeadxp','rv-regimeadxp'],
                 ['regimeadxt','rv-regimeadxt'],['regimeemap','rv-regimeemap'],
                 ['regimeemalb','rv-regimeemalb'],
                 ['risk','rv-risk'],['stopmode','rv-stopmode'],['stop','rv-stop'],
                 ['atrperiod','rv-atrperiod'],['atrmult','rv-atrmult'],
                 ['tp','rv-tp'],['trail','rv-trail']]);
  }
  // classic
  return pick([['trendema','cl-trendema'],['pattern','cl-pattern'],
               ['pullback','cl-pullback'],['risk','cl-risk'],
               ['stopmode','cl-stopmode'],['stop','cl-stop'],
               ['atrperiod','cl-atrperiod'],['atrmult','cl-atrmult'],
               ['tp','cl-tp'],['trail','cl-trail']]);
}

async function ccAddSlot() {
  const symbol = document.getElementById('cc-symbol').value.trim().toUpperCase();
  const interval = document.getElementById('cc-interval').value;
  const strategy = document.getElementById('cc-strategy').value;
  const balance = document.getElementById('cc-balance').value;
  if (!symbol) { alert('Укажите пару'); return; }
  // Параметры берём из вкладки «Бэктест», а не дефолты; комиссии тоже оттуда,
  // чтобы слот в точности повторял проверенный прогон.
  const params = ccStrategyParams(strategy);
  const fee = document.getElementById('fee');
  const slip = document.getElementById('slip');
  const feePct = fee && fee.value !== '' ? Number(fee.value) : 0.1;
  const slipPct = slip && slip.value !== '' ? Number(slip.value) : 0.05;
  try {
    const resp = await fetch('/api/watchlist_add', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({symbol, interval, strategy, balance: Number(balance),
                            fee_pct: feePct, slippage_pct: slipPct, params})
    });
    const data = await resp.json();
    if (data.error) { alert(data.error); return; }
    await ccLoad();
  } catch (e) {
    alert('Ошибка добавления: ' + e.message);
  }
}

async function ccRemoveSlot(id) {
  try {
    await fetch('/api/watchlist_remove', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({id})
    });
    await ccLoad();
  } catch (e) {
    alert('Ошибка удаления: ' + e.message);
  }
}

function ccFormatTime(ms) {
  if (!ms) return '—';
  const d = new Date(ms);
  return d.toLocaleString('ru-RU', {day:'2-digit', month:'2-digit', hour:'2-digit', minute:'2-digit'});
}

function ccParamsText(params) {
  if (!params) return 'по умолчанию';
  const entries = Object.entries(params);
  if (!entries.length) return 'по умолчанию';
  return entries.map(([k, v]) => `${k}=${v}`).join(', ');
}

function aiAddMsg(role, text) {
  const chat = document.getElementById('ai-chat');
  const cls = role === 'user' ? 'ai-user' : 'ai-bot';
  const div = document.createElement('div');
  div.className = cls;
  div.style.whiteSpace = 'pre-wrap';
  div.textContent = text;
  chat.appendChild(div);
  chat.scrollTop = chat.scrollHeight;
}

async function aiSend() {
  const input = document.getElementById('ai-input');
  const msg = input.value.trim();
  if (!msg) return;
  input.value = '';
  aiAddMsg('user', msg);
  try {
    const resp = await fetch('/api/assistant', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({message: msg})
    });
    const d = await resp.json();
    aiAddMsg('bot', d.reply || d.error || '…');
    aiLoad(); // обновить карточки/циклы после действий ассистента
  } catch (e) {
    aiAddMsg('bot', 'Ошибка связи с сервером.');
  }
}

async function aiRunCycle() {
  try {
    const resp = await fetch('/api/agent_cycle', {method: 'POST'});
    const d = await resp.json();
    if (d.error) { aiAddMsg('bot', '⚠️ ' + d.error); }
    else {
      aiAddMsg('bot', d.summary + '\\n' + d.details.map(x => {
        if (x.status !== 'ok') return '➤ ' + x.symbol + '-' + x.strategy + ': ' + (x.note || 'пропущен');
        const ch = x.changes || {};
        const parts = Object.keys(ch).map(k => k + ' ' + ch[k].from + '→' + ch[k].to);
        return '➤ ' + x.symbol + '-' + x.strategy + (parts.length ? ': ' + parts.join(', ') : ': без изменений');
      }).join('\\n'));
    }
    aiLoad();
  } catch (e) { aiAddMsg('bot', 'Ошибка запуска цикла.'); }
}

async function aiToggleSlot(id, running) {
  await fetch('/api/agent_toggle', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({slot_id: id, running: running})
  });
  aiLoad();
}

async function aiSetGoal(id) {
  const v = prompt('Цель прибыли слота (% к депозиту, пусто — сбросить):');
  if (v === null) return;
  await fetch('/api/agent_goal', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({slot_id: id, profit_target: v.trim() || null})
  });
  aiLoad();
}

async function aiLoad() {
  try {
    const resp = await fetch('/api/agent_state');
    const d = await resp.json();
    document.getElementById('ai-total').textContent = d.summary.total_slots;
    document.getElementById('ai-running').textContent = d.summary.running;
    document.getElementById('ai-open').textContent = d.summary.open_positions;
    document.getElementById('ai-conflicts').textContent = d.summary.conflicts;
    document.getElementById('ai-cycles').textContent = d.summary.cycles_total;
    const pauseBadge = d.paused
      ? '<div style="background:rgba(248,113,113,.15); color:#f87171; border:1px solid rgba(248,113,113,.35); padding:8px 12px; border-radius:10px; margin-bottom:14px; font-size:13px;">⏸️ Глобальная пауза активна — новые входы заблокированы. Циклы агента приостановлены.</div>'
      : '';
    document.getElementById('ai-pause-banner').innerHTML = pauseBadge;
    pauseRender(!!d.paused);

    const cardsEl = document.getElementById('ai-cards');
    if (!d.cards.length) {
      cardsEl.innerHTML = '<div class="sub">Нет слотов — добавьте через чат: «Создай BTC тренд-стратегию».</div>';
    } else {
      cardsEl.innerHTML = d.cards.map(c => {
        const badge = c.running
          ? '<span class="badge" style="background:rgba(34,197,94,.15); color:#22c55e;">running</span>'
          : '<span class="badge" style="background:rgba(107,114,128,.15); color:#9ca3af;">stopped</span>';
        const goal = c.profit_target != null ? ' · цель ' + c.profit_target + '%' : '';
        return `<div class="card" style="min-width:150px; text-align:left;">
          <div style="display:flex; justify-content:space-between; align-items:center;">
            <b>${c.symbol}</b> ${badge}
          </div>
          <div class="label">${c.strategy_label}</div>
          <div class="value" style="font-size:15px;">${c.total_return_pct != null ? (c.total_return_pct >= 0 ? '+' : '') + c.total_return_pct + '%' : '—'}</div>
          <div style="font-size:12px; color:#9aa0a6;">${c.win_rate_pct != null ? c.win_rate_pct + '% WR' : '—'} · ${c.total_trades} сд.${goal}</div>
          ${c.error ? '<div style="color:#ef4444; font-size:11px;">' + c.error + '</div>' : ''}
          <div style="display:flex; gap:6px; margin-top:8px;">
            <button class="secondary" style="padding:4px 10px; font-size:12px;" onclick="aiToggleSlot(${c.id}, ${c.running ? 'false' : 'true'})">${c.running ? '⏸ Стоп' : '▶ Запуск'}</button>
            <button class="secondary" style="padding:4px 10px; font-size:12px;" onclick="aiSetGoal(${c.id})">🎯</button>
          </div>
        </div>`;
      }).join('');
    }

    const cycEl = document.getElementById('ai-cycles-log');
    if (!d.cycles.length) {
      cycEl.innerHTML = '<div class="sub">Циклов ещё не было — запустите первый.</div>';
    } else {
      cycEl.innerHTML = d.cycles.map(c => {
        const lines = c.details.map(x => {
          if (x.status !== 'ok') return '<div style="color:#9aa0a6;">➤ ' + x.symbol + '-' + x.strategy + ': ' + (x.note || 'пропущен') + '</div>';
          const parts = Object.keys(x.changes || {}).map(k => k + ' ' + x.changes[k].from + '→' + x.changes[k].to);
          const chg = parts.length ? parts.join(', ') : 'без изменений';
          return '<div style="color:#9aa0a6;">➤ ' + x.symbol + '-' + x.strategy + ': ' + chg + '</div>';
        }).join('');
        return '<div style="margin-bottom:10px;"><b>✅ ' + c.summary + '</b><br>' + lines + '</div>';
      }).join('');
    }

    const cfEl = document.getElementById('ai-conflict-box');
    if (!d.conflicts.length) {
      cfEl.innerHTML = '<div style="color:#22c55e;">✅ Конфликтов нет — все открытые позиции согласованы.</div>';
    } else {
      cfEl.innerHTML = d.conflicts.map(c =>
        '<div style="color:#f87171; margin-bottom:8px;">🚨 ' + c.text + '</div>').join('');
    }
  } catch (e) {
    document.getElementById('ai-cards').innerHTML = '<div class="sub">Ошибка загрузки: ' + e + '</div>';
  }
}

async function ccLoad() {
  const cardsEl = document.getElementById('cc-cards');
  cardsEl.innerHTML = '<div class="sub">Загрузка...</div>';
  try {
    const resp = await fetch('/api/command_center');
    const data = await resp.json();

    document.getElementById('cc-total-slots').textContent = data.summary.total_slots;
    document.getElementById('cc-open-positions').textContent = data.summary.open_positions;
    document.getElementById('cc-errors').textContent = data.summary.errors;

    if (!data.slots.length) {
      cardsEl.innerHTML = '<div class="sub">Пока нет слотов — добавьте пару выше.</div>';
    } else {
      cardsEl.innerHTML = data.slots.map(s => {
        if (s.error) {
          return `<div class="card" style="text-align:left; padding:14px;">
            <div style="display:flex; justify-content:space-between;">
              <b>${s.symbol}</b>
              <button class="secondary" style="padding:2px 8px; font-size:12px;" onclick="ccRemoveSlot(${s.id})">✕</button>
            </div>
            <div class="negative" style="margin-top:6px;">${s.error}</div>
          </div>`;
        }
        const posLabel = s.in_position
          ? `<span class="badge" style="background:#1e4620; color:#4ade80;">В позиции</span>`
          : `<span class="badge" style="background:#2a2f38; color:#9aa0a6;">Вне рынка</span>`;
        const pnlCls = s.unrealized_pct > 0 ? 'positive' : (s.unrealized_pct < 0 ? 'negative' : '');
        const pnlText = s.unrealized_pct !== null ? (s.unrealized_pct > 0 ? '+' : '') + s.unrealized_pct + '%' : '—';
        return `<div class="card" style="text-align:left; padding:14px;">
          <div style="display:flex; justify-content:space-between; align-items:center;">
            <b>${s.symbol} · ${s.interval} · ${s.strategy}</b>
            <button class="secondary" style="padding:2px 8px; font-size:12px;" onclick="ccRemoveSlot(${s.id})">✕</button>
          </div>
          <div style="margin-top:8px;">${posLabel}</div>
          <div class="sub" style="margin-top:6px;">Цена: ${s.price}</div>
          <div class="sub">Последний сигнал: ${s.last_trade_type || '—'} (${ccFormatTime(s.last_trade_time)})</div>
          <div style="margin-top:6px;">Нереализ. P&L: <span class="${pnlCls}">${pnlText}</span></div>
          <div class="sub" style="margin-top:6px;">Параметры: ${ccParamsText(s.params)}</div>
        </div>`;
      }).join('');
    }

    const logBody = document.getElementById('cc-log-body');
    logBody.innerHTML = '';
    data.log.forEach(l => {
      const tr = document.createElement('tr');
      tr.innerHTML = `<td>${ccFormatTime(l.time)}</td><td>${l.symbol}</td><td>${l.strategy}</td>` +
                     `<td>${l.event}</td><td>${l.price ?? '—'}</td><td>${l.note ?? ''}</td>`;
      logBody.appendChild(tr);
    });
  } catch (e) {
    cardsEl.innerHTML = '<div class="negative">Ошибка загрузки: ' + e.message + '</div>';
  }
}

function pauseToggle() {
  const now = document.getElementById('btn-pause').classList.contains('paused');
  const action = now ? 'снять паузу' : 'поставить на паузу';
  if (!confirm(now ? 'Снять глобальную паузу? Новые входы снова разрешены.'                  : 'Поставить торговлю на паузу? Новые входы будут заблокированы\\n' +
                  'во всех слотах и в live_bot (открытые позиции не закрываются).')) return;
  fetch('/api/global_pause', {method: 'POST', headers: {'Content-Type': 'application/json'},
                              body: JSON.stringify({paused: !now})})
    .then(r => r.json())
    .then(d => { if (d.ok) { pauseRender(d.paused); if (typeof aiLoad === 'function') aiLoad(); } });
}

function pauseRender(paused) {
  const btn = document.getElementById('btn-pause');
  btn.classList.toggle('paused', paused);
  document.getElementById('pause-ico').textContent = paused ? '⏸️' : '▶️';
  document.getElementById('pause-label').textContent = paused ? 'ПАУЗА (входы заблокированы)' : 'Торговля активна';
  const dot = document.getElementById('pause-dot');
  if (dot) { dot.style.display = paused ? 'inline-block' : 'none'; }
  const mt = document.getElementById('mt-pause');
  if (mt) { mt.textContent = paused ? '⏸️' : '▶️'; mt.classList.toggle('paused', paused); }
}

function pauseInit() {
  fetch('/api/global_pause').then(r => r.json()).then(d => pauseRender(!!d.paused));
}

function tickerLoad() {
  fetch('/api/ticker').then(r => r.json()).then(d => {
    const strip = document.getElementById('ticker-strip');
    if (!strip || !d.ok) return;
    strip.innerHTML = (d.data || []).map(t => {
      const chg = t.change_pct;
      const cls = chg > 0.01 ? 'up' : (chg < -0.01 ? 'down' : 'flat');
      const arrow = chg > 0.01 ? '▲' : (chg < -0.01 ? '▼' : '•');
      const sign = chg > 0.01 ? '' : (chg < -0.01 ? '-' : '');
      return '<div class="ticker-chip"><span class="t-sym">' + t.symbol.replace('USDT','') +
             '</span><span class="t-price">$' + Number(t.price).toLocaleString('en-US', {maximumFractionDigits: 2}) +
             '</span><span class="t-chg ' + cls + '">' + arrow + ' ' + sign + Math.abs(chg).toFixed(2) + '%</span></div>';
    }).join('');
  }).catch(() => {});
}

function tickerInit() {
  tickerLoad();
  setInterval(tickerLoad, 30000);
}

function netInit() {
  const b = document.getElementById('net-badge');
  if (!b) return;
  const upd = () => b.classList.toggle('show', !navigator.onLine);
  window.addEventListener('online', upd);
  window.addEventListener('offline', upd);
  upd();
}

function presetSaveCurrent() {
  const name = document.getElementById('ps-name').value.trim();
  const err = document.getElementById('ps-error');
  err.textContent = '';
  if (!name) { err.textContent = 'Укажите имя пресета.'; return; }
  const symbol = document.getElementById('symbol').value;
  const interval = document.getElementById('interval').value;
  const strategy = document.getElementById('strategy').value;
  const params = ccStrategyParams(strategy);
  const fee = document.getElementById('fee');
  const slip = document.getElementById('slip');
  const bal = document.getElementById('balance');
  fetch('/api/presets', {method: 'POST', headers: {'Content-Type': 'application/json'},
                         body: JSON.stringify({
                           name, symbol, interval, strategy, params,
                           balance: bal && bal.value !== '' ? Number(bal.value) : 1000,
                           fee_pct: fee && fee.value !== '' ? Number(fee.value) : 0.1,
                           slippage_pct: slip && slip.value !== '' ? Number(slip.value) : 0.05
                         })})
    .then(r => r.json()).then(d => {
      if (d.error) { err.textContent = d.error; return; }
      document.getElementById('ps-name').value = '';
      presetsLoad();
    }).catch(e => { err.textContent = 'Ошибка сети: ' + e.message; });
}

function presetApply(id) {
  fetch('/api/presets_apply', {method: 'POST', headers: {'Content-Type': 'application/json'},
                               body: JSON.stringify({id})})
    .then(r => r.json()).then(d => {
      if (d.error) { alert(d.error); return; }
      alert('Слот #' + d.slot_id + ' добавлен в командный центр.');
    });
}

function presetDelete(id, name) {
  if (!confirm('Удалить пресет «' + name + '»?')) return;
  fetch('/api/presets_delete', {method: 'POST', headers: {'Content-Type': 'application/json'},
                                body: JSON.stringify({id})})
    .then(r => r.json()).then(d => { if (!d.error) presetsLoad(); });
}

function presetsLoad() {
  const cardsEl = document.getElementById('ps-cards');
  cardsEl.innerHTML = '<div class="sub">Загрузка…</div>';
  fetch('/api/presets').then(r => r.json()).then(d => {
    if (d.error || !d.presets) {
      cardsEl.innerHTML = '<div class="negative">' + (d.error || 'Ошибка загрузки') + '</div>';
      return;
    }
    if (!d.presets.length) {
      cardsEl.innerHTML = '<div class="sub">Пока нет пресетов — сохраните первую проверенную конфигурацию.</div>';
      return;
    }
    cardsEl.innerHTML = d.presets.map(p => {
      const params = Object.keys(p.params || {}).map(k => k + '=' + p.params[k]).join(', ');
      return `<div class="card" style="text-align:left; padding:14px;">
        <div style="display:flex; justify-content:space-between; align-items:center; gap:8px;">
          <b>${p.name}</b>
          <button class="secondary" style="padding:2px 8px; font-size:12px;" onclick="presetDelete(${p.id}, '${p.name.replace(/'/g, "\\'")}')">✕</button>
        </div>
        <div class="sub" style="margin-top:6px;">${p.symbol} · ${p.interval} · ${p.strategy}</div>
        <div class="sub" style="margin-top:4px;">${params || 'без параметров'}</div>
        <div class="sub" style="margin-top:4px;">Баланс $${p.balance ?? 1000} · комиссия ${p.fee_pct ?? 0.1}% · проскальз. ${p.slippage_pct ?? 0.05}%</div>
        <button style="margin-top:10px; width:100%; padding:8px;" onclick="presetApply(${p.id})">➜ В командный центр</button>
      </div>`;
    }).join('');
  }).catch(e => { cardsEl.innerHTML = '<div class="negative">Ошибка сети: ' + e.message + '</div>'; });
}

function toggleMobileNav() {
  document.getElementById('sidebar').classList.toggle('mobile-open');
  const ov = document.getElementById('side-overlay');
  if (ov) ov.classList.toggle('show');
}

function doLogin() {
  const btn = event.target;
  const pass = document.getElementById('login-password').value;
  const err = document.getElementById('login-error');
  err.textContent = '';
  if (btn && btn.disabled) return;
  if (btn) btn.disabled = true;
  const finish = () => { if (btn) btn.disabled = false; };
  fetch('/api/login', {method: 'POST', headers: {'Content-Type': 'application/json'},
                       body: JSON.stringify({password: pass})})
    .then(r => r.json().then(d => ({ok: r.ok, d})))
    .then(({ok, d}) => {
      if (d.generated_password) {
        err.style.color = '#22c55e';
        err.textContent = 'Сгенерирован пароль: ' + d.generated_password + ' (сохраните его). Вход с ним...';
        document.getElementById('login-password').value = d.generated_password;
        return fetch('/api/login', {method: 'POST', headers: {'Content-Type': 'application/json'},
                                    body: JSON.stringify({password: d.generated_password})})
          .then(r2 => r2.json().then(d2 => ({ok: r2.ok, d2})))
          .then(({ok, d2}) => {
            if (ok) { hideLogin(); window.location.reload(); }
            else err.textContent = d2.error || 'Ошибка';
          });
      }
      if (ok) { hideLogin(); window.location.reload(); }
      else err.textContent = d.error || 'Неверный пароль';
    })
    .catch(() => err.textContent = 'Ошибка сети')
    .finally(finish);
}

function doLogout() {
  fetch('/api/logout', {method: 'POST'}).then(() => window.location.reload());
}

function showLogin() {
  const ov = document.getElementById('login-overlay');
  ov.style.display = 'flex';
  document.getElementById('login-password').focus();
}
function hideLogin() { document.getElementById('login-overlay').style.display = 'none'; }

function keysLoad() {
  const err = document.getElementById('keys-error');
  err.textContent = '';
  fetch('/api/keys').then(r => r.json()).then(d => {
    if (d.error) { err.textContent = d.error; return; }
    document.getElementById('key-mask').textContent = d.api_key_set ? d.api_key : '— не задан';
    document.getElementById('secret-mask').textContent = d.api_secret_set ? '•••• (сохранён)' : '— не задан';
    document.getElementById('keys-status').style.display = (d.api_key_set || d.api_secret_set) ? 'flex' : 'none';
  });
}

function keysSave() {
  const api = document.getElementById('key-api').value.trim();
  const sec = document.getElementById('key-secret').value.trim();
  const err = document.getElementById('keys-error');
  err.textContent = '';
  if (!api || !sec) { err.textContent = 'Заполните оба поля: API Key и Secret Key'; return; }
  fetch('/api/keys', {method: 'POST', headers: {'Content-Type': 'application/json'},
                      body: JSON.stringify({api_key: api, api_secret: sec})})
    .then(r => r.json()).then(d => {
      if (d.error) { err.textContent = d.error; return; }
      document.getElementById('key-api').value = '';
      document.getElementById('key-secret').value = '';
      keysLoad();
      err.style.color = '#22c55e';
      err.textContent = 'Ключи сохранены.';
    });
}

const AUDIT_EVENTS = {
  'login': 'Вход в Skoll Trading',
  'login_failed': 'Неудачная попытка входа',
  'logout': 'Выход',
  'password_generated': 'Сгенерирован пароль',
  'keys_saved': 'Сохранены ключи Binance',
  'keys_deleted': 'Удалены ключи Binance',
  'telegram_saved': 'Сохранены Telegram-настройки',
  'telegram_deleted': 'Удалены Telegram-настройки',
  'telegram_test': 'Тестовое сообщение в Telegram',
};

function auditLoad() {
  const err = document.getElementById('audit-error');
  err.textContent = '';
  fetch('/api/audit').then(r => r.json()).then(d => {
    if (d.error) { err.textContent = d.error; return; }
    const body = document.getElementById('audit-body');
    body.innerHTML = '';
    const evs = d.events || [];
    if (!evs.length) {
      body.innerHTML = '<tr><td colspan="4" style="color:#6b7280;">Журнал пуст.</td></tr>';
      return;
    }
    evs.forEach(e => {
      const tr = document.createElement('tr');
      const cls = e.event === 'login_failed' ? 'negative' : '';
      const label = AUDIT_EVENTS[e.event] || e.event;
      tr.innerHTML = '<td>' + e.ts + '</td><td class="' + cls + '">' + label +
                     '</td><td>' + (e.detail || '') + '</td><td>' + (e.ip || '—') + '</td>';
      body.appendChild(tr);
    });
  });
}

function auditClear() {
  const err = document.getElementById('audit-error');
  err.textContent = '';
  if (!confirm('Очистить весь журнал безопасности? Это действие необратимо.')) return;
  fetch('/api/audit_clear', {method: 'POST'}).then(r => r.json()).then(d => {
    if (d.error) { err.textContent = d.error; return; }
    auditLoad();
  });
}

function checksLoad() {
  const err = document.getElementById('checks-error');
  const list = document.getElementById('checks-list');
  err.textContent = '';
  fetch('/api/checks').then(r => r.json()).then(d => {
    if (d.error) { err.textContent = d.error; return; }
    const items = d.checks || [];
    if (!items.length) { list.innerHTML = '<div class="sub">Нет доступных проверок.</div>'; return; }
    list.innerHTML = items.map(c =>
      '<button class="secondary" style="margin:0 8px 8px 0;" onclick="runCheck(\'' + c.name + '\')">▶ ' + c.label + '</button>'
    ).join('');
    list.innerHTML += '<div class="sub" style="flex-basis:100%; color:#6b7280;">' +
      items.map(c => '• ' + c.label + ': ' + c.desc).join('<br>') + '</div>';
  });
}

function runCheck(name) {
  const err = document.getElementById('checks-error');
  const out = document.getElementById('checks-output');
  err.textContent = '';
  out.textContent = 'Запуск проверки…';
  fetch('/api/checks/run', {method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({check: name})})
    .then(r => r.json()).then(d => {
      if (d.error) { err.textContent = d.error; return; }
      out.textContent = (d.output || '(пустой вывод)') +
        '\n\n── exit ' + d.exit_code + (d.exit_code === 0 ? ' — все проверки пройдены' : ' — ЕСТЬ ПРОБЛЕМЫ') + ' ──';
    })
    .catch(e => { err.textContent = 'Ошибка сети: ' + e; });
}

function checksClear() {
  document.getElementById('checks-error').textContent = '';
  document.getElementById('checks-output').textContent = 'Запустите проверку, чтобы увидеть отчёт.';
}

function tgLoad() {
  const err = document.getElementById('telegram-error');
  err.textContent = '';
  fetch('/api/telegram').then(r => r.json()).then(d => {
    if (d.error) { err.textContent = d.error; return; }
    document.getElementById('tg-token-mask').textContent = d.token_set ? d.token_mask : '— не задан';
    document.getElementById('tg-chat-mask').textContent = d.chat_id || '— не задан';
    document.getElementById('tg-webhook-mask').textContent = d.webhook_set ? '••• (сохранён)' : '— не задан';
    document.getElementById('telegram-status').style.display = (d.token_set || d.chat_id) ? 'flex' : 'none';
  });
}

function tgSave() {
  const token = document.getElementById('tg-token').value.trim();
  const chat = document.getElementById('tg-chat').value.trim();
  const webhook = document.getElementById('tg-webhook').value.trim();
  const err = document.getElementById('telegram-error');
  err.textContent = '';
  if (!token || !chat) { err.textContent = 'Заполните и токен бота, и chat id'; return; }
  fetch('/api/telegram', {method: 'POST', headers: {'Content-Type': 'application/json'},
                          body: JSON.stringify({token, chat_id: chat, webhook_url: webhook})})
    .then(r => r.json()).then(d => {
      if (d.error) { err.textContent = d.error; return; }
      document.getElementById('tg-token').value = '';
      document.getElementById('tg-chat').value = '';
      document.getElementById('tg-webhook').value = '';
      tgLoad();
      err.style.color = '#22c55e';
      err.textContent = 'Telegram-настройки сохранены.';
    });
}

function tgDelete() {
  const err = document.getElementById('telegram-error');
  err.textContent = '';
  if (!confirm('Удалить сохранённые Telegram-настройки?')) return;
  fetch('/api/telegram', {method: 'DELETE'}).then(r => r.json()).then(d => {
    if (d.error) { err.textContent = d.error; return; }
    tgLoad();
    err.style.color = '#22c55e';
    err.textContent = 'Telegram-настройки удалены.';
  });
}

function tgTest() {
  const token = document.getElementById('tg-token').value.trim();
  const chat = document.getElementById('tg-chat').value.trim();
  const err = document.getElementById('telegram-error');
  err.textContent = '';
  fetch('/api/telegram_test', {method: 'POST', headers: {'Content-Type': 'application/json'},
                               body: JSON.stringify({token, chat_id: chat})})
    .then(r => r.json()).then(d => {
      if (d.error) { err.textContent = d.error; return; }
      err.style.color = '#22c55e';
      err.textContent = d.message || 'Тестовое сообщение отправлено.';
    });
}

function keysDelete() {
  const err = document.getElementById('keys-error');
  err.textContent = '';
  if (!confirm('Удалить сохранённые API-ключи Binance?')) return;
  fetch('/api/keys', {method: 'DELETE'}).then(r => r.json()).then(d => {
    if (d.error) { err.textContent = d.error; return; }
    keysLoad();
    err.style.color = '#e6e6e6';
    err.textContent = 'Ключи удалены.';
  });
}

function loadRecommendedConfig() {
  const set = (id, v) => { const el = document.getElementById(id); if (el) el.value = v; };
  set('strategy', 'reversal');
  set('interval', '1h');
  set('limit', '1000');
  set('balance', '1000');
  set('fee', '0.1');
  set('slip', '0.05');
  set('rv-rsiperiod', '14');
  set('rv-oversold', '30');
  set('rv-exitrsi', '70');
  set('rv-volfilt', '20');
  set('rv-volfm', '1.0');
  set('rv-trendema', '0');
  set('rv-trendrsi', '50');
  set('rv-risk', '2');
  set('rv-stopmode', 'pct');
  set('rv-stop', '3');
  set('rv-atrperiod', '14');
  set('rv-atrmult', '3');
  set('rv-tp', '0');
  set('rv-trail', '0');
  document.querySelectorAll('.pf-sym').forEach(c => c.checked = true);
  renderStrategyToggles();
  applyStrategyFilters();
  toggleStrategyFields();
  toggleStopModeFields();
  toggleRegimeFields();
  saveSettings();
  switchTab('backtest');
  document.getElementById('loading').textContent = 'Рекомендуемая конфигурация загружена. Считаю портфель-ориентир...';
  runPortfolio();
}

async function paperAddTrade() {
  const date = document.getElementById('pp-date').value;
  const symbol = document.getElementById('pp-symbol').value;
  const entry = document.getElementById('pp-entry').value;
  const exit = document.getElementById('pp-exit').value;
  const signal = document.getElementById('pp-signal').value;
  const latency = document.getElementById('pp-latency').value;
  const note = document.getElementById('pp-note').value;
  if (!date) { document.getElementById('paper-error').textContent = 'Укажите дату закрытия сделки'; return; }
  if (!(parseFloat(entry) > 0) || !(parseFloat(exit) > 0)) { document.getElementById('paper-error').textContent = 'Укажите цены входа и выхода (больше нуля)'; return; }
  const body = {date, symbol, entry: parseFloat(entry), exit: parseFloat(exit), note};
  if (signal !== '') body.signal = parseFloat(signal);
  if (latency !== '') body.latency = parseFloat(latency);
  document.getElementById('paper-error').textContent = '';
  try {
    const resp = await fetch('/api/paper_trade', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
    const data = await resp.json();
    if (data.error) { document.getElementById('paper-error').textContent = data.error; return; }
    document.getElementById('pp-entry').value = '';
    document.getElementById('pp-exit').value = '';
    document.getElementById('pp-signal').value = '';
    document.getElementById('pp-latency').value = '';
    document.getElementById('pp-note').value = '';
    paperLoad();
  } catch (e) { document.getElementById('paper-error').textContent = 'Ошибка запроса: ' + e; }
}

async function paperDeleteTrade(id) {
  try {
    const resp = await fetch('/api/paper_delete', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({id})});
    const data = await resp.json();
    if (data.error) { document.getElementById('paper-error').textContent = data.error; return; }
    paperLoad();
  } catch (e) { document.getElementById('paper-error').textContent = 'Ошибка запроса: ' + e; }
}

async function paperClearAll() {
  if (!confirm('Удалить все сделки журнала?')) return;
  try {
    await fetch('/api/paper_clear', {method: 'POST'});
    paperLoad();
  } catch (e) { document.getElementById('paper-error').textContent = 'Ошибка запроса: ' + e; }
}

async function paperLoad() {
  const balance = document.getElementById('pp-balance').value || '1000';
  const fee = document.getElementById('pp-fee').value || '0.1';
  const iter = document.getElementById('pp-iter').value || '2000';
  const fill = document.getElementById('pp-fill').checked ? '1' : '0';
  const match = document.getElementById('pp-match').checked ? '1' : '0';
  document.getElementById('paper-error').textContent = '';
  document.getElementById('paper-loading').textContent = 'Считаю метрики журнала...';
  try {
    const resp = await fetch(`/api/paper_state?balance=${balance}&fee=${fee}&iterations=${iter}&fill=${fill}&match=${match}`);
    const data = await resp.json();
    document.getElementById('paper-loading').textContent = '';
    if (data.error) { document.getElementById('paper-error').textContent = data.error; renderPaperEmpty(); return; }
    renderPaper(data);
  } catch (e) {
    document.getElementById('paper-loading').textContent = '';
    document.getElementById('paper-error').textContent = 'Ошибка запроса: ' + e;
  }
}

function renderPaperEmpty() {
  document.getElementById('pp-metrics').style.display = 'none';
  document.getElementById('pp-chart-wrap').style.display = 'none';
  document.getElementById('pp-gates').style.display = 'none';
  document.getElementById('pp-verdict').style.display = 'none';
  if (charts.ppChart) charts.ppChart.destroy();
  document.getElementById('pp-count').textContent = 0;
  document.getElementById('pp-trades-body').innerHTML = '';
}

function renderPaper(data) {
  const m = data.metrics;
  const money = v => '$' + Number(v).toLocaleString('ru-RU', {maximumFractionDigits: 2});
  const signed = v => (v >= 0 ? '+' : '') + v + '%';
  const cards = [
    ['Сделок', m.total_trades, ''],
    ['Итоговый баланс', money(m.final_balance), m.total_return_pct >= 0 ? 'positive' : 'negative'],
    ['Доходность', signed(m.total_return_pct), m.total_return_pct >= 0 ? 'positive' : 'negative'],
    ['Win rate', m.win_rate_pct + '%', m.win_rate_pct >= 45 ? 'positive' : 'negative'],
    ['Средняя сделка', signed(m.avg_trade_pct), m.avg_trade_pct >= 0 ? 'positive' : 'negative'],
    ['Profit factor', m.profit_factor, m.profit_factor >= 1.1 ? 'positive' : 'negative'],
    ['Макс. просадка', m.max_drawdown_pct + '%', 'negative'],
    ['Проскальз. (мед.)', m.slippage_median_pct == null ? 'нет данных' : m.slippage_median_pct + '%', m.slippage_median_pct != null && m.slippage_median_pct <= 0.10 ? 'positive' : 'negative'],
    ['Задержка (мед.)', m.latency_median_s == null ? 'нет данных' : m.latency_median_s + ' сек', m.latency_median_s != null && m.latency_median_s <= 60 ? 'positive' : ''],
    ['Прибыльных недель', m.profitable_weeks + '/' + m.total_weeks, ''],
  ];
  document.getElementById('pp-metrics').innerHTML = cards.map(c =>
    `<div class="card"><div class="label">${c[0]}</div><div class="value ${c[2]}">${c[1]}</div></div>`
  ).join('');
  document.getElementById('pp-metrics').style.display = 'grid';

  const verdictEl = document.getElementById('pp-verdict-text');
  verdictEl.textContent = data.verdict;
  verdictEl.className = 'value ' + (data.verdict.startsWith('ПРОЙДЕНО') ? 'positive' : (data.verdict.startsWith('СТОП') ? 'negative' : ''));
  document.getElementById('pp-verdict').style.display = 'block';

  renderPaperChart(data);
  renderGateTable('pp-gate1-body', data.gates.gate1);
  renderGateTable('pp-gate2-body', data.gates.gate2);
  document.getElementById('pp-gates').style.display = 'block';

  const body = document.getElementById('pp-trades-body');
  body.innerHTML = '';
  document.getElementById('pp-count').textContent = data.trades.length;
  const feePct = parseFloat(document.getElementById('pp-fee').value) || 0.1;
  data.trades.slice().reverse().forEach(t => {
    const pnl = t.entry > 0 ? (t.exit / t.entry - 1) * 100 - 2 * feePct : 0;
    const tr = document.createElement('tr');
    tr.innerHTML = `
      <td>${t.date}</td>
      <td><span class="badge">${t.symbol}</span></td>
      <td>$${t.entry}</td>
      <td>$${t.exit}</td>
      <td class="${pnl >= 0 ? 'positive' : 'negative'}">${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)}%</td>
      <td><button class="secondary" onclick="paperDeleteTrade(${t.id})">✕</button></td>
    `;
    body.appendChild(tr);
  });
}

function renderGateTable(tbodyId, items) {
  const body = document.getElementById(tbodyId);
  body.innerHTML = '';
  items.forEach(g => {
    const tr = document.createElement('tr');
    tr.innerHTML = `
      <td>${g.label}</td>
      <td>${g.value}</td>
      <td>${g.threshold}</td>
      <td class="${g.passed ? 'positive' : 'negative'}">${g.passed ? '✅' : '❌'}</td>
    `;
    body.appendChild(tr);
  });
}

function renderPaperChart(data) {
  const eq = data.metrics.equity_curve;
  const corr = data.corridor;
  const labels = eq.map((_, i) => i === 0 ? 'старт' : '#' + i);
  const band = v => eq.map((_, i) => (i === 0 || !corr) ? null : corr[v][i - 1]);
  const datasets = [
    {label: 'Факт (журнал)', data: eq, borderColor: '#3b82f6', backgroundColor: 'rgba(59,130,246,0.08)', fill: true, pointRadius: 0, borderWidth: 2, order: 2},
  ];
  if (corr) {
    datasets.push({label: 'p95 MC', data: band('95'), borderColor: 'rgba(34,197,94,0.5)', borderDash: [4,3], pointRadius: 0, borderWidth: 1, fill: false, order: 3});
    datasets.push({label: 'Коридор p5–p95', data: band('5'), borderColor: 'rgba(34,197,94,0.5)', borderDash: [4,3], pointRadius: 0, borderWidth: 1, fill: '-1', backgroundColor: 'rgba(34,197,94,0.06)', order: 3});
    datasets.push({label: 'Медиана MC', data: band('50'), borderColor: '#f59e0b', borderDash: [2,3], pointRadius: 0, borderWidth: 1.2, fill: false, order: 3});
    datasets.push({label: 'p10 MC', data: band('10'), borderColor: 'rgba(168,85,247,0.6)', borderDash: [1,2], pointRadius: 0, borderWidth: 1, fill: false, order: 3});
  }
  renderOrUpdate('ppChart', {
    type: 'line',
    data: {labels, datasets},
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      interaction: {mode: 'index', intersect: false},
      scales: {
        x: {ticks: {color: '#9aa0a6', maxTicksLimit: 15, maxRotation: 0, autoSkip: true}, grid: {color: '#232833'}},
        y: {ticks: {color: '#9aa0a6'}, grid: {color: '#232833'}},
      },
      plugins: {legend: {labels: {color: '#e6e6e6', boxWidth: 12, font: {size: 11}}}}
    }
  });
  document.getElementById('pp-chart-wrap').style.display = 'block';
}


loadSettings();
initSidebar();
renderStrategyToggles();
applyStrategyFilters();
toggleStrategyFields();
toggleStopModeFields();
toggleRegimeFields();
pauseInit();
tickerInit();
netInit();
if ('serviceWorker' in navigator) {
  window.addEventListener('load', () => { navigator.serviceWorker.register('/sw.js').catch(() => {}); });
}
fetch('/api/auth_status').then(r => r.json()).then(d => {
  if (!d.authed) { showLogin(); return; }
  const start = () => runBacktest();
  if (document.readyState === 'loading') window.addEventListener('load', start);
  else start();
});
</script>
</body>
</html>
"""


@app.route("/api/login", methods=["POST"])
def login():
    body = request.get_json(silent=True) or {}
    password = body.get("password", "")
    ip = client_ip()
    if not is_auth_configured():
        # Первый запуск: если пользователь ввёл пароль — используем его,
        # иначе (flask run/WSGI без DASH_PASSWORD) генерируем и отдаём один раз.
        if password:
            set_dashboard_password(password)
        else:
            password = ensure_dashboard_password()
            audit_log("password_generated", "первый запуск без DASH_PASSWORD",
                      ip)
            return jsonify({"generated_password": password,
                            "error": "Пароль не был настроен — сгенерирован "
                                     "новый. Сохраните его."}), 200
    # Защита от перебора пароля: после MAX_LOGIN_ATTEMPTS неудачных попыток
    # за LOGIN_LOCK_WINDOW_SEC секунд с одного IP вход блокируется (429).
    if recent_failed_logins(ip) >= MAX_LOGIN_ATTEMPTS:
        audit_log("login_blocked", "блокировка перебора пароля", ip)
        return jsonify({"error": "Слишком много неудачных попыток. "
                                 "Попробуйте через несколько минут."}), 429
    if verify_dashboard_password(password):
        session["authed"] = True
        _clear_failed_logins(ip)
        audit_log("login", "успешный вход", ip)
        return jsonify({"ok": True})
    audit_log("login_failed", "неверный пароль", ip)
    return jsonify({"error": "Неверный пароль"}), 401


@app.route("/api/logout", methods=["POST"])
def logout():
    if session.get("authed"):
        audit_log("logout", "выход из дашборда", client_ip())
    session.pop("authed", None)
    return jsonify({"ok": True})


@app.route("/api/auth_status")
def auth_status():
    return jsonify({"authed": bool(session.get("authed")),
                    "configured": is_auth_configured()})


@app.route("/api/keys", methods=["GET"])
def api_keys_get():
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    keys = get_saved_api_keys()
    return jsonify({"api_key": mask_key(keys["api_key"]),
                    "api_key_set": bool(keys["api_key"]),
                    "api_secret_set": bool(keys["api_secret"])})


@app.route("/api/keys", methods=["POST"])
def api_keys_save():
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    body = request.get_json(silent=True) or {}
    api_key = str(body.get("api_key", "")).strip()
    api_secret = str(body.get("api_secret", "")).strip()
    if not api_key or not api_secret:
        return jsonify({"error": "Укажите и API Key, и Secret Key"}), 400
    save_api_keys(api_key, api_secret)
    audit_log("keys_saved", mask_key(api_key), client_ip())
    return jsonify({"ok": True, "api_key": mask_key(api_key)})


@app.route("/api/keys", methods=["DELETE"])
def api_keys_delete():
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    delete_saved_api_keys()
    audit_log("keys_deleted", "ключи Binance удалены", client_ip())
    return jsonify({"ok": True})


@app.route("/api/telegram")
def api_telegram_get():
    """Сохранённые Telegram-настройки (токен только маской)."""
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    s = get_saved_telegram_settings()
    return jsonify({"token_set": bool(s["token"]),
                    "token_mask": mask_key(s["token"]),
                    "chat_id": s["chat_id"] or "",
                    "webhook_set": bool(s["webhook_url"])})


@app.route("/api/telegram", methods=["POST"])
def api_telegram_save():
    """Сохраняет Telegram-настройки из дашборда (fallback к .env для бота)."""
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    body = request.get_json(silent=True) or {}
    token = str(body.get("token", "")).strip()
    chat_id = str(body.get("chat_id", "")).strip()
    webhook_url = str(body.get("webhook_url", "")).strip()
    if not token or not chat_id:
        return jsonify({"error": "Укажите и токен бота, и chat id"}), 400
    save_telegram_settings(token, chat_id, webhook_url)
    audit_log("telegram_saved", mask_key(token), client_ip())
    return jsonify({"ok": True, "token_mask": mask_key(token)})


@app.route("/api/telegram", methods=["DELETE"])
def api_telegram_delete():
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    delete_saved_telegram_settings()
    audit_log("telegram_deleted", "Telegram-настройки удалены", client_ip())
    return jsonify({"ok": True})


@app.route("/api/telegram_test", methods=["POST"])
def api_telegram_test():
    """Проверяет связку токен+chat id: шлёт тестовое сообщение в Telegram."""
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    body = request.get_json(silent=True) or {}
    token = str(body.get("token", "")).strip()
    chat_id = str(body.get("chat_id", "")).strip()
    # Если поля пустые — пробуем сохранённые
    if not token or not chat_id:
        s = get_saved_telegram_settings()
        token = token or s["token"]
        chat_id = chat_id or s["chat_id"]
    ok, message = telegram_test_send(token, chat_id)
    if not ok:
        return jsonify({"error": message}), 400
    audit_log("telegram_test", "тестовое сообщение в Telegram", client_ip())
    return jsonify({"ok": True, "message": message})


@app.route("/api/audit")
def api_audit():
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    limit = request.args.get("limit", AUDIT_LIMIT, type=int)
    return jsonify({"events": audit_list(min(max(limit, 1), 200))})


def audit_clear():
    conn = sqlite3.connect(DB_PATH)
    try:
        _ensure_audit_schema(conn)
        conn.execute("DELETE FROM audit")
        conn.commit()
    finally:
        conn.close()


@app.route("/api/audit_clear", methods=["POST"])
def api_audit_clear():
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    audit_clear()
    audit_log("audit_cleared", "журнал безопасности очищен", client_ip())
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# Вкладка «Проверки»: запуск скриптов проверки прямо из дашборда
# ---------------------------------------------------------------------------

# Белый список скриптов, которые можно запустить из UI. Произвольные команды
# не выполняются: только имя из этого словаря. Каждый скрипт печатает отчёт
# в stdout и возвращает exit-код 0/1 (0 = всё в порядке) — для Планировщика
# и для вкладки «Проверки» семантика одна.
CHECK_SCRIPTS = {
    "alert_healthcheck": {
        "label": "Канал алертов (webhook/Telegram)",
        "desc": "Шлёт РЕАЛЬНЫЙ тестовый алерт через live_bot._alert и "
                 "независимо проверяет доставку каждого настроенного канала "
                 "(webhook HTTP <400, Telegram ok=true). Отчёт: ДОСТАВЛЕНО/СБОЙ "
                 "по каждому каналу, exit 0 = все каналы живы.",
        "script": "alert_healthcheck.py",
        "args": [],
    },
    "failure_sim": {
        "label": "Симулятор отказов live_bot",
        "desc": "7 сценариев отказов (обрыв сети, частичные филлы, "
                 "сработавший биржевой стоп, дублирующие ордера) — бот "
                 "переживает каждый без потери позиций и без дублей. "
                 "Exit 0 = все сценарии пройдены.",
        "script": "failure_sim.py",
        "args": [],
    },
}


@app.route("/api/checks")
def api_checks():
    """Список доступных проверок (имя, подпись, описание)."""
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    return jsonify({"checks": [
        {"name": name, "label": cfg["label"], "desc": cfg["desc"]}
        for name, cfg in CHECK_SCRIPTS.items()]})


@app.route("/api/checks/run", methods=["POST"])
def api_checks_run():
    """Запускает скрипт проверки из белого списка, возвращает отчёт + exit-код.

    Используется вкладкой «Проверки»: кнопка запускает проверку прямо из UI,
    вывод скрипта показывается в браузере. Таймаут 3 минуты — симулятор
    отказов без сети работает секунды, канал алертов — тоже. Запуск через
    subprocess: тот же интерпретатор python, что и дашборд.
    """
    if not session.get("authed"):
        return jsonify({"error": "Требуется авторизация"}), 401
    body = request.get_json(silent=True) or {}
    name = (body.get("check") or "").strip()
    cfg = CHECK_SCRIPTS.get(name)
    if not cfg:
        return jsonify({"error": "Неизвестная проверка: %s" % name}), 400
    script_path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               cfg["script"])
    if not os.path.exists(script_path):
        return jsonify({"error": "Скрипт не найден: %s" % cfg["script"]}), 500
    try:
        # PYTHONIOENCODING=utf-8: дочерний процесс (скрипт проверки) пишет
        # кириллицу в stdout через конвейер; без этого на Windows (cp1251)
        # вывод пришёл бы в кодировке локали и отчёт в браузере был бы
        # «кракозябрами». Ошибки декодирования не роняют запрос (replace).
        env = dict(os.environ)
        env["PYTHONIOENCODING"] = "utf-8"
        proc = subprocess.run(
            [sys.executable, script_path] + cfg["args"],
            capture_output=True, text=True, timeout=180,
            encoding="utf-8", errors="replace", env=env)
    except subprocess.TimeoutExpired:
        return jsonify({"error": "Проверка не завершилась за 3 минуты"}), 504
    except Exception as e:
        return jsonify({"error": "Не удалось запустить проверку: %s" % e}), 500
    output = (proc.stdout or "") + (proc.stderr or "")
    # Не отдаём в UI больше 20 000 символов отчёта.
    return jsonify({"ok": True, "check": name,
                    "exit_code": proc.returncode,
                    "output": output[-20000:]})


@app.route("/manifest.json")
def serve_manifest():
    """PWA-манифест (публичный)."""
    return send_from_directory(app.static_folder, "manifest.json",
                               mimetype="application/manifest+json")


@app.route("/sw.js")
def serve_sw():
    """Service worker: оффлайн-оболочка терминала (публичный, scope = корень)."""
    resp = send_from_directory(app.static_folder, "sw.js",
                               mimetype="application/javascript")
    resp.headers["Service-Worker-Allowed"] = "/"
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.route("/")
def index():
    return render_template_string(INDEX_HTML)


# Секретный ключ сессий должен быть установлен до первой обработки запроса.
# Побочный эффект: при импорте app.py (в т.ч. из live_bot.py/test_app.py)
# в реальную klines_cache.db один раз добавляется таблица settings и ключ.
app.secret_key = _get_or_create_secret_key()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    print("=" * 60)
    print("Сервер запущен. Открой в браузере: http://127.0.0.1:%d" % port)
    dash_pass = ensure_dashboard_password()
    if dash_pass:
        print("Авторизация: сгенерирован пароль дашборда -> %s" % dash_pass)
        print("Сохраните его! При следующем запуске пароль будет тот же.")
    else:
        print("Авторизация: пароль задан (DASH_PASSWORD или сохранённый)")
    print("Чтобы остановить — нажми Ctrl+C в этом окне терминала.")
    print("=" * 60)
    app.run(host="127.0.0.1", port=port, debug=False)
