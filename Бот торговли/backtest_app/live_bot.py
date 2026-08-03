# -*- coding: utf-8 -*-
"""live_bot.py — торговый бот Reversal для Binance (бумага → тестнет → реально).

Потребляет структурированные решения signal_monitor.decision_for_symbol
(та же проверенная логика, что в дашборде) и исполняет их на Binance.

Режимы (--mode):
  paper   (по умолчанию) — НИЧЕГО не покупает и не продаёт. Считает решения
          по живым свечам, логирует «что бы открыл/закрыл» в журнал
          (paper_trades), ведёт симуляцию баланса и позиций в
          live_bot_state.json. Используется для бумажной торговли.
  testnet — реальные ордера на ТЕСТНЕТЕ Binance (нужны тестнет-ключи).
  real    — реальные ордера на живом счёте. Требует --confirm-real и
          ключей из переменных окружения BINANCE_API_KEY/BINANCE_API_SECRET.

Безопасность:
  - Kill-switch: создайте файл live_bot.KILL рядом с ботом — он закроет
    все позиции и остановится. Удалите файл, чтобы разрешить входы снова.
  - Дневной лимит убытка (--daily-loss-pct): при превышении новые входы
    запрещены до конца дня (UTC).
  - Максимум одновременных позиций (--max-positions).
  - Риск на сделку --risk-pct % от эквити, стоп --stop-pct % от входа.

Примеры:
  python live_bot.py --mode paper --watch 15
  python live_bot.py --mode testnet --watch 15
  python live_bot.py --mode real --confirm-real --watch 15

Это НЕ финансовая рекомендация. Торговля на реальном счёте рискованна.
"""
import argparse
import calendar
import hashlib
import hmac
import json
import logging
import os
import sys
import threading
import time
import urllib.parse
from logging.handlers import RotatingFileHandler

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import app  # noqa: E402
import signal_monitor  # noqa: E402

STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                          "live_bot_state.json")
KILL_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                         "live_bot.KILL")
HEARTBEAT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                              "live_bot.heartbeat")
LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        "live_bot.log")

# Логирование: и в консоль (как раньше), и в файл с ротацией (5 файлов по
# 5 МБ) — чтобы разбор инцидентов был возможен и через недели работы, не
# только по тому, что случайно осталось в окне терминала.
_logger = logging.getLogger("live_bot")
_logger.setLevel(logging.INFO)
if not _logger.handlers:
    _fmt = logging.Formatter("[%(asctime)s] %(message)s",
                             datefmt="%Y-%m-%d %H:%M:%S")
    _file_handler = RotatingFileHandler(LOG_FILE, maxBytes=5 * 1024 * 1024,
                                        backupCount=5, encoding="utf-8")
    _file_handler.setFormatter(_fmt)
    _logger.addHandler(_file_handler)
    _console_handler = logging.StreamHandler(sys.stdout)
    _console_handler.setFormatter(_fmt)
    _logger.addHandler(_console_handler)

SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "DOGEUSDT"]
INTERVAL = "1h"
LIMIT = 300

API_BASE = os.environ.get("BINANCE_API_BASE", "https://api.binance.com")
# Официальный адрес тестнета — testnet.binance.spot, но у части провайдеров
# он не резолвится (DNS). Резервный адрес — testnet.binance.vision (тот же
# тестнет-спот). Адрес можно задать принудительно через BINANCE_TESTNET_BASE.
TESTNET_BASES = ["https://testnet.binance.spot",
                 "https://testnet.binance.vision"]

_testnet_base_cache = None


def resolve_testnet_base():
    """Возвращает первый доступный тестнет-хост (кэшируется).

    Порядок: переменная окружения BINANCE_TESTNET_BASE -> testnet.binance.spot
    -> testnet.binance.vision. Проверка — лёгкий GET /api/v3/ping.
    """
    global _testnet_base_cache
    if _testnet_base_cache is not None:
        return _testnet_base_cache
    env_base = os.environ.get("BINANCE_TESTNET_BASE", "").strip()
    candidates = ([env_base] if env_base else []) + TESTNET_BASES
    for base in candidates:
        try:
            resp = requests.get("%s/api/v3/ping" % base, timeout=5)
            if resp.status_code == 200:
                _testnet_base_cache = base
                return base
        except Exception:
            continue
    # Полный отказ НЕ кэшируем: у пользователя может быть временный сбой
    # DNS (например, .spot не резолвится) — следующая попытка резолвится
    # заново, а не навсегда застревает на мёртвом хосте.
    return TESTNET_BASES[0]


class BinanceError(RuntimeError):
    pass


class BinanceClient:
    """Тонкий клиент Binance Spot: подпись HMAC-SHA256, маркет-ордера."""

    # Коды, при которых имеет смысл повторить GET-запрос (сетевой сбой /
    # временная перегрузка биржи). Ордера (POST) НИКОГДА не повторяем
    # автоматически: повтор POST market_buy/sell при неопределённом
    # результате первой попытки рискует создать дублирующий ордер.
    RETRYABLE_STATUS = {418, 429, 500, 502, 503, 504}

    def __init__(self, api_key="", api_secret="", testnet=False, base=None,
                 recv_window=10000):
        self.api_key = api_key
        self.api_secret = api_secret
        if base:
            self.base = base
        elif testnet:
            self.base = resolve_testnet_base()
        else:
            self.base = API_BASE
        self.testnet = testnet
        # recvWindow: допуск на рассинхронизацию часов клиента с сервером
        # Binance (по умолчанию у Binance 5000мс). Ставим с запасом, чтобы
        # небольшой дрейф часов не ронял КАЖДЫЙ подписанный запрос.
        self.recv_window = recv_window

    def _signed(self, method, path, params=None, retry=False):
        """Выполняет подписанный запрос к приватному эндпоинту.

        retry=True разрешает повтор при временных ошибках (418/429/5xx) и
        сетевых сбоях — используем это ТОЛЬКО для идемпотентных чтений
        (баланс, статусы ордеров), никогда для создания ордеров (POST /order).
        """
        if not self.api_key or not self.api_secret:
            raise BinanceError("Нет API-ключей: задайте BINANCE_API_KEY и "
                               "BINANCE_API_SECRET")
        params = dict(params or {})
        params.setdefault("recvWindow", self.recv_window)
        attempts = 3 if retry else 1
        last_err = None
        for attempt in range(attempts):
            params["timestamp"] = int(time.time() * 1000)
            query = urllib.parse.urlencode(params)
            sig = hmac.new(self.api_secret.encode("utf-8"),
                           query.encode("utf-8"), hashlib.sha256).hexdigest()
            url = "%s%s?%s&signature=%s" % (self.base, path, query, sig)
            headers = {"X-MBX-APIKEY": self.api_key}
            try:
                resp = requests.request(method, url, headers=headers, timeout=15)
            except requests.RequestException as e:
                last_err = BinanceError("сетевая ошибка: %s" % e)
                if retry and attempt < attempts - 1:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                raise last_err
            if resp.status_code >= 400:
                last_err = BinanceError("%s: %s" % (resp.status_code,
                                                     resp.text[:200]))
                if (retry and resp.status_code in self.RETRYABLE_STATUS
                        and attempt < attempts - 1):
                    time.sleep(1.5 * (attempt + 1))
                    continue
                raise last_err
            return resp.json()
        raise last_err

    def get_balance(self, asset="USDT"):
        data = self._signed("GET", "/api/v3/account", retry=True)
        for item in data.get("balances", []):
            if item["asset"] == asset:
                return float(item.get("free", 0.0))
        return 0.0

    def get_price(self, symbol):
        resp = requests.get("%s/api/v3/ticker/price" % self.base,
                            params={"symbol": symbol}, timeout=15)
        if resp.status_code >= 400:
            raise BinanceError("%s: %s" % (resp.status_code, resp.text[:200]))
        return float(resp.json()["price"])

    def _symbol_info_cache(self):
        """exchangeInfo, кэшируется: шаг лота (LOT_SIZE), минимальная сумма
        ордера (MIN_NOTIONAL/NOTIONAL) и базовый актив пары (для сверки
        реального баланса на бирже с локальным состоянием бота)."""
        cache = getattr(self, "_info_cache", None)
        if cache is None:
            resp = requests.get("%s/api/v3/exchangeInfo" % self.base,
                                timeout=15)
            if resp.status_code >= 400:
                raise BinanceError("%s: %s" % (resp.status_code,
                                               resp.text[:200]))
            cache = {}
            for s in resp.json().get("symbols", []):
                info = {"step_size": 0.000001, "min_notional": 0.0,
                        "base_asset": s.get("baseAsset", "")}
                for f in s.get("filters", []):
                    ft = f.get("filterType")
                    if ft == "LOT_SIZE":
                        try:
                            info["step_size"] = float(f.get("stepSize", "0"))
                        except (TypeError, ValueError):
                            pass
                    elif ft in ("MIN_NOTIONAL", "NOTIONAL"):
                        try:
                            info["min_notional"] = float(
                                f.get("minNotional") or f.get("notional") or 0)
                        except (TypeError, ValueError):
                            pass
                cache[s["symbol"]] = info
            self._info_cache = cache
        return cache

    def get_step_size(self, symbol):
        """Шаг лота пары из exchangeInfo (кэшируется). 1e-6 по умолчанию."""
        info = self._symbol_info_cache().get(symbol)
        return info["step_size"] if info else 0.000001

    def get_min_notional(self, symbol):
        """Минимальная сумма ордера в валюте котировки (например, USDT)."""
        info = self._symbol_info_cache().get(symbol)
        return info["min_notional"] if info else 0.0

    def get_base_asset(self, symbol):
        """Базовый актив пары (BTCUSDT -> BTC) — для сверки баланса."""
        info = self._symbol_info_cache().get(symbol)
        return info["base_asset"] if info else ""

    def market_buy(self, symbol, quote_qty):
        return self._signed("POST", "/api/v3/order", {
            "symbol": symbol, "side": "BUY", "type": "MARKET",
            "quoteOrderQty": str(quote_qty)})

    def market_sell(self, symbol, quantity):
        return self._signed("POST", "/api/v3/order", {
            "symbol": symbol, "side": "SELL", "type": "MARKET",
            "quantity": str(quantity)})

    def place_stop_loss_limit(self, symbol, quantity, stop_price, limit_price):
        """Ставит защитный STOP_LOSS_LIMIT sell-ордер НА СТОРОНЕ БИРЖИ.

        В отличие от «ментального» стопа (проверка в цикле бота), этот
        ордер сработает даже если процесс бота упадёт или зависнет между
        циклами — биржа исполнит его сама при достижении stop_price.
        limit_price ставится немного НИЖЕ stop_price (буфер), чтобы ордер
        успел исполниться при быстром движении цены вниз.
        """
        return self._signed("POST", "/api/v3/order", {
            "symbol": symbol, "side": "SELL", "type": "STOP_LOSS_LIMIT",
            "quantity": str(quantity), "stopPrice": str(stop_price),
            "price": str(limit_price), "timeInForce": "GTC"})

    def cancel_order(self, symbol, order_id):
        """Отменяет конкретный ордер по id (не все ордера по паре)."""
        return self._signed("DELETE", "/api/v3/order",
                            {"symbol": symbol, "orderId": str(order_id)})

    def get_order(self, symbol, order_id):
        """Статус конкретного ордера (FILLED/CANCELED/NEW/...)."""
        return self._signed("GET", "/api/v3/order",
                            {"symbol": symbol, "orderId": str(order_id)},
                            retry=True)

    def open_orders(self, symbol=None):
        params = {}
        if symbol:
            params["symbol"] = symbol
        return self._signed("GET", "/api/v3/openOrders", params, retry=True)

    def cancel_all(self, symbol=None):
        try:
            self._signed("DELETE", "/api/v3/openOrders",
                         {"symbol": symbol} if symbol else {})
        except BinanceError:
            pass


def _log(msg):
    _logger.info(msg)


TELEGRAM_API = "https://api.telegram.org/bot%s/sendMessage"


def reply_keyboard_markup():
    """ReplyKeyboard: кнопки команд для управления с телефона касаниями.

    Возвращает dict для параметра reply_markup в sendMessage. Кнопка-строка
    шлёт текст кнопки как обычное сообщение, поэтому клавиатура собирается
    ровно из команд бота — тап по кнопке = та же команда, что и ввод вручную.
    resize_keyboard=True — клавиатура компактная, под размер кнопок;
    one_time_keyboard=False — не исчезает после первого тапа, остаётся
    на экране, чтобы можно было управлять ботом без набора команд.
    """
    return {
        "keyboard": [
            ["/balance", "/positions"],
            ["/report", "/trades"],
            ["/pause", "/resume"],
            ["/stop", "/help"],
        ],
        "resize_keyboard": True,
        "one_time_keyboard": False,
    }


def remove_keyboard_markup():
    """ReplyMarkupRemove: скрывает ReplyKeyboard (remove_keyboard=True).

    Отправляется в ответ на /hide, когда пользователь хочет убрать кнопки
    и снова печатать команды вручную. В отличие от reply_keyboard_markup,
    это НЕ кнопки, а директива Telegram скрыть текущую клавиатуру.
    """
    return {"remove_keyboard": True}


def _telegram_send(message):
    """Шлёт сообщение в Telegram (LIVE_BOT_TELEGRAM_TOKEN + CHAT_ID).

    Возвращает True, если сообщение отправлено (канал настроен и вызов
    прошёл), False — если канал не настроен или был сбой. Best-effort:
    ошибки сети не роняют бота. Используется и для алертов (_alert), и
    для сводки цикла (main).

    К каждому сообщению прикрепляется ReplyKeyboard (кнопки команд) —
    так клавиатура появляется у пользователя с первого же сообщения бота
    и остаётся на экране для управления касаниями.
    """
    token = os.environ.get("LIVE_BOT_TELEGRAM_TOKEN", "").strip()
    chat_id = os.environ.get("LIVE_BOT_TELEGRAM_CHAT_ID", "").strip()
    if not (token and chat_id):
        return False
    try:
        requests.post(TELEGRAM_API % token,
                      json={"chat_id": chat_id, "text": message,
                            "disable_web_page_preview": True,
                            "reply_markup": reply_keyboard_markup()},
                      timeout=10)
        return True
    except Exception:
        return False


def _alert(message):
    """Шлёт алерт: на вебхук (LIVE_BOT_WEBHOOK_URL, Discord/Slack-совместимый)
    и/или в Telegram (LIVE_BOT_TELEGRAM_TOKEN + LIVE_BOT_TELEGRAM_CHAT_ID).

    Каналы независимы: алерт уходит туда, где заданы настройки (можно в оба
    сразу). Best-effort: ошибки сети не роняют бота, ненастроенные каналы
    молча пропускаются. Вебхук — {"content": message} (стандарт Discord/Slack),
    Telegram — sendMessage c chat_id и disable_web_page_preview.
    """
    url = os.environ.get("LIVE_BOT_WEBHOOK_URL", "").strip()
    if url:
        # Имя JSON-поля вебхука настраивается (LIVE_BOT_WEBHOOK_FIELD):
        # Discord/Slack принимают "content", Mattermost/прочие — "text".
        field = os.environ.get("LIVE_BOT_WEBHOOK_FIELD", "content").strip()
        try:
            requests.post(url, json={field: message}, timeout=10)
        except Exception:
            pass
    _telegram_send(message)


def format_cycle_summary(symbols, decisions, balance, positions,
                         mode="?", interval="1h"):
    """Формирует сводку цикла для Telegram: сигналы по всем парам + баланс.

    Чистая функция (без сети) — легко тестировать. По каждой паре:
      OPEN   — сигнал на вход (с ценой входа, если есть);
      CLOSED — сигнал на выход (с причиной);
      позиция — открыта (вход/стоп);
      иначе  — нет сигнала.
    Плюс текущий баланс, режим, число позиций и время (UTC).
    """
    lines = ["🔄 Skoll %s | %s | %s UTC | Баланс: %.2f USDT | Позиций: %d"
             % (mode, interval,
                time.strftime("%Y-%m-%d %H:%M", time.gmtime()),
                balance, len(positions))]
    for sym in symbols:
        d = decisions.get(sym, {})
        state = d.get("state", "?")
        if state == "OPEN":
            entry = d.get("entry_ref")
            line = "  🟢 %s: ОТКРЫТЬ" % sym
            if entry:
                line += " по ~%.4g" % entry
        elif state == "CLOSED":
            line = "  🔴 %s: ЗАКРЫТЬ (%s)" % (sym, d.get("reason", "signal"))
        elif sym in positions:
            pos = positions[sym]
            line = "  🟡 %s: позиция (вход %.4g, стоп %.4g)" \
                   % (sym, pos.get("entry", 0), pos.get("stop", 0))
        else:
            line = "  ⚪ %s: нет сигнала" % sym
        lines.append(line)
    return "\n".join(lines)


def format_trade_notification(action, symbol, entry=None, qty=None, stop=None,
                              exit_price=None, pnl_pct=None, pnl_usd=None,
                              reason=None, day_pnl=None):
    """Текст мгновенного уведомления о сделке (открытие/закрытие).

    action: 'OPEN' — позиция открыта; 'CLOSE' — позиция закрыта.
    Чистая функция (без сети) — легко тестировать. Используется при
    каждом фактическом открытии/закрытии, чтобы знать о сделке сразу,
    с реальными ценой и P&L.
    """
    if action == "OPEN":
        line = "🟢 ОТКРЫТА %s: вход ~%.4g" % (symbol, entry or 0)
        if stop:
            line += ", стоп %.4g" % stop
        if qty:
            line += ", qty %.6g" % qty
        return line
    line = "🔴 ЗАКРЫТА %s" % symbol
    if reason:
        line += " (%s)" % reason
    if entry and exit_price:
        line += ": вход %.4g → выход %.4g" % (entry, exit_price)
    if pnl_pct is not None and pnl_usd is not None:
        line += " | P&L %+.2f%% (%+.2f USDT)" % (pnl_pct, pnl_usd)
    if day_pnl is not None:
        line += " | день %+.2f USDT" % day_pnl
    return line


def report_minutes(value, default="08:00"):
    """'HH:MM' (UTC) -> минуты от полуночи. Пустое/невалидное -> default.

    Валидирует диапазон: часы 0-23, минуты 0-59 — «25:99» считается
    невалидным и откатывается на default (иначе расписание уехало бы
    за пределы суток).
    """
    try:
        h, m = str(value or "").strip().split(":")
        h, m = int(h), int(m)
        if not (0 <= h <= 23 and 0 <= m <= 59):
            raise ValueError
        return h * 60 + m
    except (ValueError, AttributeError):
        h, m = default.split(":")
        return int(h) * 60 + int(m)


def report_times_from_env():
    """Расписание дневных отчётов из окружения (минуты от полуночи UTC).

    LIVE_BOT_REPORT_MORNING (по умолчанию 08:00) — утренний отчёт,
    LIVE_BOT_REPORT_EVENING (по умолчанию 20:00) — вечерний. Время в UTC:
    бот работает 24/7 через Планировщик, отчёты приходят в фиксированное
    время суток независимо от часового пояса.
    """
    return {
        "morning": report_minutes(os.environ.get("LIVE_BOT_REPORT_MORNING"),
                                   "08:00"),
        "evening": report_minutes(os.environ.get("LIVE_BOT_REPORT_EVENING"),
                                   "20:00"),
    }


def due_reports(last_sent, now_minutes, schedule):
    """Имена отчётов, которые пора отправить сейчас (чистая функция).

    last_sent: {имя: "YYYY-MM-DD"} — когда отчёт слали в последний раз;
    now_minutes: минуты от полуночи UTC в текущий момент;
    schedule: {имя: минуты} — расписание из report_times_from_env.

    Отчёт «пора», если текущее время >= расписания И сегодня его ещё не
    отправляли — так каждый отчёт приходит ровно раз в день, без спама
    при частых циклах.
    """
    today = time.strftime("%Y-%m-%d", time.gmtime())
    due = []
    for name, at_minutes in schedule.items():
        if now_minutes >= at_minutes and last_sent.get(name) != today:
            due.append(name)
    return due


def plural_ru(n, one, few, many):
    """Русское склонение существительного по числу (чистая функция).

    n: число; one/few/many — формы: plural_ru(3, 'сделка', 'сделки',
    'сделок') -> 'сделки'. Правила: 1 -> one (кроме 11), 2-4 -> few
    (кроме 12-14), иначе many. Нужно для «Итог: 3 сделки» вместо
    «3 сделок» в отчётах.
    """
    n10 = n % 10
    n100 = n % 100
    if n10 == 1 and n100 != 11:
        return one
    if 2 <= n10 <= 4 and not (12 <= n100 <= 14):
        return few
    return many


def buy_hold_pct(candles):
    """Buy & Hold за период свечей: (последний close / первый open - 1)*100.

    Чистая функция. candles — список свечей из app.get_klines_cached
    (первый open — цена на старте периода, последний close — на конец).
    Пустой список или отсутствие цен -> None (нечего сравнивать).
    """
    if not candles:
        return None
    first_open = candles[0].get("open")
    last_close = candles[-1].get("close")
    if not first_open or not last_close:
        return None
    return (last_close / first_open - 1) * 100.0


def format_day_trades_section(closed_trades, day_pnl):
    """Закрытые сделки за день: P&L каждой + итог (win rate, суммарный P&L).

    Чистая функция. closed_trades — сделки журнала за сегодня
    (symbol/entry/exit из app.paper_list_trades); day_pnl — суммарный
    реализованный P&L за день в USDT из состояния бота (точнее суммы по
    журналу, где нет объёмов). Пустой список — блок не выводится.
    """
    if not closed_trades:
        return []
    lines = ["📋 Закрытые сделки дня:"]
    wins = 0
    for t in closed_trades:
        entry = t.get("entry") or 0
        exit_price = t.get("exit") or 0
        if entry and exit_price:
            pnl_pct = (exit_price / entry - 1) * 100.0
            wins += 1 if pnl_pct > 0 else 0
            lines.append("  %s: вход %.4g → %.4g (%+.2f%%)"
                         % (t.get("symbol", "?"), entry, exit_price, pnl_pct))
        else:
            lines.append("  %s: вход %.4g → %.4g"
                         % (t.get("symbol", "?"), entry, exit_price))
    n = len(closed_trades)
    win_rate = wins / n * 100.0 if n else 0.0
    lines.append("Итог: %d %s, win rate %.0f%%, суммарный P&L %+.2f USDT"
                 % (n, plural_ru(n, "сделка", "сделки", "сделок"),
                    win_rate, day_pnl))
    return lines


def format_buy_hold_section(buy_hold, day_pnl, balance):
    """Сравнение с Buy & Hold за тот же период (равные веса по парам).

    Чистая функция. buy_hold — {symbol: % за день}; day_pnl/balance — для
    доходности стратегии за день (P&L / капитал на начало дня). Вердикт:
    стратегия лучше/хуже/на уровне среднего B&H портфеля. Пустой dict —
    нет данных о ценах (сбой сети), блок не выводится.
    """
    if not buy_hold:
        return []
    pcts = list(buy_hold.values())
    avg_bh = sum(pcts) / len(pcts)
    per_sym = " | ".join("%s %+.2f%%" % (s, p)
                         for s, p in sorted(buy_hold.items()))
    lines = ["📈 Buy & Hold за день (равные веса): %+.2f%%" % avg_bh,
             "  %s" % per_sym]
    start_equity = balance - day_pnl
    if start_equity > 0:
        strat_pct = day_pnl / start_equity * 100.0
        if strat_pct > avg_bh + 0.01:
            verdict = "стратегия лучше B&H — стоило торговать"
        elif strat_pct < avg_bh - 0.01:
            verdict = "B&H лучше стратегии — сегодня торговать не стоило"
        else:
            verdict = "на уровне B&H — результат сопоставим"
        lines.append("⚖️ Стратегия %+.2f%% против B&H %+.2f%%: %s"
                     % (strat_pct, avg_bh, verdict))
    else:
        lines.append("⚖️ B&H за день: %+.2f%% (капитал на начало дня "
                     "≤ 0 — доходность стратегии не посчитана)" % avg_bh)
    return lines


def format_daily_report(name, balance, day_pnl, positions, trades_today=0,
                        mode="?", interval="1h", closed_trades=None,
                        buy_hold=None):
    """Утренний/вечерний отчёт или отчёт по запросу (чистая функция).

    name: 'morning', 'evening' или 'report' (по запросу из Telegram).
    Содержит дату/время UTC, баланс, дневной P&L, число сделок за
    сегодня и открытые позиции.

    Вечерний отчёт дополнительно получает «итог дня»:
    - closed_trades — закрытые сделки за сегодня (из журнала бумаги) с P&L
      каждой и суммарным результатом (win rate, суммарный P&L в USDT);
    - buy_hold — {symbol: % за день} Buy & Hold по каждой паре за тот же
      период, чтобы вечером видеть, стоило ли вообще торговать vs держать.
    """
    if name == "morning":
        title = "🌅 Утренний отчёт"
    elif name == "report":
        title = "📋 Отчёт по запросу"
    else:
        title = "🌆 Вечерний отчёт"
    lines = ["%s | %s UTC | Skoll %s (%s)"
             % (title, time.strftime("%Y-%m-%d %H:%M", time.gmtime()),
                mode, interval)]
    lines.append("Баланс: %.2f USDT | Дневной P&L: %+.2f USDT"
                 % (balance, day_pnl))
    lines.append("Сделок за сегодня: %d | Позиций: %d"
                 % (trades_today, len(positions)))
    if name == "evening":
        lines.extend(format_day_trades_section(closed_trades or [], day_pnl))
        lines.extend(format_buy_hold_section(buy_hold or {}, day_pnl, balance))
    for sym, pos in sorted(positions.items()):
        lines.append("  %s: вход %.4g, стоп %.4g"
                     % (sym, pos.get("entry", 0), pos.get("stop", 0)))
    return "\n".join(lines)


def format_trades_list(trades, limit=10):
    """Последние сделки журнала для Telegram (чистая функция).

    trades — список словарей из app.paper_list_trades() (по возрастанию
    даты); показываются последние `limit` (свежие сверху) с P&L в %.
    Пустой журнал — короткое сообщение. Сбой журнала не роняет бота.
    """
    if not trades:
        return "Сделок в журнале ещё нет."
    recent = list(trades)[-limit:]
    lines = ["📋 Последние %d сделок:" % len(recent)]
    for t in reversed(recent):
        symbol = t.get("symbol", "?")
        date = t.get("date", "?")
        entry = t.get("entry") or 0
        exit_price = t.get("exit") or 0
        pnl = ""
        if entry and exit_price:
            pnl = " (%+.2f%%)" % ((exit_price / entry - 1) * 100)
        lines.append("  %s %s: вход %.4g → %.4g%s"
                     % (date, symbol, entry, exit_price, pnl))
    return "\n".join(lines)


def format_startup_message(mode, symbols, interval, balance):
    """Уведомление о запуске бота в Telegram (чистая функция).

    mode: paper/testnet/real; symbols: список пар; interval: таймфрейм;
    balance: текущий баланс USDT. Отправляется при старте, если заданы
    оба Telegram-поля — чтобы знать, что автопилот реально поднялся
    (а не только из лога Планировщика).
    """
    return ("🚀 Skoll бот запущен | режим %s | %s | %s UTC | пар: %s | "
            "баланс %.2f USDT"
            % (mode, interval, time.strftime("%Y-%m-%d %H:%M", time.gmtime()),
               ", ".join(symbols), balance))


def format_shutdown_message(reason="штатное завершение"):
    """Уведомление об остановке бота в Telegram (чистая функция).

    reason: причина остановки — 'команда /stop из Telegram', 'Ctrl+C',
    'kill-switch (файл live_bot.KILL)' и т.п. Отправляется в finally
    при выходе из main(), если заданы оба Telegram-поля.
    """
    return ("⏹ Skoll бот остановлен (%s) | %s UTC"
            % (reason, time.strftime("%Y-%m-%d %H:%M", time.gmtime())))


class BotState:
    """Состояние бота: баланс, позиции, дневной P&L. Хранится в JSON."""

    def __init__(self, path=STATE_FILE, starting_balance=1000.0):
        self.path = path
        self.starting_balance = starting_balance
        self.balance = starting_balance
        self.positions = {}
        self.day = time.strftime("%Y-%m-%d", time.gmtime())
        self.day_pnl = 0.0
        # Дата последней отправки дневных отчётов {имя: "YYYY-MM-DD"} —
        # хранится здесь, чтобы перезапуск бота (Windows Task перезапускает
        # при падении) не отправлял утренний/вечерний отчёт повторно.
        self.report_sent = {}
        self.load()

    def load(self):
        if not os.path.exists(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.balance = float(data.get("balance", self.starting_balance))
            self.positions = data.get("positions", {}) or {}
            self.day = data.get("day", self.day)
            self.day_pnl = float(data.get("day_pnl", 0.0))
            self.report_sent = data.get("report_sent", {}) or {}
        except (ValueError, OSError, TypeError):
            _log("Не удалось прочитать %s — начинаем с чистого состояния"
                 % self.path)

    def save(self):
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump({"balance": self.balance, "positions": self.positions,
                       "day": self.day, "day_pnl": self.day_pnl,
                       "report_sent": self.report_sent},
                      f, ensure_ascii=False, indent=2)

    def roll_day(self):
        today = time.strftime("%Y-%m-%d", time.gmtime())
        if today != self.day:
            _log("Новый день %s — дневной счётчик убытка сброшен" % today)
            self.day = today
            self.day_pnl = 0.0


def calc_quantity(balance, entry, stop, risk_pct, step_size=0.000001):
    """Размер позиции: риск risk_pct% эквити на расстояние до стопа.

    Округляется вниз до шага лота пары (step_size), чтобы ордер не
    отклонил Binance (у BTCUSDT шаг 0.00001, у DOGEUSDT 0.00000001).
    """
    if entry <= 0 or stop <= 0 or entry <= stop or step_size <= 0:
        return 0.0
    risk_amount = balance * risk_pct / 100.0
    distance = entry - stop
    qty = risk_amount / distance
    steps = int(qty / step_size)
    qty = steps * step_size
    return max(qty, 0.0)


class LiveBot:
    """Исполняет решения decision_for_symbol на Binance или в бумаге."""

    def __init__(self, mode="paper", symbols=None, interval=INTERVAL,
                 limit=LIMIT, balance=1000.0, fee=0.1, slip=0.05,
                 risk_pct=2.0, stop_pct=3.0, max_positions=5,
                 daily_loss_pct=5.0, params=None, api_key="", api_secret="",
                 testnet=False, state_file=STATE_FILE, kill_file=KILL_FILE,
                 heartbeat_file=HEARTBEAT_FILE, client=None,
                 max_portfolio_risk_pct=10.0, stop_limit_buffer_pct=0.5):
        self.mode = mode
        self.symbols = symbols or list(SYMBOLS)
        self.interval = interval
        self.limit = limit
        self.fee = fee
        self.slip = slip
        self.risk_pct = risk_pct
        self.stop_pct = stop_pct
        self.max_positions = max_positions
        self.daily_loss_pct = daily_loss_pct
        # Ограничение суммарного риска по ВСЕМ открытым позициям одновременно
        # (не только на одну сделку). max_positions ограничивает количество,
        # но не корреляцию — крипто-пары часто падают одновременно, и без
        # этого предела риск на сделку x max_positions мог бы реализоваться
        # весь сразу в один плохой день на рынке.
        self.max_portfolio_risk_pct = max_portfolio_risk_pct
        # Насколько ниже stopPrice ставится лимитная цена биржевого
        # STOP_LOSS_LIMIT ордера — буфер повышает шанс исполниться при
        # быстром движении цены вниз.
        self.stop_limit_buffer_pct = stop_limit_buffer_pct
        self.params = params or dict(signal_monitor.PARAMS)
        self.state = BotState(state_file, starting_balance=balance)
        self.kill_file = kill_file
        self.heartbeat_file = heartbeat_file
        # Последние решения цикла: используются для сводки в Telegram и
        # для команды /status без повторного пересчёта.
        self._last_decisions = {}
        # Событие остановки из Telegram (/stop): ставится командой, главный
        # цикл main() проверяет его на каждой итерации и завершается штатно.
        self.stop_event = threading.Event()
        if client is not None:
            self.client = client
        elif mode == "paper":
            self.client = None
        else:
            self.client = BinanceClient(api_key, api_secret, testnet=testnet)

    def _live_balance(self):
        """Реальный баланс USDT (testnet/real) или симулированный (paper)."""
        if self.client is not None:
            try:
                return self.client.get_balance("USDT")
            except BinanceError as e:
                _log("Не удалось получить баланс: %s" % e)
                return self.state.balance
        return self.state.balance

    def _open_risk_amount(self):
        """Сумма $ под риском по всем открытым позициям: (entry-stop)*qty —
        то есть сколько реально потеряется, если ВСЕ стопы сработают сразу
        (реалистичный сценарий при обвале всего крипторынка разом)."""
        total = 0.0
        for pos in self.state.positions.values():
            total += max(0.0, (pos["entry"] - pos["stop"]) * pos["qty"])
        return total

    def reconcile_positions(self):
        """Сверяет локальное состояние с реальными балансами на бирже при
        старте (только testnet/real). НИЧЕГО не исправляет автоматически —
        только громко предупреждает, чтобы решение принимал человек:
        автоматическое «исправление» несовпадения могло бы само по себе
        закрыть реальную позицию или потерять её из вида по ошибке.

        Два вида расхождений:
        - бот думает, что держит позицию по SYMBOL, но реального баланса
          базового актива на бирже почти нет -> вероятно «фантомная»
          локальная позиция (например, состояние не сохранилось при сбое);
        - на бирже есть заметный баланс базового актива, а бот не считает,
          что держит по нему позицию -> на бирже могла остаться позиция без
          присмотра бота (ручная покупка, забытая с прошлого запуска и т.п.).
        """
        if self.client is None:
            return
        mismatches = []
        for sym in self.symbols:
            try:
                base_asset = self.client.get_base_asset(sym)
                if not base_asset:
                    continue
                real_qty = self.client.get_balance(base_asset)
            except BinanceError as e:
                _log("%s: не удалось сверить баланс: %s" % (sym, e))
                continue
            local_pos = self.state.positions.get(sym)
            local_qty = local_pos["qty"] if local_pos else 0.0
            # Допуск на округление лота/комиссии в монете: 1%, но не меньше
            # одного шага лота, чтобы мелкие копейки не считались расхождением.
            tolerance = max(local_qty, real_qty) * 0.01
            if abs(real_qty - local_qty) > tolerance and \
                    abs(real_qty - local_qty) > 1e-8:
                mismatches.append((sym, local_qty, real_qty))
        if mismatches:
            for sym, local_qty, real_qty in mismatches:
                _log("РАСХОЖДЕНИЕ %s: бот считает qty=%.8g, на бирже %.8g — "
                     "проверьте вручную перед продолжением" %
                     (sym, local_qty, real_qty))
            _alert("Сверка при старте нашла %d расхождени(е/я) между "
                   "состоянием бота и реальным балансом биржи — см. лог. "
                   "Автоматически НЕ исправлено." % len(mismatches))
        else:
            _log("Сверка при старте: локальное состояние совпадает с "
                 "балансами биржи (в пределах допуска)")
        return mismatches

    def _live_price(self, symbol):
        if self.client is not None:
            try:
                return self.client.get_price(symbol)
            except BinanceError as e:
                _log("Не удалось получить цену %s: %s" % (symbol, e))
        return None

    def _kill_switch(self):
        if os.path.exists(self.kill_file):
            _log("KILL-SWITCH: найден %s — закрываю все позиции" %
                 os.path.basename(self.kill_file))
            self.close_all("kill-switch")
            # Помечаем heartbeat как штатную остановку — сторож heartbeat_check
            # не должен алертить после kill-switch. Здесь, а не в run_cycle,
            # потому что main() тоже вызывает _kill_switch() напрямую.
            self._write_heartbeat(kill_switch=True)
            _alert("KILL-SWITCH: live_bot остановлен, все позиции закрыты")
            return True
        return False

    def decide(self):
        """Возвращает dict symbol -> decision от signal_monitor."""
        decisions = {}
        for sym in self.symbols:
            d = signal_monitor.decision_for_symbol(
                sym, self.interval, self.limit, self.params,
                self.state.balance, self.fee, self.slip)
            decisions[sym] = d
        return decisions

    def open_position(self, symbol, entry_ref):
        """Открывает позицию (реально или в бумаге)."""
        # Guard от гонки с /stop: close_all выполняется в polling-потоке
        # TelegramCommander, а главный цикл может быть в середине run_cycle.
        # Если остановка уже запрошена — вход запрещён, чтобы после закрытия
        # всех позиций не открылась свежая.
        if self.stop_event.is_set():
            return False
        if len(self.state.positions) >= self.max_positions:
            return False
        price = self._live_price(symbol) or entry_ref
        entry = price * (1 + self.slip / 100.0)
        stop = entry * (1 - self.stop_pct / 100.0)
        step = (self.client.get_step_size(symbol)
                if self.client is not None else 0.000001)
        # Риск считается от РЕАЛЬНОГО баланса биржи (testnet/real), а не от
        # локального симулированного state.balance — иначе при расхождении
        # (ручная сделка на бирже, вывод средств) размер позиции будет
        # посчитан от неверной цифры.
        sizing_balance = self._live_balance() if self.client is not None \
            else self.state.balance
        qty = calc_quantity(sizing_balance, entry, stop,
                            self.risk_pct, step_size=step)
        if qty <= 0:
            _log("%s: размер позиции 0 (баланс/стоп) — вход пропущен" % symbol)
            return False
        new_risk = (entry - stop) * qty
        existing_risk = self._open_risk_amount()
        max_allowed_risk = sizing_balance * self.max_portfolio_risk_pct / 100.0
        if existing_risk + new_risk > max_allowed_risk:
            _log("%s: суммарный риск по портфелю (%.2f + %.2f) превысил бы "
                 "лимит %.2f%% от баланса (%.2f) — вход пропущен. Крипто-пары "
                 "часто падают одновременно, поэтому лимит общий, не только "
                 "на сделку." % (symbol, existing_risk, new_risk,
                                self.max_portfolio_risk_pct, max_allowed_risk))
            return False
        stop_order_id = None
        if self.client is not None:
            min_notional = self.client.get_min_notional(symbol)
            order_value = entry * qty
            if min_notional and order_value < min_notional:
                _log("%s: сумма ордера %.2f меньше минимальной %.2f "
                     "(MIN_NOTIONAL) — вход пропущен" %
                     (symbol, order_value, min_notional))
                return False
            order = self.client.market_buy(symbol, round(order_value, 2))
            # Верифицируем, что ордер РЕАЛЬНО исполнился, прежде чем считать
            # позицию открытой. Без этой проверки при частичном/нулевом
            # исполнении (или ответе без нужных полей) бот бы поверил в
            # позицию, которой нет на бирже — «фантомная» позиция.
            status = (order or {}).get("status")
            executed = float((order or {}).get("executedQty") or 0)
            quote = float((order or {}).get("cummulativeQuoteQty") or 0)
            if executed <= 0 or quote <= 0 or status not in (None, "FILLED"):
                _alert("%s: ордер на вход НЕ исполнился (status=%s, "
                       "executedQty=%s) — позиция НЕ записана, проверьте "
                       "аккаунт вручную" % (symbol, status, executed))
                return False
            entry = quote / executed
            qty = executed
            stop = entry * (1 - self.stop_pct / 100.0)
            _log("%s: ОТКРЫТО (%s) по ~%.4g, стоп %.4g, qty %.6g"
                 % (symbol, self.mode, entry, stop, qty))
            stop_order_id = self._place_protective_stop(symbol, qty, stop)
        else:
            _log("%s: ОТКРЫТЬ (бумага) по ~%.4g, стоп %.4g, qty %.6g"
                 % (symbol, entry, stop, qty))
        self.state.positions[symbol] = {
            "qty": qty, "entry": entry, "stop": stop,
            "stop_order_id": stop_order_id,
            "opened_ts": int(time.time())}
        # Мгновенное уведомление о сделке: webhook и/или Telegram (best-effort)
        _alert(format_trade_notification(
            "OPEN", symbol, entry=entry, qty=qty, stop=stop))
        return True

    def _place_protective_stop(self, symbol, qty, stop_price):
        """Ставит биржевой STOP_LOSS_LIMIT сразу после подтверждённого входа.
        Возвращает orderId или None, если поставить не удалось (в этом случае
        run_cycle остаётся на «ментальном» стопе как запасном варианте —
        хуже, чем биржевой, но лучше, чем ничего)."""
        limit_price = stop_price * (1 - self.stop_limit_buffer_pct / 100.0)
        try:
            order = self.client.place_stop_loss_limit(
                symbol, qty, round(stop_price, 6), round(limit_price, 6))
            order_id = (order or {}).get("orderId")
            if order_id:
                _log("%s: биржевой стоп-ордер поставлен (id %s) по %.4g"
                     % (symbol, order_id, stop_price))
                return order_id
            _alert("%s: биржевой стоп-ордер не вернул orderId — защита "
                   "только на стороне бота (не биржи)!" % symbol)
            return None
        except BinanceError as e:
            _alert("%s: НЕ УДАЛОСЬ поставить биржевой стоп-ордер (%s) — "
                   "позиция ОТКРЫТА без защиты на стороне биржи, только "
                   "локальная проверка в цикле бота!" % (symbol, e))
            return None

    def close_position(self, symbol, reason="signal"):
        """Закрывает позицию, фиксирует P&L, пишет сделку в журнал.

        Позиция удаляется из локального состояния ТОЛЬКО после того, как
        подтверждено реальное исполнение sell-ордера (или в бумажном
        режиме) — иначе при неудачном ордере бот решил бы, что уже вышел
        из рынка, хотя реальная позиция на бирже осталась открытой и без
        присмотра.

        Если на позицию поставлен биржевой стоп-ордер (stop_order_id) и
        закрытие вызвано НЕ его исполнением (reason != "stop_filled"),
        сначала отменяем этот стоп — иначе монеты останутся заблокированы
        им, и market_sell будет отклонён биржей (недостаточно свободного
        баланса)."""
        pos = self.state.positions.get(symbol)
        if not pos:
            return
        if (self.client is not None and pos.get("stop_order_id")
                and reason != "stop_filled"):
            try:
                self.client.cancel_order(symbol, pos["stop_order_id"])
            except BinanceError as e:
                # Частый безобидный случай: ордер уже исполнился/отменился
                # сам (гонка между нашей проверкой статуса и отменой) —
                # логируем и всё равно пробуем закрыть; если стоп и правда
                # уже исполнился, market_sell ниже упадёт по недостатку
                # баланса, и это будет замечено как ошибка выхода с алертом.
                _log("%s: не удалось отменить стоп-ордер %s (%s) — "
                     "продолжаю закрытие" % (symbol, pos["stop_order_id"], e))
        price = self._live_price(symbol) or pos["entry"]
        exit_price = price * (1 - self.slip / 100.0)
        if self.client is not None:
            order = self.client.market_sell(symbol, pos["qty"])
            status = (order or {}).get("status")
            executed = float((order or {}).get("executedQty") or 0)
            quote = float((order or {}).get("cummulativeQuoteQty") or 0)
            if executed <= 0 or quote <= 0 or status not in (None, "FILLED"):
                _alert("%s: ордер на ВЫХОД НЕ исполнился (status=%s, "
                       "executedQty=%s) — позиция НЕ удалена из состояния, "
                       "проверьте аккаунт вручную и стоп-лосс" %
                       (symbol, status, executed))
                return
            exit_price = quote / executed
            _log("%s: ЗАКРЫТО (%s) по %.4g, причина %s"
                 % (symbol, self.mode, exit_price, reason))
        else:
            _log("%s: ЗАКРЫТЬ (бумага) по %.4g, причина %s"
                 % (symbol, exit_price, reason))
        self._record_exit(symbol, pos, exit_price, reason)

    def _record_exit(self, symbol, pos, exit_price, reason):
        """Общая часть фиксации выхода: P&L, баланс, журнал, лог, алерт.
        Используется и обычным close_position, и подтверждённым срабатыванием
        биржевого стоп-ордера (см. _check_exchange_stops)."""
        pnl_pct = (exit_price / pos["entry"] - 1) * 100 if pos["entry"] else 0
        pnl_usd = (exit_price - pos["entry"]) * pos["qty"]
        self.state.positions.pop(symbol, None)
        self.state.balance += pnl_usd
        self.state.day_pnl += pnl_usd
        note = "live_bot:%s:%s" % (self.mode, reason)
        try:
            app.paper_add_trade(
                time.strftime("%Y-%m-%d", time.gmtime()), symbol,
                pos["entry"], exit_price, signal=None, note=note)
        except Exception as e:
            _log("%s: не удалось записать сделку в журнал: %s" % (symbol, e))
        _log("%s: P&L %+.2f%% (%+.2f USDT), дневной P&L %+.2f USDT"
             % (symbol, pnl_pct, pnl_usd, self.state.day_pnl))
        # Мгновенное уведомление о закрытой сделке с фактическим P&L
        _alert(format_trade_notification(
            "CLOSE", symbol, entry=pos["entry"], qty=pos["qty"],
            exit_price=exit_price, pnl_pct=pnl_pct, pnl_usd=pnl_usd,
            reason=reason, day_pnl=self.state.day_pnl))

    def _check_exchange_stops(self):
        """Проверяет статус биржевых стоп-ордеров для всех открытых позиций
        (вызывается в начале каждого цикла, ДО оценки сигналов стратегии).

        Если стоп уже ИСПОЛНИЛСЯ на бирже (пока бот, например, не работал
        между циклами) — фиксируем выход по факту исполнения, БЕЗ повторной
        отправки market_sell (монет уже нет — второй ордер будет отклонён
        биржей как избыточный). Если ордер пропал не из-за исполнения
        (отменён вручную/по ошибке) — громко предупреждаем: позиция
        держится без защиты, пока бот не поставит новый стоп."""
        if self.client is None:
            return
        for symbol in list(self.state.positions.keys()):
            pos = self.state.positions.get(symbol)
            if not pos or not pos.get("stop_order_id"):
                continue
            try:
                order = self.client.get_order(symbol, pos["stop_order_id"])
            except BinanceError as e:
                _log("%s: не удалось проверить статус стоп-ордера: %s"
                     % (symbol, e))
                continue
            status = (order or {}).get("status")
            if status == "FILLED":
                executed = float((order or {}).get("executedQty") or 0)
                quote = float((order or {}).get("cummulativeQuoteQty") or 0)
                exit_price = quote / executed if executed > 0 else pos["stop"]
                _log("%s: биржевой стоп-ордер ИСПОЛНИЛСЯ по %.4g"
                     % (symbol, exit_price))
                self._record_exit(symbol, pos, exit_price, "stop_filled")
            elif status in ("CANCELED", "REJECTED", "EXPIRED"):
                _alert("%s: биржевой стоп-ордер пропал (status=%s) НЕ из-за "
                       "исполнения — позиция ДЕРЖИТСЯ БЕЗ ЗАЩИТЫ! Проверьте "
                       "аккаунт вручную." % (symbol, status))
                pos["stop_order_id"] = None
            # status NEW/PARTIALLY_FILLED — ордер по-прежнему висит, ничего
            # не делаем, ждём следующего цикла.

    def close_all(self, reason="signal"):
        for sym in list(self.state.positions.keys()):
            try:
                self.close_position(sym, reason)
            except BinanceError as e:
                _log("%s: ошибка закрытия: %s" % (sym, e))
        self.state.save()

    def _write_heartbeat(self, kill_switch=False):
        """Обновляет файл live_bot.heartbeat в конце цикла.

        Содержимое: ts (epoch), mode, число открытых позиций, флаг kill-switch.
        Сторож heartbeat_check.py читает этот файл со стороны и алертит,
        если бот молчит дольше допуска (см. HEARTBEAT_FILE).
        """
        try:
            with open(self.heartbeat_file, "w", encoding="utf-8") as f:
                json.dump({"ts": int(time.time()),
                           "mode": self.mode,
                           "open_positions": len(self.state.positions),
                           "kill_switch": bool(kill_switch)},
                          f, ensure_ascii=False)
        except OSError as e:
            _log("Не удалось записать heartbeat: %s" % e)

    def cycle_summary_text(self):
        """Сводка последнего цикла для Telegram (сигналы + баланс).

        Читает _last_decisions, записанные run_cycle() — без повторного
        пересчёта решений. Возвращает текст, готовый к отправке.
        """
        return format_cycle_summary(
            self.symbols, self._last_decisions, self._live_balance(),
            self.state.positions, mode=self.mode, interval=self.interval)

    def buy_hold_day(self):
        """Buy & Hold % за текущий UTC-день по каждой паре (best-effort).

        Свечи от полуночи UTC до сейчас через app.get_klines_cached (тот же
        кэш/API, что в дашборде). Сбой сети или пары не роняет отчёт — пара
        просто пропускается. Используется в вечернем отчёте для сравнения
        «стоило ли торговать vs просто держать».
        """
        result = {}
        day_start = calendar.timegm(time.strptime(
            time.strftime("%Y-%m-%d", time.gmtime()), "%Y-%m-%d")) * 1000
        now = int(time.time() * 1000)
        for sym in self.symbols:
            try:
                candles = app.get_klines_cached(
                    sym, self.interval, start_time=day_start, end_time=now)
                pct = buy_hold_pct(candles)
                if pct is not None:
                    result[sym] = pct
            except Exception:
                continue
        return result

    def daily_report_text(self, name="evening"):
        """Утренний/вечерний отчёт для Telegram (баланс, P&L, сделки, позиции).

        name: 'morning' или 'evening'. Считает число сделок за сегодня из
        журнала бумаги (app.paper_list_trades) — без повторного пересчёта
        решений. Вечерний отчёт дополнительно собирает закрытые сделки дня
        и Buy & Hold по каждой паре (buy_hold_day) — «итог дня»: стоило ли
        сегодня торговать. Возвращает текст, готовый к отправке.
        """
        today = time.strftime("%Y-%m-%d", time.gmtime())
        trades_today = []
        try:
            trades_today = [t for t in app.paper_list_trades()
                            if t.get("date") == today]
        except Exception:
            trades_today = []
        buy_hold = {}
        if name == "evening":
            try:
                buy_hold = self.buy_hold_day()
            except Exception:
                # Полный сбой B&H-данных (не одна пара, а весь расчёт) не
                # должен ронять вечерний отчёт — блок сравнения просто не
                # выводится, закрытые сделки дня остаются.
                buy_hold = {}
        return format_daily_report(
            name, self._live_balance(), self.state.day_pnl,
            self.state.positions, trades_today=len(trades_today),
            closed_trades=trades_today, buy_hold=buy_hold,
            mode=self.mode, interval=self.interval)

    def run_cycle(self):
        """Один цикл: решения -> выходы/входы. Возвращает сводку."""
        self.state.roll_day()
        if self._kill_switch():
            # Сбрасываем решения: сводка после kill-switch должна показывать
            # «нет сигнала», а не устаревшие сигналы прошлого цикла.
            self._last_decisions = {}
            return ["KILL-SWITCH: все позиции закрыты, цикл остановлен"]
        # Биржевые стоп-ордера проверяются ДО сигналов стратегии: если стоп
        # исполнился на бирже, пока бот был между циклами, фиксируем выход по
        # факту исполнения и не трогаем позицию сигналами ниже.
        self._check_exchange_stops()
        decisions = self.decide()
        self._last_decisions = decisions

        # 1) Выходы
        for sym, d in decisions.items():
            pos = self.state.positions.get(sym)
            if not pos:
                continue
            try:
                if d["state"] == "CLOSED":
                    self.close_position(sym, d.get("reason", "signal"))
                elif d["state"] == "HOLD":
                    price = (self._live_price(sym) or d.get("current")
                             or pos["entry"])
                    if pos["stop"] and price <= pos["stop"]:
                        self.close_position(sym, "stop")
                    elif (d.get("rsi14") is not None
                          and d["rsi14"] >= self.params["exit_rsi"]):
                        self.close_position(sym, "rsi_exit")
                elif d["state"] == "NO_SIGNAL":
                    self.close_position(sym, "flat")
            except BinanceError as e:
                _log("%s: ошибка закрытия: %s" % (sym, e))
                # Ошибка выхода — событие с деньгами: оператор должен знать
                # о ней сразу, а не из лога (позиция может остаться без
                # присмотра, пока цикл не повторит попытку).
                _alert("%s: ОШИБКА выхода — позиция держится, причина: %s"
                       % (sym, e))

        # 2) Входы
        can_open = True
        if app.global_pause_status():
            _log("ПУЛЬТ: глобальная пауза — новые входы заблокированы "
                 "(снимите паузу в дашборде)")
            can_open = False
        if self.stop_event.is_set():
            _log("СТОП: остановка запрошена из Telegram — входы запрещены")
            can_open = False
        if self.state.day_pnl <= -self.state.balance * \
                self.daily_loss_pct / 100.0:
            _log("Дневной лимит убытка %.1f%% — входы запрещены до завтра"
                 % self.daily_loss_pct)
            can_open = False
        for sym, d in decisions.items():
            if d["state"] != "OPEN":
                continue
            if sym in self.state.positions:
                continue
            if len(self.state.positions) >= self.max_positions:
                _log("Максимум позиций (%d) — вход %s пропущен"
                     % (self.max_positions, sym))
                break
            if not can_open:
                break
            try:
                self.open_position(sym, d.get("entry_ref", 0))
            except BinanceError as e:
                _log("%s: ошибка входа: %s" % (sym, e))
                # Ошибка входа (429/сбой сети/недостаточно средств) — ордер
                # НЕ повторяется автоматически (защита от дубля), поэтому
                # оператор должен узнать о пропущенном сигнале сразу.
                _alert("%s: ОШИБКА входа — ордер не отправлен, сигнал "
                       "пропущен: %s" % (sym, e))

        self.state.save()
        self._write_heartbeat()
        return self._summary(decisions)

    def _summary(self, decisions):
        lines = []
        for sym in self.symbols:
            d = decisions.get(sym, {})
            pos = self.state.positions.get(sym)
            if pos:
                lines.append("%-9s | ПОЗИЦИЯ | вход %.4g | стоп %.4g"
                             % (sym, pos["entry"], pos["stop"]))
            else:
                lines.append("%-9s | %s" % (sym, d.get("state", "?")))
        return lines


def should_alert_cycle_failure(failures):
    """Троттлинг алертов о сбоях цикла: 1-й и далее каждый 5-й.

    Чистая функция. При долгом отвалившемся интернете бот не должен
    засыпать Telegram сообщениями на каждой итерации — алертим о первом
    сбое, затем о 5-м, 10-м, 15-м... подряд идущем, чтобы пользователь
    знал, что проблема не ушла, но канал не тонул в спаме.
    """
    return failures == 1 or (failures > 0 and failures % 5 == 0)


def run_cycle_safe(bot, consecutive_failures=0):
    """Запускает один цикл бота, переживая исключения (для автопилота 24/7).

    Возвращает (lines, failures): lines — строки сводки цикла (пустые при
    сбое), failures — число ПОДРЯД идущих сбоев (сбрасывается в 0 при успехе).

    Любое неожиданное исключение (сбой сети, rate-limit Binance, ошибка
    расчёта) логируется и шлёт алерт в Telegram/webhook — с троттлингом
    (should_alert_cycle_failure). Бот НЕ умирает на первой же ошибке:
    следующая итерация попробует снова. KeyboardInterrupt — BaseException,
    а не Exception, поэтому `except Exception` его не ловит: Ctrl+C
    по-прежнему останавливает бота (его обрабатывает main()).
    """
    try:
        return bot.run_cycle(), 0
    except Exception as e:
        failures = consecutive_failures + 1
        _log("Ошибка цикла: %s" % e)
        if should_alert_cycle_failure(failures):
            _alert("⚠️ Ошибка цикла #%d: %s — продолжаю наблюдение" % (failures, e))
        return [], failures


def handle_telegram_control(cmd, bot, pause_setter=None):
    """Управляющие команды Telegram: /pause, /resume, /stop.

    Возвращает текст ответа (None — команда не управляющая).
      /pause  — глобальная пауза: новые входы заблокированы, открытые
                позиции не закрываются (тот же флаг, что и кнопка ПАУЗА
                в дашборде — app.set_global_pause);
      /resume — снять паузу;
      /stop   — закрыть ВСЕ позиции, пометить heartbeat как штатную
                остановку (чтобы сторож не алертил) и остановить цикл
                бота (stop_event — main() выходит из while).

    pause_setter — функция (bool) -> None; по умолчанию app.set_global_pause
    (резолвится ВНУТРИ вызова, а не в сигнатуре — чтобы тесты могли мокать
    live_bot.app.set_global_pause без БД/сети).
    """
    cmd = (cmd or "").strip().lower()
    if pause_setter is None:
        pause_setter = app.set_global_pause
    if cmd == "/pause":
        pause_setter(True)
        return ("⏸️ ПАУЗА включена: новые входы заблокированы, открытые "
                "позиции не закрываются. /resume — снять паузу.")
    if cmd == "/resume":
        pause_setter(False)
        return "▶️ ПАУЗА снята: новые входы разрешены. /pause — пауза."
    if cmd == "/stop":
        bot.close_all("telegram_stop")
        bot._write_heartbeat(kill_switch=True)
        bot.stop_event.set()
        return ("🛑 СТОП: все позиции закрыты, бот остановлен. "
                "Для продолжения запустите live_bot заново.")
    return None


class TelegramCommander:
    """Двусторонний Telegram-бот: команды /balance, /positions, /status, /help
    + управление /pause, /resume, /stop.

    В отличие от _alert() (односторонние алерты наружу), этот класс слушает
    входящие сообщения через long polling (getUpdates) и отвечает на команды.
    Вебхук не используется намеренно: он требует публичный HTTPS-URL, которого
    нет у локального Планировщика, а polling работает из любого места.

    Состояние бота читается через snapshot_fn (вызывается в момент команды),
    чтобы не было гонок с основным циклом. Управляющие команды (/pause,
    /resume, /stop) обрабатываются через control_fn — функция (cmd) -> текст
    или None; она выполняет действия над живым ботом (пауза, закрытие
    позиций), поэтому её передаёт main(), а не сам класс. Отвечает только
    на сообщения с разрешённого chat_id (LIVE_BOT_TELEGRAM_CHAT_ID) —
    чужие чаты игнорируются.
    """

    def __init__(self, token, chat_id, snapshot_fn, poll_interval=5,
                 control_fn=None, trades_fn=None):
        self.token = token
        self.chat_id = str(chat_id).strip()
        self.snapshot_fn = snapshot_fn
        self.poll_interval = poll_interval
        self.control_fn = control_fn
        # Сделки журнала бумаги для /trades и /report: читаются лениво
        # только в момент команды (не в каждом цикле polling). По умолчанию
        # — из БД дашборда; в тестах подставляется фейк без SQLite.
        self.trades_fn = trades_fn or (lambda: app.paper_list_trades())
        self._offset = 0
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        """Запускает фоновый поток long polling (daemon)."""
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._poll_loop, daemon=True,
                                        name="telegram-commander")
        self._thread.start()

    def stop(self):
        """Останавливает polling (безопасно, daemon-поток не блокирует выход)."""
        self._stop.set()

    # --- Telegram API (best-effort) ---

    def _get(self, method, params=None, timeout=25):
        url = "https://api.telegram.org/bot%s/%s" % (self.token, method)
        return requests.get(url, params=params or {}, timeout=timeout).json()

    def _send(self, chat_id, text, reply_markup=None):
        """Шлёт ответ с ReplyKeyboard (или с заданным reply_markup).

        По умолчанию прикрепляется клавиатура с кнопками команд — она
        остаётся на экране телефона, чтобы управлять ботом касаниями.
        Для /hide передаётся remove_keyboard_markup() (скрыть кнопки);
        reply_markup передаётся как JSON-строка (GET-параметр API).
        """
        try:
            if reply_markup is None:
                reply_markup = json.dumps(reply_keyboard_markup())
            self._get("sendMessage",
                      {"chat_id": chat_id, "text": text,
                       "disable_web_page_preview": True,
                       "reply_markup": reply_markup},
                      timeout=15)
        except Exception:
            pass

    def _trades(self):
        """Сделки журнала бумаги (best-effort: сбой БД не роняет команду)."""
        try:
            return list(self.trades_fn() or [])
        except Exception:
            return []

    # --- цикл polling ---

    def _poll_loop(self):
        while not self._stop.is_set():
            try:
                data = self._get("getUpdates",
                                 {"offset": self._offset, "timeout": 20})
                if not data.get("ok"):
                    # Ошибка API (плохой/просроченный токен и т.п.): Telegram
                    # отвечает {"ok": false} без поля result — без паузы цикл
                    # долбил бы сервер без задержки. Ждём как при сбое сети.
                    self._stop.wait(self.poll_interval)
                    continue
                for upd in data.get("result", []):
                    self._offset = max(self._offset,
                                       upd.get("update_id", 0) + 1)
                    self._handle(upd.get("message") or {})
            except Exception:
                self._stop.wait(self.poll_interval)

    def _handle(self, message):
        """Обрабатывает одно сообщение: чужие чаты и не-команды игнорируются."""
        chat = (message.get("chat") or {}).get("id")
        text = (message.get("text") or "").strip()
        if str(chat) != self.chat_id:
            return
        if not text.startswith("/"):
            return
        cmd = (text.split()[0] if text.split() else "").lower()
        # /hide — скрыть клавиатуру (управление снова текстом). Следующее
        # сообщение бота (сводка цикла, алерт) снова покажет кнопки.
        # reply_markup передаётся позиционно: тесты читают его из call_args[0].
        if cmd == "/hide":
            self._send(chat, "🙈 Клавиатура скрыта. /help — вернуть кнопки.",
                       json.dumps(remove_keyboard_markup()))
            return
        reply = self._reply(text, self.snapshot_fn())
        # Неизвестная read-команда -> пробуем управляющие (/pause /resume /stop)
        if reply is None and self.control_fn:
            reply = self.control_fn(cmd)
        if reply:
            self._send(chat, reply)

    # --- команды (чистые, тестируемые) ---

    def _reply(self, text, snapshot):
        """Команда -> текст ответа (None, если неизвестна)."""
        cmd = (text.split()[0] if text.split() else "").lower()
        positions = snapshot.get("positions") or {}
        if cmd == "/balance":
            balance = snapshot.get("balance", 0.0)
            mode = snapshot.get("mode", "?")
            day_pnl = snapshot.get("day_pnl", 0.0)
            return ("Баланс: %.2f USDT (режим %s)\nДневной P&L: %+.2f USDT"
                    % (balance, mode, day_pnl))
        if cmd == "/positions":
            if not positions:
                return "Открытых позиций нет."
            lines = ["Открытые позиции (%d):" % len(positions)]
            for sym, pos in sorted(positions.items()):
                lines.append("  %s: вход %.4g, стоп %.4g, qty %.6g"
                             % (sym, pos.get("entry", 0),
                                pos.get("stop", 0), pos.get("qty", 0)))
            return "\n".join(lines)
        if cmd == "/status":
            symbols = snapshot.get("symbols", [])
            return ("Режим: %s | пар: %s | позиций: %d"
                    % (snapshot.get("mode", "?"), ", ".join(symbols),
                       len(positions)))
        if cmd == "/report":
            # Отчёт по запросу: как утренний/вечерний, но не по расписанию —
            # в любой момент из чата. Сделки за сегодня считаются из журнала.
            today = time.strftime("%Y-%m-%d", time.gmtime())
            trades_today = sum(1 for t in self._trades()
                               if t.get("date") == today)
            return format_daily_report(
                "report", snapshot.get("balance", 0.0),
                snapshot.get("day_pnl", 0.0), positions,
                trades_today=trades_today,
                mode=snapshot.get("mode", "?"),
                interval=snapshot.get("interval", "1h"))
        if cmd == "/trades":
            # /trades — последние 10 сделок; /trades 25 — последние 25.
            limit = 10
            parts = text.split()
            if len(parts) > 1:
                try:
                    limit = max(1, min(int(parts[1]), 50))
                except ValueError:
                    limit = 10
            return format_trades_list(self._trades(), limit=limit)
        if cmd in ("/help", "/start"):
            return ("Команды (кнопки под полем ввода — тап по кнопке = команда):\n"
                    "/balance — баланс и дневной P&L\n"
                    "/positions — открытые позиции\n"
                    "/status — режим и пары\n"
                    "/report — отчёт по запросу\n"
                    "/trades [N] — последние N сделок с P&L (по умолчанию 10)\n"
                    "/pause — заблокировать новые входы\n"
                    "/resume — снять паузу\n"
                    "/stop — закрыть все позиции и остановить бота\n"
                    "/hide — скрыть клавиатуру (снова печатать команды)\n"
                    "/help — эта справка")
        return None


def _get_env_key(name):
    return os.environ.get(name, "").strip()


def apply_saved_telegram_env():
    """Подхватывает Telegram-настройки из дашборда, если env не задан.

    Возвращает (token, chat_id): значения после применения fallback.
    Если LIVE_BOT_TELEGRAM_TOKEN / LIVE_BOT_TELEGRAM_CHAT_ID заданы в
    окружении (или .env) — они в приоритете, БД не трогаем. Иначе берём
    сохранённые во вкладке «Telegram» дашборда (app.get_saved_telegram_settings)
    и прокидываем их в os.environ (setdefault), чтобы _telegram_send/_alert
    и TelegramCommander работали единообразно. Best-effort: сбой БД не роняет.
    """
    token = _get_env_key("LIVE_BOT_TELEGRAM_TOKEN")
    chat_id = _get_env_key("LIVE_BOT_TELEGRAM_CHAT_ID")
    if token and chat_id:
        return token, chat_id
    try:
        saved = app.get_saved_telegram_settings()
    except Exception:
        saved = {}
    if saved.get("token") and saved.get("chat_id"):
        token = token or saved["token"]
        chat_id = chat_id or saved["chat_id"]
        os.environ.setdefault("LIVE_BOT_TELEGRAM_TOKEN", token)
        os.environ.setdefault("LIVE_BOT_TELEGRAM_CHAT_ID", chat_id)
        if saved.get("webhook_url"):
            os.environ.setdefault("LIVE_BOT_WEBHOOK_URL", saved["webhook_url"])
        _log("Telegram-настройки взяты из дашборда (вкладка «Telegram»)")
    return token, chat_id


def _load_dotenv(path=None):
    """Подгружает .env (KEY=VALUE) в os.environ, не перезаписывая заданное.

    Нужно для запуска через Планировщик заданий: там окружение чистое, а
    ключи/вебхук лежат в .env. Ошибки чтения не роняют бота.
    """
    path = path or os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                ".env")
    if not os.path.exists(path):
        return
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, value = line.partition("=")
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = value
    except OSError:
        pass


def check_testnet(api_key, api_secret):
    """Проверка перед реальным запуском: доступность тестнета, ключи, баланс."""
    base = resolve_testnet_base()
    print("Тестнет-хост: %s" % base)
    try:
        r = requests.get("%s/api/v3/ping" % base, timeout=10)
        print("Ping: HTTP %d %s" % (r.status_code, "OK" if r.status_code == 200 else "FAIL"))
    except Exception as e:
        print("Ping: ОШИБКА %s" % e)
        return 1
    if not api_key or not api_secret:
        print("Ключи: НЕ ЗАДАНЫ. Создайте API-ключи на странице тестнета и "
              "задайте BINANCE_API_KEY / BINANCE_API_SECRET.")
        return 1
    try:
        client = BinanceClient(api_key, api_secret, testnet=True, base=base)
        bal = client.get_balance("USDT")
        print("Ключи: OK (авторизация прошла)")
        print("Баланс USDT: %.2f" % bal)
        if bal <= 0:
            print("ВНИМАНИЕ: баланс 0 — начислите тестовые монеты через "
                  "Faucet на странице тестнета.")
        # цена пары для контроля
        try:
            price = client.get_price("BTCUSDT")
            print("Цена BTCUSDT: %.2f" % price)
        except Exception as e:
            print("Цена BTCUSDT: ошибка %s" % e)
        return 0 if bal > 0 else 2
    except BinanceError as e:
        print("Ключи: ОШИБКА авторизации — %s" % e)
        print("Проверьте: ключи созданы на ТЕСТНЕТЕ (не на живом Binance), "
              "копия без пробелов, права Spend включены.")
        return 1


def main():
    _load_dotenv()  # ключи/вебхук из .env (для запуска через Планировщик)
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass
    ap = argparse.ArgumentParser(description="Торговый бот Reversal для Binance")
    ap.add_argument("--mode", default="paper",
                    choices=["paper", "testnet", "real"],
                    help="paper=симуляция (по умолчанию), testnet=тестнет, "
                         "real=живой счёт (требует --confirm-real)")
    ap.add_argument("--confirm-real", action="store_true",
                    help="подтверждение реальной торговли (только для --mode real)")
    ap.add_argument("--symbols", default=",".join(SYMBOLS))
    ap.add_argument("--interval", default=INTERVAL)
    ap.add_argument("--limit", type=int, default=LIMIT)
    ap.add_argument("--balance", type=float, default=1000.0,
                    help="стартовый баланс для бумаги")
    ap.add_argument("--fee", type=float, default=0.1)
    ap.add_argument("--slip", type=float, default=0.05)
    ap.add_argument("--risk-pct", type=float, default=2.0,
                    help="риск % эквити на сделку")
    ap.add_argument("--stop-pct", type=float, default=3.0,
                    help="стоп-лосс % от цены входа")
    ap.add_argument("--stop-limit-buffer-pct", type=float, default=0.5,
                    help="буфер лимитной цены ниже stopPrice для биржевого "
                         "STOP_LOSS_LIMIT ордера (testnet/real)")
    ap.add_argument("--max-positions", type=int, default=5)
    ap.add_argument("--max-portfolio-risk-pct", type=float, default=10.0,
                    help="максимальный суммарный риск (%% от баланса) по "
                         "всем открытым позициям одновременно")
    ap.add_argument("--daily-loss-pct", type=float, default=5.0,
                    help="дневной лимит убытка % — при превышении входы "
                         "запрещены до конца дня")
    ap.add_argument("--testnet", action="store_true",
                    help="использовать Binance testnet вместо живого API")
    ap.add_argument("--watch", type=int, default=0,
                    help="повторять каждые N минут (0 = разовый запуск)")
    ap.add_argument("--state-file", default=STATE_FILE)
    ap.add_argument("--check-testnet", action="store_true",
                    help="проверить доступность тестнета, ключи и баланс "
                         "и выйти (без ордеров)")
    args = ap.parse_args()

    mode = args.mode
    if mode == "real":
        if not args.confirm_real:
            print("ОШИБКА: режим real требует --confirm-real. Бумага: "
                  "--mode paper, тестнет: --mode testnet")
            sys.exit(2)
        print("ВНИМАНИЕ! РЕАЛЬНАЯ ТОРГОВЛЯ на Binance. "
              "Вы подтвердили запуск с реальными деньгами.")
        time.sleep(3)
    if mode == "testnet" and not args.testnet:
        args.testnet = True
        print("--mode testnet: переключаю на Binance testnet")

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if not symbols:
        print("Не указаны пары")
        sys.exit(2)

    api_key = _get_env_key("BINANCE_API_KEY")
    api_secret = _get_env_key("BINANCE_API_SECRET")
    if args.check_testnet:
        sys.exit(check_testnet(api_key, api_secret))
    # Фолбэк: ключи, сохранённые во вкладке «Ключи API» дашборда (klines_cache.db)
    if not api_key or not api_secret:
        try:
            saved = app.get_saved_api_keys()
        except Exception:
            saved = {}
        if saved.get("api_key") and saved.get("api_secret"):
            api_key = api_key or saved["api_key"]
            api_secret = api_secret or saved["api_secret"]
            _log("Ключи взяты из дашборда (вкладка «Ключи API»)")
    if mode in ("testnet", "real"):
        if not api_key or not api_secret:
            print("ОШИБКА: для режима %s нужны ключи. Задайте переменные "
                  "окружения BINANCE_API_KEY и BINANCE_API_SECRET" % mode)
            sys.exit(2)
        print("Режим %s: ключи найдены (testnet=%s)"
              % (mode, args.testnet))

    bot = LiveBot(
        mode=mode, symbols=symbols, interval=args.interval, limit=args.limit,
        balance=args.balance, fee=args.fee, slip=args.slip,
        risk_pct=args.risk_pct, stop_pct=args.stop_pct,
        max_positions=args.max_positions,
        daily_loss_pct=args.daily_loss_pct,
        max_portfolio_risk_pct=args.max_portfolio_risk_pct,
        stop_limit_buffer_pct=args.stop_limit_buffer_pct,
        api_key=api_key, api_secret=api_secret, testnet=args.testnet,
        state_file=args.state_file)

    # Сверка при старте (только testnet/real): локальное состояние против
    # реальных балансов биржи. НИЧЕГО не исправляет — только предупреждает
    # о «фантомных» позициях и незакрытых на бирже, чтобы не торговать
    # на основе неверного состояния.
    if mode in ("testnet", "real"):
        bot.reconcile_positions()

    # Двусторонний Telegram: команды /balance /positions /status /help +
    # управление /pause /resume /stop (polling, только с разрешённого chat_id).
    commander = None
    # Фолбэк: Telegram-настройки из дашборда (вкладка «Telegram», klines_cache.db) —
    # если env/.env не заданы, бот берёт токен/chat id/вебхук оттуда и
    # прокидывает их в os.environ (setdefault: env имеет приоритет), чтобы
    # _telegram_send/_alert и commander работали единообразно.
    tg_token, tg_chat = apply_saved_telegram_env()
    if tg_token and tg_chat:
        commander = TelegramCommander(
            tg_token, tg_chat,
            # Копия positions: снапшот читается из polling-потока, а основной
            # цикл может в этот момент менять state — копия снимает гонку.
            lambda: {"balance": bot._live_balance(), "mode": mode,
                     "symbols": symbols,
                     "positions": dict(bot.state.positions),
                     "day_pnl": bot.state.day_pnl,
                     "interval": args.interval},
            control_fn=lambda cmd: handle_telegram_control(cmd, bot))
        commander.start()
        _log("Telegram-команды активны (chat %s): /balance /positions /status "
             "/report /trades /pause /resume /stop" % tg_chat)
        # Уведомление о запуске: автопилот реально поднялся (не только лог
        # Планировщика). Отправляется после старта commander, чтобы не было
        # гонки с первым ответом на команду.
        _telegram_send(format_startup_message(mode, symbols, args.interval,
                                              bot._live_balance()))

    # Расписание дневных отчётов (UTC): утренний/вечерний, раз в день каждый.
    # Бот работает 24/7 через Планировщик — отчёт приходит в фиксированное
    # время суток, когда цикл пересекает расписание, и не повторяется до
    # следующего дня. Даты отправки хранятся в BotState (report_sent), чтобы
    # перезапуск бота при падении не отправил отчёт повторно.
    report_schedule = report_times_from_env()
    last_report_sent = bot.state.report_sent

    consecutive_failures = 0
    shutdown_reason = "штатное завершение"
    try:
        while True:
            # Остановка: kill-switch (файл) или /stop из Telegram (stop_event)
            if bot._kill_switch():
                shutdown_reason = "kill-switch (файл %s)" % \
                                  os.path.basename(bot.kill_file)
                break
            if bot.stop_event.is_set():
                shutdown_reason = "команда /stop из Telegram"
                break
            print("=" * 70)
            print("Reversal bot | %s | %s | %s | баланс %.2f USDT | позиций %d"
                  % (", ".join(symbols), args.interval, mode,
                     bot._live_balance(), len(bot.state.positions)))
            # Устойчивый цикл: исключение (сбой сети/rate-limit) не убивает
            # бота — алерт с троттлингом, следующая итерация попробует снова.
            try:
                cycle_lines, consecutive_failures = run_cycle_safe(
                    bot, consecutive_failures)
            except KeyboardInterrupt:
                print("Остановлено (Ctrl+C)")
                shutdown_reason = "Ctrl+C"
                break
            for line in cycle_lines:
                print(" ", line)
            print("=" * 70)
            # Сводка цикла в Telegram: сигналы OPEN/CLOSED по всем парам +
            # баланс — контроль бота с телефона без открытия дашборда.
            # Только после УСПЕШНОГО цикла: после сбоя _last_decisions пуст
            # или устарел, и сводка с «нет сигнала»/старыми сигналами сразу
            # после алерта «Ошибка цикла» только запутала бы.
            if tg_token and tg_chat and consecutive_failures == 0:
                _telegram_send(bot.cycle_summary_text())
                # Утренний/вечерний отчёт: отправляем, когда цикл пересекает
                # расписание (UTC), и только раз в день.
                now_t = time.gmtime()
                now_min = now_t.tm_hour * 60 + now_t.tm_min
                for name in due_reports(last_report_sent, now_min,
                                        report_schedule):
                    _telegram_send(bot.daily_report_text(name))
                    _log("Отчёт %s отправлен" % name)
                    last_report_sent[name] = time.strftime("%Y-%m-%d", now_t)
                    bot.state.save()
            if not args.watch:
                break
            try:
                # stop_event.wait вместо time.sleep: /stop из Telegram прерывает
                # ожидание МГНОВЕННО (wait возвращает True, когда событие
                # установлено), а не ждёт до конца интервала --watch.
                if bot.stop_event.wait(args.watch * 60):
                    print("Остановлено по команде /stop из Telegram")
                    shutdown_reason = "команда /stop из Telegram"
                    break
            except KeyboardInterrupt:
                print("Остановлено (Ctrl+C)")
                shutdown_reason = "Ctrl+C"
                break
    finally:
        if commander:
            commander.stop()
        # Уведомление об остановке: бот ушёл из цикла (по любой причине).
        if tg_token and tg_chat:
            _telegram_send(format_shutdown_message(shutdown_reason))


if __name__ == "__main__":
    main()
