# -*- coding: utf-8 -*-
"""test_live_bot.py — юнит-тесты live_bot.py без сети.

Binance API и решения signal_monitor мокаются. Покрыто:
  - BinanceClient._signed: URL с HMAC-SHA256 подписью, заголовок ключа,
    ошибка без ключей;
  - BinanceClient.market_buy/market_sell: корректные параметры ордера;
  - calc_quantity: размер позиции по риску, защита от деления на ноль;
  - BotState: сохранение/загрузка JSON;
  - LiveBot.run_cycle: вход по OPEN, выход по CLOSED/стоп/RSI/плоский,
    дневной лимит убытка, максимум позиций, kill-switch, запись в журнал;
  - main(): real без --confirm-real завершается с кодом 2.
"""
import hashlib
import hmac
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.parse

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import live_bot  # noqa: E402
import signal_monitor  # noqa: E402


def make_candles(count=80, start=100.0, step=1.0,
                 start_time=1600000000000, interval_ms=3600000):
    candles = []
    for i in range(count):
        candles.append({
            "time": start_time + i * interval_ms,
            "open": start + i * step, "high": start + i * step + 1,
            "low": start + i * step - 1, "close": start + i * step,
            "volume": 100.0})
    return candles


def fake_decisions(overrides=None):
    base = {"symbol": "BTCUSDT", "state": "NO_SIGNAL"}
    d = dict(base)
    if overrides:
        d.update(overrides)
    return d


class TestBinanceClient(unittest.TestCase):
    def setUp(self):
        self.client = live_bot.BinanceClient(
            api_key="key123", api_secret="secret456", base="https://api.binance.com")

    @mock.patch("live_bot.requests.request")
    def test_signed_url_has_hmac_signature(self, mock_req):
        mock_req.return_value.status_code = 200
        mock_req.return_value.json.return_value = {}
        with mock.patch("live_bot.time.time", return_value=1600000000):
            self.client._signed("GET", "/api/v3/account", {"asset": "USDT"})
        url = mock_req.call_args[0][1]
        parsed = urllib.parse.urlparse(url)
        qs = urllib.parse.parse_qs(parsed.query)
        self.assertEqual(qs["timestamp"], ["1600000000000"])
        # recvWindow добавляется в каждый подписанный запрос (защита от
        # дрейфа часов) и входит в подпись
        self.assertEqual(qs["recvWindow"], ["10000"])
        expected = hmac.new(b"secret456",
                            b"asset=USDT&recvWindow=10000&timestamp=1600000000000",
                            hashlib.sha256).hexdigest()
        self.assertEqual(qs["signature"], [expected])
        headers = mock_req.call_args[1]["headers"]
        self.assertEqual(headers["X-MBX-APIKEY"], "key123")

    def test_signed_requires_keys(self):
        c = live_bot.BinanceClient(api_key="", api_secret="", base="http://x")
        with self.assertRaises(live_bot.BinanceError):
            c._signed("GET", "/api/v3/account")

    @mock.patch("live_bot.requests.request")
    @mock.patch("live_bot.time.sleep")
    def test_signed_retries_retryable_status(self, mock_sleep, mock_req):
        resp_429 = mock.Mock(status_code=429)
        resp_429.text = "Too many requests"
        resp_200 = mock.Mock(status_code=200)
        resp_200.json.return_value = {"ok": 1}
        mock_req.side_effect = [resp_429, resp_429, resp_200]
        data = self.client._signed("GET", "/api/v3/account", {}, retry=True)
        self.assertEqual(mock_req.call_count, 3)
        self.assertEqual(data, {"ok": 1})
        self.assertTrue(mock_sleep.called)

    @mock.patch("live_bot.requests.request")
    @mock.patch("live_bot.time.sleep")
    def test_signed_gives_up_after_3_retries(self, mock_sleep, mock_req):
        resp = mock.Mock(status_code=503)
        resp.text = "Service unavailable"
        mock_req.return_value = resp
        with self.assertRaises(live_bot.BinanceError):
            self.client._signed("GET", "/api/v3/account", {}, retry=True)
        self.assertEqual(mock_req.call_count, 3)

    @mock.patch("live_bot.requests.request")
    @mock.patch("live_bot.time.sleep")
    def test_signed_retries_network_error(self, mock_sleep, mock_req):
        mock_req.side_effect = [
            requests.RequestException("timeout"),
            mock.Mock(status_code=200, json=lambda: {"ok": 1}),
        ]
        data = self.client._signed("GET", "/api/v3/account", {}, retry=True)
        self.assertEqual(data, {"ok": 1})
        self.assertEqual(mock_req.call_count, 2)

    @mock.patch("live_bot.requests.request")
    def test_post_orders_never_retried(self, mock_req):
        """Ордера (POST) НИКОГДА не повторяются автоматически — повтор
        market_buy/sell при неопределённом результате рискует создать
        дублирующий ордер."""
        resp = mock.Mock(status_code=429)
        resp.text = "Too many requests"
        mock_req.return_value = resp
        with self.assertRaises(live_bot.BinanceError):
            self.client.market_buy("BTCUSDT", 100.5)
        self.assertEqual(mock_req.call_count, 1)

    @mock.patch("live_bot.requests.request")
    def test_market_buy_params(self, mock_req):
        mock_req.return_value.status_code = 200
        mock_req.return_value.json.return_value = {"orderId": 1}
        self.client.market_buy("BTCUSDT", 100.5)
        path = mock_req.call_args[0][1]
        self.assertIn("/api/v3/order", path)
        self.assertIn("side=BUY", path)
        self.assertIn("type=MARKET", path)
        self.assertIn("quoteOrderQty=100.5", path)
        self.assertEqual(mock_req.call_args[0][0], "POST")

    @mock.patch("live_bot.requests.request")
    def test_market_sell_params(self, mock_req):
        mock_req.return_value.status_code = 200
        mock_req.return_value.json.return_value = {"orderId": 2}
        self.client.market_sell("BTCUSDT", 0.01)
        path = mock_req.call_args[0][1]
        self.assertIn("side=SELL", path)
        self.assertIn("quantity=0.01", path)

    @mock.patch("live_bot.requests.request")
    def test_error_raises_binance_error(self, mock_req):
        resp = mock.Mock(status_code=400)
        resp.text = "Invalid symbol"
        mock_req.return_value = resp
        with self.assertRaises(live_bot.BinanceError):
            self.client._signed("GET", "/api/v3/account")

    @mock.patch("live_bot.requests.get")
    def test_get_price(self, mock_get):
        resp = mock.Mock(status_code=200)
        resp.json.return_value = {"symbol": "BTCUSDT", "price": "60000.0"}
        mock_get.return_value = resp
        self.assertEqual(self.client.get_price("BTCUSDT"), 60000.0)

    @mock.patch("live_bot.requests.get")
    def test_symbol_info_cache_step_min_notional_base_asset(self, mock_get):
        resp = mock.Mock(status_code=200)
        resp.json.return_value = {"symbols": [
            {"symbol": "BTCUSDT", "baseAsset": "BTC", "filters": [
                {"filterType": "LOT_SIZE", "stepSize": "0.000010"},
                {"filterType": "MIN_NOTIONAL", "minNotional": "5.00000000"}]},
            {"symbol": "DOGEUSDT", "baseAsset": "DOGE", "filters": [
                {"filterType": "LOT_SIZE", "stepSize": "1.00000000"}]},
        ]}
        mock_get.return_value = resp
        self.assertAlmostEqual(self.client.get_step_size("BTCUSDT"), 0.00001)
        self.assertAlmostEqual(self.client.get_min_notional("BTCUSDT"), 5.0)
        self.assertEqual(self.client.get_base_asset("BTCUSDT"), "BTC")
        self.assertAlmostEqual(self.client.get_step_size("DOGEUSDT"), 1.0)
        # exchangeInfo кэшируется: повторные вызовы не ходят в сеть
        self.assertEqual(mock_get.call_count, 1)

    @mock.patch("live_bot.requests.get")
    def test_symbol_info_defaults_for_unknown_symbol(self, mock_get):
        resp = mock.Mock(status_code=200)
        resp.json.return_value = {"symbols": []}
        mock_get.return_value = resp
        self.assertAlmostEqual(self.client.get_step_size("XUSDT"), 0.000001)
        self.assertAlmostEqual(self.client.get_min_notional("XUSDT"), 0.0)
        self.assertEqual(self.client.get_base_asset("XUSDT"), "")

    @mock.patch("live_bot.requests.request")
    def test_place_stop_loss_limit_params(self, mock_req):
        mock_req.return_value.status_code = 200
        mock_req.return_value.json.return_value = {"orderId": 77}
        self.client.place_stop_loss_limit("BTCUSDT", 0.01, 60000.0, 59700.0)
        path = mock_req.call_args[0][1]
        self.assertIn("/api/v3/order", path)
        self.assertIn("type=STOP_LOSS_LIMIT", path)
        self.assertIn("stopPrice=60000.0", path)
        self.assertIn("price=59700.0", path)
        self.assertIn("timeInForce=GTC", path)

    @mock.patch("live_bot.requests.request")
    def test_cancel_order_params(self, mock_req):
        mock_req.return_value.status_code = 200
        mock_req.return_value.json.return_value = {}
        self.client.cancel_order("BTCUSDT", 77)
        path = mock_req.call_args[0][1]
        self.assertIn("symbol=BTCUSDT", path)
        self.assertIn("orderId=77", path)
        self.assertEqual(mock_req.call_args[0][0], "DELETE")

    @mock.patch("live_bot.requests.request")
    def test_get_order_retries(self, mock_req):
        """get_order — идемпотентное чтение статуса: retry включён."""
        resp_429 = mock.Mock(status_code=429)
        resp_429.text = "rate limit"
        resp_200 = mock.Mock(status_code=200)
        resp_200.json.return_value = {"orderId": 77, "status": "NEW"}
        mock_req.side_effect = [resp_429, resp_200]
        data = self.client.get_order("BTCUSDT", 77)
        self.assertEqual(data["status"], "NEW")


class TestResolveTestnetBase(unittest.TestCase):
    def setUp(self):
        live_bot._testnet_base_cache = None

    @mock.patch("live_bot.requests.get")
    def test_env_base_used_first(self, mock_get):
        resp = mock.Mock(status_code=200)
        mock_get.return_value = resp
        with mock.patch.dict(os.environ,
                             {"BINANCE_TESTNET_BASE": "https://mirror.example"}):
            base = live_bot.resolve_testnet_base()
        self.assertEqual(base, "https://mirror.example")

    @mock.patch("live_bot.requests.get")
    def test_falls_back_to_vision_when_spot_unreachable(self, mock_get):
        def side(url, timeout=5):
            if "binance.spot" in url:
                raise OSError("DNS fail")
            return mock.Mock(status_code=200)
        mock_get.side_effect = side
        base = live_bot.resolve_testnet_base()
        self.assertEqual(base, "https://testnet.binance.vision")

    @mock.patch("live_bot.requests.get")
    def test_prefers_spot_when_reachable(self, mock_get):
        mock_get.return_value = mock.Mock(status_code=200)
        base = live_bot.resolve_testnet_base()
        self.assertEqual(base, "https://testnet.binance.spot")

    def test_default_when_all_fail(self):
        with mock.patch("live_bot.requests.get",
                        side_effect=OSError("no net")):
            base = live_bot.resolve_testnet_base()
        self.assertEqual(base, live_bot.TESTNET_BASES[0])

    def test_total_failure_not_cached_and_retries(self):
        # полный отказ НЕ кэшируется: после «восстановления» сети следующий
        # вызов должен найти рабочий хост
        with mock.patch("live_bot.requests.get",
                        side_effect=OSError("no net")):
            live_bot.resolve_testnet_base()
        self.assertIsNone(live_bot._testnet_base_cache)
        with mock.patch("live_bot.requests.get",
                        return_value=mock.Mock(status_code=200)):
            base = live_bot.resolve_testnet_base()
        self.assertEqual(base, "https://testnet.binance.spot")

    def test_client_uses_resolved_base(self):
        with mock.patch("live_bot.resolve_testnet_base",
                        return_value="https://testnet.binance.vision"):
            client = live_bot.BinanceClient(api_key="k", api_secret="s",
                                            testnet=True)
        self.assertEqual(client.base, "https://testnet.binance.vision")


class TestCalcQuantity(unittest.TestCase):
    def test_normal(self):
        qty = live_bot.calc_quantity(1000.0, entry=100.0, stop=97.0, risk_pct=2.0)
        # риск 20 USDT, дистанция 3 -> 6.666666
        self.assertAlmostEqual(qty, 6.666666, places=5)

    def test_risk_larger(self):
        qty = live_bot.calc_quantity(1000.0, entry=100.0, stop=95.0, risk_pct=2.0)
        self.assertAlmostEqual(qty, 4.0, places=5)

    def test_bad_inputs_return_zero(self):
        self.assertEqual(live_bot.calc_quantity(0, 100, 97, 2), 0.0)
        self.assertEqual(live_bot.calc_quantity(1000, 100, 100, 2), 0.0)
        self.assertEqual(live_bot.calc_quantity(1000, 0, 97, 2), 0.0)
        self.assertEqual(live_bot.calc_quantity(1000, 100, 150, 2), 0.0)


class TestBotState(unittest.TestCase):
    def test_save_and_load_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "state.json")
            st = live_bot.BotState(path, starting_balance=500.0)
            st.balance = 512.34
            st.positions = {"BTCUSDT": {"qty": 1.0, "entry": 100.0,
                                        "stop": 97.0}}
            st.day_pnl = -3.5
            st.save()
            st2 = live_bot.BotState(path, starting_balance=500.0)
            self.assertAlmostEqual(st2.balance, 512.34)
            self.assertIn("BTCUSDT", st2.positions)
            self.assertAlmostEqual(st2.day_pnl, -3.5)

    def test_load_missing_file_keeps_defaults(self):
        with tempfile.TemporaryDirectory() as tmp:
            st = live_bot.BotState(os.path.join(tmp, "nope.json"),
                                   starting_balance=777.0)
            self.assertAlmostEqual(st.balance, 777.0)
            self.assertEqual(st.positions, {})

    def test_report_sent_persisted_across_restart(self):
        """Перезапуск бота (Windows Task перезапускает при падении) не должен
        повторно отправлять дневной отчёт: даты хранятся в state-файле."""
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "state.json")
            st = live_bot.BotState(path)
            st.report_sent = {"morning": "2026-08-02"}
            st.save()
            st2 = live_bot.BotState(path)
            self.assertEqual(st2.report_sent, {"morning": "2026-08-02"})


class TestLiveBotCycle(unittest.TestCase):
    def setUp(self):
        # Изоляция от реальной БД: пауза выключена по умолчанию, чтобы
        # входы в тестах не зависели от состояния klines_cache.db.
        self._pause_patch = mock.patch.object(
            live_bot.app, "global_pause_status", return_value=False)
        self._pause_patch.start()

    def tearDown(self):
        self._pause_patch.stop()

    def _bot(self, tmp, symbols=None, **kw):
        kw.setdefault("balance", 1000.0)
        kw.setdefault("state_file", os.path.join(tmp, "state.json"))
        kw.setdefault("kill_file", os.path.join(tmp, "kill"))
        kw.setdefault("heartbeat_file", os.path.join(tmp, "live_bot.heartbeat"))
        kw.setdefault("risk_pct", 2.0)
        kw.setdefault("stop_pct", 3.0)
        kw.setdefault("max_positions", 5)
        kw.setdefault("daily_loss_pct", 5.0)
        return live_bot.LiveBot(mode="paper", symbols=symbols or ["BTCUSDT"],
                                limit=80, **kw)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_open_on_fresh_signal(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            mock_dec.return_value = fake_decisions(
                {"state": "OPEN", "entry_ref": 100.0, "stop": 97.0})
            with mock.patch.object(bot, "_live_price", return_value=100.0):
                bot.run_cycle()
            self.assertIn("BTCUSDT", bot.state.positions)
            pos = bot.state.positions["BTCUSDT"]
            self.assertAlmostEqual(pos["entry"], 100.05)  # slip 0.05%
            self.assertAlmostEqual(pos["stop"], 97.0485, places=4)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_close_on_closed_state_writes_journal(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0}
            mock_dec.return_value = fake_decisions(
                {"state": "CLOSED", "reason": "signal", "price": 103.0})
            with mock.patch.object(bot, "_live_price", return_value=103.0), \
                    mock.patch("live_bot.app.paper_add_trade") as mock_j:
                bot.run_cycle()
            self.assertNotIn("BTCUSDT", bot.state.positions)
            self.assertTrue(mock_j.called)
            self.assertAlmostEqual(bot.state.day_pnl, (103.0 * 0.9995 - 100.0) * 6.0)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_stop_loss_hit_while_holding(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0}
            mock_dec.return_value = fake_decisions(
                {"state": "HOLD", "current": 96.0, "rsi14": 50.0})
            with mock.patch.object(bot, "_live_price", return_value=96.0):
                bot.run_cycle()
            self.assertNotIn("BTCUSDT", bot.state.positions)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_flat_closes_orphan_position(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0}
            mock_dec.return_value = fake_decisions({"state": "NO_SIGNAL"})
            with mock.patch.object(bot, "_live_price", return_value=100.0):
                bot.run_cycle()
            self.assertNotIn("BTCUSDT", bot.state.positions)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_global_pause_blocks_entries(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            mock_dec.return_value = fake_decisions(
                {"state": "OPEN", "entry_ref": 100.0, "stop": 97.0})
            with mock.patch.object(bot, "_live_price", return_value=100.0), \
                    mock.patch("live_bot.app.global_pause_status",
                               return_value=True):
                bot.run_cycle()
            self.assertNotIn("BTCUSDT", bot.state.positions)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_daily_loss_limit_blocks_entries(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            bot.state.day_pnl = -80.0  # 8% от 1000 > 5% лимит
            mock_dec.return_value = fake_decisions(
                {"state": "OPEN", "entry_ref": 100.0, "stop": 97.0})
            with mock.patch.object(bot, "_live_price", return_value=100.0):
                bot.run_cycle()
            self.assertNotIn("BTCUSDT", bot.state.positions)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_max_positions_caps_entries(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp, symbols=["BTCUSDT", "ETHUSDT"],
                            max_positions=1)
            mock_dec.side_effect = [
                fake_decisions({"state": "OPEN", "entry_ref": 100.0,
                                "stop": 97.0}),
                fake_decisions({"state": "OPEN", "entry_ref": 2000.0,
                                "stop": 1940.0}),
            ]
            with mock.patch.object(bot, "_live_price", side_effect=[100.0, 2000.0]):
                bot.run_cycle()
            self.assertEqual(len(bot.state.positions), 1)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_kill_switch_closes_all(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0}
            with open(bot.kill_file, "w") as f:
                f.write("kill")
            mock_dec.return_value = fake_decisions({"state": "HOLD"})
            with mock.patch.object(bot, "_live_price", return_value=100.0):
                self.assertTrue(bot._kill_switch())
            self.assertNotIn("BTCUSDT", bot.state.positions)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_no_kill_file_returns_false(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            mock_dec.return_value = fake_decisions({"state": "NO_SIGNAL"})
            self.assertFalse(bot._kill_switch())

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_stop_event_blocks_entries(self, mock_dec):
        """/stop из Telegram ставит stop_event — новые входы заблокированы."""
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            bot.stop_event.set()
            mock_dec.return_value = fake_decisions(
                {"state": "OPEN", "entry_ref": 100.0, "stop": 97.0})
            with mock.patch.object(bot, "_live_price", return_value=100.0), \
                    mock.patch("live_bot._alert"):
                bot.run_cycle()
            self.assertNotIn("BTCUSDT", bot.state.positions)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_open_position_guard_blocks_after_stop(self, mock_dec):
        """Гонка с /stop: даже прямой вызов open_position после stop_event
        не должен открыть позицию (guard внутри метода)."""
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            bot.stop_event.set()
            with mock.patch.object(bot, "_live_price", return_value=100.0):
                opened = bot.open_position("BTCUSDT", 100.0)
            self.assertFalse(opened)
            self.assertNotIn("BTCUSDT", bot.state.positions)


class FakeClient:
    """Фейковый BinanceClient для тестов реальной торговли без сети."""

    def __init__(self, step_size=0.000001, min_notional=0.0,
                 base_asset="BTC", balance=1000.0, price=100.0):
        self.step_size = step_size
        self.min_notional = min_notional
        self.base_asset = base_asset
        self.balance = balance
        self.price = price
        self.buy_order = {"orderId": 1, "status": "FILLED",
                          "executedQty": "6.0", "cummulativeQuoteQty": "600.0"}
        self.sell_order = {"orderId": 2, "status": "FILLED",
                           "executedQty": "6.0", "cummulativeQuoteQty": "618.0"}
        self.stop_order = {"orderId": 77}
        self.stop_status = {"orderId": 77, "status": "NEW"}
        self.calls = []

    def get_step_size(self, symbol):
        return self.step_size

    def get_min_notional(self, symbol):
        return self.min_notional

    def get_base_asset(self, symbol):
        return self.base_asset

    def get_balance(self, asset):
        self.calls.append(("balance", asset))
        return self.balance

    def get_price(self, symbol):
        self.calls.append(("price", symbol))
        return self.price

    def market_buy(self, symbol, quote_qty):
        self.calls.append(("buy", symbol, quote_qty))
        return self.buy_order

    def market_sell(self, symbol, quantity):
        self.calls.append(("sell", symbol, quantity))
        return self.sell_order

    def place_stop_loss_limit(self, symbol, quantity, stop_price, limit_price):
        self.calls.append(("stop", symbol, quantity, stop_price, limit_price))
        return self.stop_order

    def cancel_order(self, symbol, order_id):
        self.calls.append(("cancel", symbol, order_id))
        return {}

    def get_order(self, symbol, order_id):
        self.calls.append(("get_order", symbol, order_id))
        return self.stop_status


class TestExchangeProtections(unittest.TestCase):
    """Защиты реальной торговли: биржевые стопы, верификация филлов,
    MIN_NOTIONAL, портфельный лимит риска, reconcile_positions."""

    def setUp(self):
        self._pause_patch = mock.patch.object(
            live_bot.app, "global_pause_status", return_value=False)
        self._pause_patch.start()

    def tearDown(self):
        self._pause_patch.stop()

    def _bot(self, tmp, client, **kw):
        kw.setdefault("balance", 1000.0)
        kw.setdefault("state_file", os.path.join(tmp, "state.json"))
        kw.setdefault("kill_file", os.path.join(tmp, "kill"))
        kw.setdefault("heartbeat_file", os.path.join(tmp, "live_bot.heartbeat"))
        kw.setdefault("risk_pct", 2.0)
        kw.setdefault("stop_pct", 3.0)
        kw.setdefault("max_positions", 5)
        kw.setdefault("daily_loss_pct", 5.0)
        kw.setdefault("max_portfolio_risk_pct", 10.0)
        return live_bot.LiveBot(mode="testnet", symbols=["BTCUSDT"],
                                limit=80, client=client, **kw)

    def test_open_places_exchange_stop_and_stores_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            bot = self._bot(tmp, client)
            with mock.patch("live_bot._alert") as mock_alert:
                opened = bot.open_position("BTCUSDT", 100.0)
            self.assertTrue(opened)
            pos = bot.state.positions["BTCUSDT"]
            self.assertEqual(pos["stop_order_id"], 77)
            self.assertTrue(any(c[0] == "stop" for c in client.calls))
            self.assertAlmostEqual(pos["entry"], 100.0)  # филл 600/6
            self.assertAlmostEqual(pos["qty"], 6.0)
            self.assertTrue(mock_alert.called)

    def test_open_skips_when_min_notional_too_small(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient(min_notional=5000.0)
            bot = self._bot(tmp, client)
            with mock.patch("live_bot._alert"):
                opened = bot.open_position("BTCUSDT", 100.0)
            self.assertFalse(opened)
            self.assertNotIn("BTCUSDT", bot.state.positions)
            # ордер НЕ отправлен
            self.assertFalse(any(c[0] == "buy" for c in client.calls))

    def test_open_skips_when_portfolio_risk_exceeded(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            bot = self._bot(tmp, client, max_portfolio_risk_pct=1.0)
            # существующая позиция уже использует весь лимит риска
            bot.state.positions["ETHUSDT"] = {
                "qty": 10.0, "entry": 2000.0, "stop": 1940.0}
            with mock.patch("live_bot._alert"):
                opened = bot.open_position("BTCUSDT", 100.0)
            self.assertFalse(opened)
            self.assertNotIn("BTCUSDT", bot.state.positions)
            self.assertFalse(any(c[0] == "buy" for c in client.calls))

    def test_open_does_not_record_position_when_buy_not_filled(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            client.buy_order = {"orderId": 1, "status": "NEW",
                                "executedQty": "0", "cummulativeQuoteQty": "0"}
            bot = self._bot(tmp, client)
            with mock.patch("live_bot._alert") as mock_alert:
                opened = bot.open_position("BTCUSDT", 100.0)
            self.assertFalse(opened)
            self.assertNotIn("BTCUSDT", bot.state.positions)
            # защитный стоп для несуществующей позиции не ставится
            self.assertFalse(any(c[0] == "stop" for c in client.calls))
            self.assertTrue(mock_alert.called)

    def test_open_places_stop_even_if_stop_fails(self):
        """Если биржевой стоп не поставился — позиция всё равно записана,
        но стоп_order_id=None (остаётся только «ментальный» стоп)."""
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            client.stop_order = {"orderId": None}
            bot = self._bot(tmp, client)
            with mock.patch("live_bot._alert") as mock_alert:
                opened = bot.open_position("BTCUSDT", 100.0)
            self.assertTrue(opened)
            self.assertIsNone(bot.state.positions["BTCUSDT"]["stop_order_id"])
            # алерт именно о НЕУДАВШЕМСЯ стопе (не спутать с уведомлением
            # об открытии, где «стоп» тоже встречается)
            self.assertTrue(any("не вернул orderId" in c[0][0]
                                for c in mock_alert.call_args_list))

    def test_open_places_stop_raises_alert_when_stop_api_fails(self):
        """Если БИРЖЕВОЙ API стопа упал (BinanceError) — позиция всё равно
        записана без защиты, алерт об этом отправлен."""
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()

            def _boom(symbol, quantity, stop_price, limit_price):
                raise live_bot.BinanceError("-1013: стоп отклонён")

            client.place_stop_loss_limit = _boom
            bot = self._bot(tmp, client)
            with mock.patch("live_bot._alert") as mock_alert:
                opened = bot.open_position("BTCUSDT", 100.0)
            self.assertTrue(opened)
            self.assertIsNone(bot.state.positions["BTCUSDT"]["stop_order_id"])
            self.assertTrue(any("НЕ УДАЛОСЬ поставить" in c[0][0]
                                for c in mock_alert.call_args_list))

    def test_close_cancels_exchange_stop_before_sell(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            bot = self._bot(tmp, client)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0,
                "stop_order_id": 77}
            with mock.patch("live_bot._alert"), \
                    mock.patch("live_bot.app.paper_add_trade"):
                bot.close_position("BTCUSDT", "signal")
            call_names = [c[0] for c in client.calls]
            self.assertIn("cancel", call_names)
            self.assertIn("sell", call_names)
            self.assertLess(call_names.index("cancel"),
                            call_names.index("sell"))
            self.assertNotIn("BTCUSDT", bot.state.positions)

    def test_close_keeps_position_when_sell_not_filled(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            client.sell_order = {"orderId": 2, "status": "NEW",
                                 "executedQty": "0", "cummulativeQuoteQty": "0"}
            bot = self._bot(tmp, client)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0,
                "stop_order_id": 77}
            with mock.patch("live_bot._alert") as mock_alert:
                bot.close_position("BTCUSDT", "signal")
            # позиция НЕ удалена — выхода по факту не было
            self.assertIn("BTCUSDT", bot.state.positions)
            self.assertTrue(mock_alert.called)

    def test_check_exchange_stops_filled_records_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            client.stop_status = {"orderId": 77, "status": "FILLED",
                                  "executedQty": "6.0",
                                  "cummulativeQuoteQty": "582.0"}
            bot = self._bot(tmp, client)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0,
                "stop_order_id": 77}
            with mock.patch("live_bot._alert"), \
                    mock.patch("live_bot.app.paper_add_trade"):
                bot._check_exchange_stops()
            self.assertNotIn("BTCUSDT", bot.state.positions)
            # повторный market_sell НЕ отправляется (монет уже нет)
            self.assertFalse(any(c[0] == "sell" for c in client.calls))
            # P&L зафиксирован по факту исполнения стопа: 582/6 - 100
            self.assertAlmostEqual(bot.state.day_pnl, -18.0, places=2)

    def test_check_exchange_stops_canceled_alerts_and_clears_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            client.stop_status = {"orderId": 77, "status": "CANCELED"}
            bot = self._bot(tmp, client)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0,
                "stop_order_id": 77}
            with mock.patch("live_bot._alert") as mock_alert:
                bot._check_exchange_stops()
            # позиция держится, но id стопа сброшен — без защиты
            self.assertIn("BTCUSDT", bot.state.positions)
            self.assertIsNone(bot.state.positions["BTCUSDT"]["stop_order_id"])
            self.assertTrue(mock_alert.called)

    def test_run_cycle_checks_exchange_stops_first(self):
        """_check_exchange_stops вызывается в начале цикла — стоп, исполнившийся
        на бирже между циклами, закрывается по факту, без сигналов стратегии."""
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient()
            client.stop_status = {"orderId": 77, "status": "FILLED",
                                  "executedQty": "6.0",
                                  "cummulativeQuoteQty": "582.0"}
            bot = self._bot(tmp, client)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0,
                "stop_order_id": 77}
            with mock.patch("live_bot._alert"), \
                    mock.patch("live_bot.app.paper_add_trade"), \
                    mock.patch.object(live_bot.signal_monitor,
                                      "decision_for_symbol",
                                      return_value=fake_decisions(
                                          {"state": "HOLD"})):
                bot.run_cycle()
            self.assertNotIn("BTCUSDT", bot.state.positions)

    def test_reconcile_warns_on_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient(balance=0.0)  # на бирже BTC нет
            bot = self._bot(tmp, client)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0}
            with mock.patch("live_bot._alert") as mock_alert:
                mismatches = bot.reconcile_positions()
            self.assertEqual(len(mismatches), 1)
            self.assertEqual(mismatches[0][0], "BTCUSDT")
            self.assertTrue(mock_alert.called)

    def test_reconcile_silent_when_in_sync(self):
        with tempfile.TemporaryDirectory() as tmp:
            client = FakeClient(balance=6.0)  # совпадает с локальным qty
            bot = self._bot(tmp, client)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0}
            with mock.patch("live_bot._alert") as mock_alert:
                mismatches = bot.reconcile_positions()
            self.assertEqual(mismatches, [])
            mock_alert.assert_not_called()

    def test_reconcile_skipped_in_paper_mode(self):
        with tempfile.TemporaryDirectory() as tmp:
            bot = live_bot.LiveBot(
                mode="paper", symbols=["BTCUSDT"], limit=80,
                state_file=os.path.join(tmp, "state.json"),
                kill_file=os.path.join(tmp, "kill"),
                heartbeat_file=os.path.join(tmp, "hb"))
            self.assertIsNone(bot.reconcile_positions())


class TestHeartbeat(unittest.TestCase):
    """Heartbeat: запись файла live_bot.heartbeat и алерты через webhook."""

    def _bot(self, tmp, **kw):
        kw.setdefault("balance", 1000.0)
        kw.setdefault("state_file", os.path.join(tmp, "state.json"))
        kw.setdefault("kill_file", os.path.join(tmp, "kill"))
        kw.setdefault("heartbeat_file", os.path.join(tmp, "live_bot.heartbeat"))
        kw.setdefault("risk_pct", 2.0)
        kw.setdefault("stop_pct", 3.0)
        kw.setdefault("max_positions", 5)
        kw.setdefault("daily_loss_pct", 5.0)
        return live_bot.LiveBot(mode="paper", symbols=["BTCUSDT"], limit=80, **kw)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_heartbeat_written_after_cycle(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            mock_dec.return_value = fake_decisions({"state": "NO_SIGNAL"})
            bot.run_cycle()
            with open(bot.heartbeat_file, encoding="utf-8") as f:
                data = json.load(f)
            self.assertIn("ts", data)
            self.assertEqual(data["mode"], "paper")
            self.assertEqual(data["open_positions"], 0)
            self.assertFalse(data["kill_switch"])

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_heartbeat_marks_kill_switch(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            with open(bot.kill_file, "w") as f:
                f.write("kill")
            mock_dec.return_value = fake_decisions({"state": "HOLD"})
            bot.run_cycle()
            with open(bot.heartbeat_file, encoding="utf-8") as f:
                data = json.load(f)
            self.assertTrue(data["kill_switch"])

    def test_alert_posts_to_webhook(self):
        # Telegram-переменные явно очищены: тест не должен зависеть от
        # глобального окружения машины/CI
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_WEBHOOK_URL": "https://hook/x",
                 "LIVE_BOT_TELEGRAM_TOKEN": "",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": ""}), \
                mock.patch("live_bot.requests.post") as mock_post:
            live_bot._alert("тест алерта")
            mock_post.assert_called_once()
            args, kwargs = mock_post.call_args
            self.assertEqual(kwargs["json"], {"content": "тест алерта"})

    def test_alert_no_url_is_noop(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_WEBHOOK_URL": "",
                 "LIVE_BOT_TELEGRAM_TOKEN": "",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": ""}), \
                mock.patch("live_bot.requests.post") as mock_post:
            live_bot._alert("тест")
            mock_post.assert_not_called()

    def test_alert_swallows_network_errors(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_WEBHOOK_URL": "https://hook/x",
                 "LIVE_BOT_TELEGRAM_TOKEN": "",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": ""}), \
                mock.patch("live_bot.requests.post",
                           side_effect=Exception("нет сети")):
            live_bot._alert("тест")  # не должно упасть

    def test_alert_posts_to_telegram(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "123:abc",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": "-100777",
                 "LIVE_BOT_WEBHOOK_URL": ""}), \
                mock.patch("live_bot.requests.post") as mock_post:
            live_bot._alert("тест tg")
            mock_post.assert_called_once()
            url, kwargs = mock_post.call_args
            self.assertIn("/bot123:abc/sendMessage", url[0])
            self.assertEqual(kwargs["json"]["chat_id"], "-100777")
            self.assertEqual(kwargs["json"]["text"], "тест tg")
            self.assertTrue(kwargs["json"]["disable_web_page_preview"])

    def test_alert_sends_both_webhook_and_telegram(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_WEBHOOK_URL": "https://hook/x",
                 "LIVE_BOT_TELEGRAM_TOKEN": "123:abc",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": "42"}), \
                mock.patch("live_bot.requests.post") as mock_post:
            live_bot._alert("оба канала")
            self.assertEqual(mock_post.call_count, 2)
            urls = [c.args[0] for c in mock_post.call_args_list]
            self.assertIn("https://hook/x", urls)
            self.assertTrue(any("/bot123:abc/sendMessage" in u for u in urls))

    def test_alert_telegram_requires_both_token_and_chat_id(self):
        # токен есть, chat_id нет — Telegram не отправляется
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "123:abc",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": "",
                 "LIVE_BOT_WEBHOOK_URL": ""}), \
                mock.patch("live_bot.requests.post") as mock_post:
            live_bot._alert("тест")
            mock_post.assert_not_called()

    def test_alert_telegram_swallows_network_errors(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "123:abc",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": "42",
                 "LIVE_BOT_WEBHOOK_URL": ""}), \
                mock.patch("live_bot.requests.post",
                           side_effect=Exception("нет сети")):
            live_bot._alert("тест")  # не должно упасть


class TestTelegramCommander(unittest.TestCase):
    """TelegramCommander: команды /balance /positions /status /report /trades
    /help."""

    def _cmdr(self, chat="42", snap=None, trades=None):
        snap = snap or {"balance": 1000.0, "mode": "testnet",
                        "symbols": ["BTCUSDT"], "positions": {},
                        "day_pnl": 5.0, "interval": "1h"}
        return live_bot.TelegramCommander(
            "tok:123", chat, lambda: snap,
            trades_fn=lambda: (trades if trades is not None else []))

    def test_balance_command(self):
        c = self._cmdr(snap={"balance": 1234.5, "mode": "paper",
                             "positions": {}, "day_pnl": -2.25})
        reply = c._reply("/balance", {"balance": 1234.5, "mode": "paper",
                                       "positions": {}, "day_pnl": -2.25})
        self.assertIn("1234.50", reply)
        self.assertIn("paper", reply)
        self.assertIn("-2.25", reply)

    def test_positions_command_empty(self):
        c = self._cmdr()
        reply = c._reply("/positions", {"positions": {}})
        self.assertIn("нет", reply)

    def test_positions_command_lists_positions(self):
        c = self._cmdr()
        snap = {"positions": {"BTCUSDT": {"entry": 100.0, "stop": 97.0,
                                            "qty": 6.0},
                               "ETHUSDT": {"entry": 2000.0, "stop": 1940.0,
                                            "qty": 0.5}}}
        reply = c._reply("/positions", snap)
        self.assertIn("2", reply)
        self.assertIn("BTCUSDT", reply)
        self.assertIn("вход 100", reply)
        self.assertIn("ETHUSDT", reply)

    def test_status_command(self):
        c = self._cmdr()
        reply = c._reply("/status", {"mode": "testnet",
                                      "symbols": ["BTCUSDT", "ETHUSDT"],
                                      "positions": {}})
        self.assertIn("testnet", reply)
        self.assertIn("BTCUSDT", reply)
        self.assertIn("ETHUSDT", reply)

    def test_help_command(self):
        c = self._cmdr()
        reply = c._reply("/help", {})
        self.assertIn("/balance", reply)
        self.assertIn("/positions", reply)
        self.assertIn("/report", reply)
        self.assertIn("/trades", reply)
        self.assertIn("/pause", reply)
        self.assertIn("/resume", reply)
        self.assertIn("/stop", reply)

    def test_report_command_returns_on_demand_report(self):
        today = time.strftime("%Y-%m-%d", time.gmtime())
        c = self._cmdr(
            snap={"balance": 1012.34, "mode": "testnet", "day_pnl": 12.5,
                  "positions": {"BTCUSDT": {"entry": 100.0, "stop": 97.0}},
                  "interval": "1h"},
            trades=[{"date": today, "symbol": "BTCUSDT"},
                    {"date": "2026-08-02", "symbol": "ETHUSDT"}])
        reply = c._reply("/report", c.snapshot_fn())
        self.assertIn("Отчёт по запросу", reply)
        self.assertIn("1012.34", reply)
        self.assertIn("+12.50", reply)
        self.assertIn("BTCUSDT", reply)
        # считается только сделка за сегодня (ETHUSDT — вчерашняя)
        self.assertIn("Сделок за сегодня: 1", reply)

    def test_report_command_handles_journal_error(self):
        c = live_bot.TelegramCommander(
            "tok:123", "42",
            lambda: {"balance": 1000.0, "mode": "testnet", "day_pnl": 0.0,
                     "positions": {}, "interval": "1h"},
            trades_fn=lambda: (_ for _ in ()).throw(OSError("нет БД")))
        reply = c._reply("/report", c.snapshot_fn())
        self.assertIn("Отчёт по запросу", reply)
        self.assertIn("Сделок за сегодня: 0", reply)

    def test_trades_command_empty_journal(self):
        c = self._cmdr(trades=[])
        reply = c._reply("/trades", {})
        self.assertIn("нет", reply)

    def test_trades_command_lists_recent_with_pnl(self):
        trades = [
            {"date": "2026-08-01", "symbol": "BTCUSDT",
             "entry": 100.0, "exit": 103.0},
            {"date": "2026-08-02", "symbol": "ETHUSDT",
             "entry": 2000.0, "exit": 1950.0},
        ]
        c = self._cmdr(trades=trades)
        reply = c._reply("/trades", {})
        self.assertIn("Последние 2 сделок", reply)
        self.assertIn("BTCUSDT", reply)
        self.assertIn("+3.00%", reply)
        self.assertIn("ETHUSDT", reply)
        self.assertIn("-2.50%", reply)

    def test_trades_command_respects_limit(self):
        trades = [{"date": "2026-08-01", "symbol": "BTCUSDT",
                   "entry": 100.0, "exit": 100.0} for _ in range(30)]
        c = self._cmdr(trades=trades)
        reply = c._reply("/trades 5", {})
        self.assertIn("Последние 5 сделок", reply)

    def test_trades_command_clamps_limit(self):
        trades = [{"date": "2026-08-01", "symbol": "BTCUSDT",
                   "entry": 100.0, "exit": 100.0} for _ in range(100)]
        c = self._cmdr(trades=trades)
        reply = c._reply("/trades 999", {})
        self.assertIn("Последние 50 сделок", reply)

    def test_trades_command_bad_limit_falls_back_to_default(self):
        trades = [{"date": "2026-08-01", "symbol": "BTCUSDT",
                   "entry": 100.0, "exit": 100.0} for _ in range(30)]
        c = self._cmdr(trades=trades)
        reply = c._reply("/trades abc", {})
        self.assertIn("Последние 10 сделок", reply)

    def test_trades_command_handles_journal_error(self):
        c = live_bot.TelegramCommander(
            "tok:123", "42", lambda: {},
            trades_fn=lambda: (_ for _ in ()).throw(OSError("нет БД")))
        reply = c._reply("/trades", {})
        self.assertIn("нет", reply)

    def test_format_trades_list_empty(self):
        self.assertIn("нет", live_bot.format_trades_list([]))

    def test_format_trades_list_pnl_and_order(self):
        trades = [
            {"date": "2026-08-01", "symbol": "BTCUSDT",
             "entry": 100.0, "exit": 103.0},
            {"date": "2026-08-02", "symbol": "ETHUSDT",
             "entry": 2000.0, "exit": 1950.0},
        ]
        text = live_bot.format_trades_list(trades, limit=10)
        lines = text.split("\n")
        # свежие сверху: ETHUSDT (2026-08-02) первой строкой списка
        self.assertIn("ETHUSDT", lines[1])
        self.assertIn("+3.00%", text)
        self.assertIn("-2.50%", text)

    def test_format_trades_list_skips_missing_prices(self):
        text = live_bot.format_trades_list(
            [{"date": "2026-08-01", "symbol": "BTCUSDT",
              "entry": None, "exit": None}], limit=10)
        self.assertIn("BTCUSDT", text)
        self.assertNotIn("%", text)

    def test_format_daily_report_on_demand_title(self):
        text = live_bot.format_daily_report(
            "report", balance=1000.0, day_pnl=0.0, positions={})
        self.assertIn("Отчёт по запросу", text)

    def test_unknown_command_returns_none(self):
        c = self._cmdr()
        self.assertIsNone(c._reply("/foo", {}))

    def test_handle_routes_control_command_to_control_fn(self):
        """Неизвестная read-команда /pause уходит в control_fn (управление)."""
        c = self._cmdr()
        c.control_fn = lambda cmd: "⏸️ ПАУЗА: " + cmd
        with mock.patch.object(c, "_send") as mock_send:
            c._handle({"chat": {"id": "42"}, "text": "/pause"})
            mock_send.assert_called_once()
            chat_id, text = mock_send.call_args[0]
            self.assertEqual(chat_id, "42")
            self.assertIn("⏸️ ПАУЗА", text)

    def test_handle_control_command_without_control_fn_is_noop(self):
        """control_fn не задан — /pause просто игнорируется, без ответа."""
        c = self._cmdr()
        with mock.patch.object(c, "_send") as mock_send:
            c._handle({"chat": {"id": "42"}, "text": "/pause"})
            mock_send.assert_not_called()

    def test_handle_read_command_prefers_reply_over_control_fn(self):
        """/balance обрабатывается _reply, control_fn для него не вызывается."""
        c = self._cmdr()
        c.control_fn = lambda cmd: "не должно быть"
        with mock.patch.object(c, "_send") as mock_send:
            c._handle({"chat": {"id": "42"}, "text": "/balance"})
            mock_send.assert_called_once()
            chat_id, text = mock_send.call_args[0]
            self.assertIn("1000.00", text)

    def test_handle_ignores_foreign_chat(self):
        c = self._cmdr(chat="42")
        with mock.patch.object(c, "_send") as mock_send:
            c._handle({"chat": {"id": "999"}, "text": "/balance"})
            mock_send.assert_not_called()

    def test_handle_ignores_non_command_text(self):
        c = self._cmdr(chat="42")
        with mock.patch.object(c, "_send") as mock_send:
            c._handle({"chat": {"id": "42"}, "text": "привет"})
            mock_send.assert_not_called()

    def test_handle_sends_reply_to_allowed_chat(self):
        c = self._cmdr(chat="42")
        with mock.patch.object(c, "_send") as mock_send:
            c._handle({"chat": {"id": "42"}, "text": "/balance"})
            mock_send.assert_called_once()
            chat_id, text = mock_send.call_args[0]
            self.assertEqual(chat_id, "42")
            self.assertIn("1000.00", text)

    def test_start_stop(self):
        c = self._cmdr()
        # _get мокается: polling-цикл мгновенно получает штатный ответ ok:true
        # с пустым result и завершается после stop() — без реального обращения
        # к Telegram API. ok:true важен: с ok:false цикл уходит в backoff-ветку.
        with mock.patch.object(c, "_get",
                               return_value={"ok": True, "result": []}):
            c.start()
            self.assertIsNotNone(c._thread)
            self.assertTrue(c._thread.is_alive())
            c.stop()
            c._thread.join(timeout=2)
            self.assertFalse(c._thread.is_alive())

    def test_poll_loop_backs_off_on_api_error(self):
        # {"ok": false} (плохой/просроченный токен) НЕ должен превращаться в
        # пустой цикл: после ошибки API поток ждёт poll_interval, как при сбое
        # сети, а не долбит сервер без задержки.
        c = self._cmdr()
        waits = []
        with mock.patch.object(c, "_get",
                               return_value={"ok": False,
                                             "error_code": 401}), \
                mock.patch.object(c, "_stop") as mock_stop:
            # is_set: первый вызов False (входим), второй True (выходим) —
            # ровно один проход цикла и одна пауза
            mock_stop.is_set.side_effect = [False, True]
            mock_stop.wait.side_effect = lambda s: waits.append(s)
            c._poll_loop()
        self.assertEqual(waits, [c.poll_interval])


class TestTelegramControl(unittest.TestCase):
    """handle_telegram_control: /pause, /resume, /stop."""

    class _FakeBot:
        """Минимальный бот для проверки /stop: close_all + stop_event."""

        def __init__(self):
            self.closed = []
            self.stop_event = threading.Event()
            self.heartbeat = None

        def close_all(self, reason):
            self.closed.append(reason)

        def _write_heartbeat(self, kill_switch=False):
            self.heartbeat = kill_switch

    def _bot(self):
        return self._FakeBot()

    def test_pause_calls_setter_with_true(self):
        bot = self._bot()
        calls = []
        reply = live_bot.handle_telegram_control(
            "/pause", bot, pause_setter=lambda v: calls.append(v))
        self.assertEqual(calls, [True])
        self.assertIn("ПАУЗА", reply)
        self.assertIn("/resume", reply)

    def test_resume_calls_setter_with_false(self):
        bot = self._bot()
        calls = []
        reply = live_bot.handle_telegram_control(
            "/resume", bot, pause_setter=lambda v: calls.append(v))
        self.assertEqual(calls, [False])
        self.assertIn("снята", reply)

    def test_pause_defaults_to_app_set_global_pause(self):
        bot = self._bot()
        with mock.patch("live_bot.app.set_global_pause") as m:
            live_bot.handle_telegram_control("/pause", bot)
        m.assert_called_once_with(True)

    def test_stop_closes_all_and_marks_heartbeat_and_sets_event(self):
        bot = self._bot()
        reply = live_bot.handle_telegram_control("/stop", bot)
        self.assertEqual(bot.closed, ["telegram_stop"])
        self.assertTrue(bot.heartbeat)  # kill_switch=True — сторож не алертит
        self.assertTrue(bot.stop_event.is_set())
        self.assertIn("СТОП", reply)
        self.assertIn("закрыты", reply)

    def test_unknown_command_returns_none(self):
        bot = self._bot()
        self.assertIsNone(live_bot.handle_telegram_control("/foo", bot))
        self.assertIsNone(live_bot.handle_telegram_control("привет", bot))

    def test_command_is_case_insensitive(self):
        bot = self._bot()
        calls = []
        reply = live_bot.handle_telegram_control(
            "/PAUSE", bot, pause_setter=lambda v: calls.append(v))
        self.assertEqual(calls, [True])
        self.assertIsNotNone(reply)


class TestCycleSummary(unittest.TestCase):
    """Сводка цикла для Telegram: format_cycle_summary + cycle_summary_text."""

    def _bot(self, tmp, symbols=None, **kw):
        kw.setdefault("balance", 1000.0)
        kw.setdefault("state_file", os.path.join(tmp, "state.json"))
        kw.setdefault("kill_file", os.path.join(tmp, "kill"))
        kw.setdefault("heartbeat_file", os.path.join(tmp, "live_bot.heartbeat"))
        kw.setdefault("risk_pct", 2.0)
        kw.setdefault("stop_pct", 3.0)
        kw.setdefault("max_positions", 5)
        kw.setdefault("daily_loss_pct", 5.0)
        return live_bot.LiveBot(mode="paper",
                                symbols=symbols or ["BTCUSDT"], limit=80, **kw)

    def test_format_marks_open_and_closed_and_position_and_flat(self):
        decisions = {
            "BTCUSDT": {"state": "OPEN", "entry_ref": 100.0},
            "ETHUSDT": {"state": "CLOSED", "reason": "signal"},
            "SOLUSDT": {"state": "HOLD", "rsi14": 55.0},
            "DOGEUSDT": {"state": "NO_SIGNAL"},
        }
        positions = {"SOLUSDT": {"entry": 100.0, "stop": 97.0, "qty": 6.0}}
        text = live_bot.format_cycle_summary(
            ["BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT"],
            decisions, balance=1012.34, positions=positions,
            mode="testnet", interval="1h")
        self.assertIn("1012.34", text)
        self.assertIn("testnet", text)
        self.assertIn("🟢 BTCUSDT: ОТКРЫТЬ", text)
        self.assertIn("🔴 ETHUSDT: ЗАКРЫТЬ (signal)", text)
        self.assertIn("🟡 SOLUSDT: позиция", text)
        self.assertIn("⚪ DOGEUSDT: нет сигнала", text)
        self.assertIn("Позиций: 1", text)

    def test_format_open_without_entry_ref_is_safe(self):
        text = live_bot.format_cycle_summary(
            ["BTCUSDT"], {"BTCUSDT": {"state": "OPEN"}},
            balance=1000.0, positions={})
        self.assertIn("🟢 BTCUSDT: ОТКРЫТЬ", text)

    def test_format_empty_decisions_marks_all_flat(self):
        text = live_bot.format_cycle_summary(
            ["BTCUSDT", "ETHUSDT"], {}, balance=1000.0, positions={})
        self.assertEqual(text.count("⚪"), 2)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_cycle_summary_text_after_run_cycle(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            mock_dec.side_effect = [
                fake_decisions({"state": "OPEN", "entry_ref": 100.0,
                                "stop": 97.0}),
            ]
            with mock.patch.object(bot, "_live_price", return_value=100.0), \
                    mock.patch("live_bot.app.global_pause_status",
                               return_value=False):
                bot.run_cycle()
            text = bot.cycle_summary_text()
            self.assertIn("🟢 BTCUSDT: ОТКРЫТЬ", text)
            self.assertIn("Баланс", text)
            self.assertIn("Позиций", text)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_kill_switch_clears_summary_signals(self, mock_dec):
        """После kill-switch сводка не должна показывать устаревшие сигналы."""
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            with open(bot.kill_file, "w") as f:
                f.write("kill")
            mock_dec.return_value = fake_decisions(
                {"state": "OPEN", "entry_ref": 100.0, "stop": 97.0})
            with mock.patch.object(bot, "_live_price", return_value=100.0):
                bot.run_cycle()
            text = bot.cycle_summary_text()
            self.assertIn("⚪ BTCUSDT: нет сигнала", text)
            self.assertNotIn("ОТКРЫТЬ", text)

    def test_cycle_summary_text_without_run_is_safe(self):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            text = bot.cycle_summary_text()
            self.assertIn("⚪ BTCUSDT: нет сигнала", text)


class TestTelegramSend(unittest.TestCase):
    """_telegram_send: отправка сводок/алертов только в Telegram."""

    def test_noop_without_keys(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": ""}), \
                mock.patch("live_bot.requests.post") as mock_post:
            self.assertFalse(live_bot._telegram_send("тест"))
            mock_post.assert_not_called()

    def test_requires_both_token_and_chat_id(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "123:abc",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": ""}), \
                mock.patch("live_bot.requests.post") as mock_post:
            self.assertFalse(live_bot._telegram_send("тест"))
            mock_post.assert_not_called()

    def test_posts_send_message(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "123:abc",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": "42"}), \
                mock.patch("live_bot.requests.post") as mock_post:
            self.assertTrue(live_bot._telegram_send("сводка"))
            mock_post.assert_called_once()
            url, kwargs = mock_post.call_args
            self.assertIn("/bot123:abc/sendMessage", url[0])
            self.assertEqual(kwargs["json"]["chat_id"], "42")
            self.assertEqual(kwargs["json"]["text"], "сводка")

    def test_swallows_network_errors(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "123:abc",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": "42"}), \
                mock.patch("live_bot.requests.post",
                           side_effect=Exception("нет сети")):
            self.assertFalse(live_bot._telegram_send("тест"))


class TestReplyKeyboard(unittest.TestCase):
    """ReplyKeyboard: кнопки команд для управления с телефона касаниями."""

    ALL_BUTTONS = ["/balance", "/positions", "/report", "/trades",
                   "/pause", "/resume", "/stop", "/help"]

    def test_markup_shape(self):
        markup = live_bot.reply_keyboard_markup()
        self.assertIn("keyboard", markup)
        self.assertTrue(markup["resize_keyboard"])
        self.assertFalse(markup["one_time_keyboard"])
        # все кнопки-команды присутствуют
        buttons = [b for row in markup["keyboard"] for b in row]
        for cmd in self.ALL_BUTTONS:
            self.assertIn(cmd, buttons)

    def test_markup_stop_not_adjacent_to_trade_commands(self):
        """/stop — опасная команда: в одном ряду только с /help, не рядом
        с /balance или /pause, чтобы случайный тап не остановил бота."""
        markup = live_bot.reply_keyboard_markup()
        for row in markup["keyboard"]:
            if "/stop" in row:
                self.assertEqual(row, ["/stop", "/help"])
                break
        else:
            self.fail("/stop не найден ни в одном ряду")

    def test_remove_keyboard_markup_shape(self):
        self.assertEqual(live_bot.remove_keyboard_markup(),
                         {"remove_keyboard": True})

    def test_hide_command_sends_remove_keyboard(self):
        """/hide — скрыть клавиатуру: ответ несёт remove_keyboard, не кнопки."""
        c = live_bot.TelegramCommander("tok:123", "42", lambda: {})
        with mock.patch.object(c, "_send") as mock_send:
            c._handle({"chat": {"id": "42"}, "text": "/hide"})
            mock_send.assert_called_once()
            chat_id, text, reply_markup = mock_send.call_args[0]
            self.assertEqual(chat_id, "42")
            self.assertIn("Клавиатура скрыта", text)
            markup = json.loads(reply_markup)
            self.assertTrue(markup["remove_keyboard"])
            self.assertNotIn("keyboard", markup)

    def test_hide_ignored_in_foreign_chat(self):
        c = live_bot.TelegramCommander("tok:123", "42", lambda: {})
        with mock.patch.object(c, "_send") as mock_send:
            c._handle({"chat": {"id": "999"}, "text": "/hide"})
            mock_send.assert_not_called()

    def test_send_custom_reply_markup_overrides_keyboard(self):
        c = live_bot.TelegramCommander("tok:123", "42", lambda: {})
        with mock.patch.object(c, "_get") as mock_get:
            c._send("42", "текст", reply_markup="{\"remove_keyboard\": true}")
        params = mock_get.call_args[0][1]
        self.assertEqual(params["reply_markup"],
                         "{\"remove_keyboard\": true}")

    def test_telegram_send_attaches_keyboard(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "123:abc",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": "42"}), \
                mock.patch("live_bot.requests.post") as mock_post:
            live_bot._telegram_send("сводка")
            payload = mock_post.call_args[1]["json"]
            markup = payload["reply_markup"]
            buttons = [b for row in markup["keyboard"] for b in row]
            self.assertIn("/balance", buttons)
            self.assertIn("/stop", buttons)

    def test_commander_send_attaches_keyboard(self):
        """Ответы на команды несут ReplyKeyboard (JSON-строка в GET-параметре)."""
        c = live_bot.TelegramCommander("tok:123", "42", lambda: {})
        with mock.patch.object(c, "_get") as mock_get:
            c._send("42", "ответ")
        params = mock_get.call_args[0][1]
        markup = json.loads(params["reply_markup"])
        buttons = [b for row in markup["keyboard"] for b in row]
        self.assertIn("/pause", buttons)
        self.assertIn("/resume", buttons)

    def test_help_mentions_buttons(self):
        c = live_bot.TelegramCommander("tok:123", "42", lambda: {})
        reply = c._reply("/help", {})
        self.assertIn("кнопки", reply)


class TestTradeNotify(unittest.TestCase):
    """Мгновенные уведомления о сделках: format_trade_notification + _alert."""

    def test_format_open_notification(self):
        text = live_bot.format_trade_notification(
            "OPEN", "BTCUSDT", entry=100.05, qty=6.6666, stop=97.05)
        self.assertIn("ОТКРЫТА BTCUSDT", text)
        self.assertIn("вход ~100", text)
        self.assertIn("стоп 97.05", text)
        self.assertIn("qty 6.6666", text)

    def test_format_close_notification_with_pnl(self):
        text = live_bot.format_trade_notification(
            "CLOSE", "BTCUSDT", entry=100.0, exit_price=103.0,
            pnl_pct=3.0, pnl_usd=18.0, reason="signal", day_pnl=12.5)
        self.assertIn("ЗАКРЫТА BTCUSDT (signal)", text)
        self.assertIn("вход 100 → выход 103", text)
        self.assertIn("P&L +3.00% (+18.00 USDT)", text)
        self.assertIn("день +12.50 USDT", text)

    def test_format_close_without_pnl_is_safe(self):
        text = live_bot.format_trade_notification("CLOSE", "BTCUSDT",
                                                   reason="stop")
        self.assertIn("ЗАКРЫТА BTCUSDT (stop)", text)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_open_position_sends_alert(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch("live_bot._alert") as mock_alert:
            bot = self._bot(tmp)
            mock_dec.return_value = fake_decisions(
                {"state": "OPEN", "entry_ref": 100.0, "stop": 97.0})
            with mock.patch.object(bot, "_live_price", return_value=100.0):
                bot.run_cycle()
            self.assertTrue(mock_alert.called)
            text = mock_alert.call_args[0][0]
            self.assertIn("ОТКРЫТА BTCUSDT", text)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_close_position_sends_alert_with_pnl(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch("live_bot._alert") as mock_alert:
            bot = self._bot(tmp)
            bot.state.positions["BTCUSDT"] = {
                "qty": 6.0, "entry": 100.0, "stop": 97.0}
            mock_dec.return_value = fake_decisions(
                {"state": "CLOSED", "reason": "signal", "price": 103.0})
            with mock.patch.object(bot, "_live_price", return_value=103.0), \
                    mock.patch("live_bot.app.paper_add_trade"):
                bot.run_cycle()
            texts = [c[0][0] for c in mock_alert.call_args_list]
            self.assertTrue(any("ЗАКРЫТА BTCUSDT" in t for t in texts))
            close_text = [t for t in texts if "ЗАКРЫТА BTCUSDT" in t][0]
            self.assertIn("P&L", close_text)
            self.assertIn("USDT", close_text)

    def _bot(self, tmp, **kw):
        kw.setdefault("balance", 1000.0)
        kw.setdefault("state_file", os.path.join(tmp, "state.json"))
        kw.setdefault("kill_file", os.path.join(tmp, "kill"))
        kw.setdefault("heartbeat_file", os.path.join(tmp, "live_bot.heartbeat"))
        kw.setdefault("risk_pct", 2.0)
        kw.setdefault("stop_pct", 3.0)
        kw.setdefault("max_positions", 5)
        kw.setdefault("daily_loss_pct", 5.0)
        return live_bot.LiveBot(mode="paper", symbols=["BTCUSDT"], limit=80, **kw)


class TestDailyReports(unittest.TestCase):
    """Утренний/вечерний отчёт: расписание, формат, LiveBot.daily_report_text."""

    def test_report_minutes_parses(self):
        self.assertEqual(live_bot.report_minutes("08:30"), 510)
        self.assertEqual(live_bot.report_minutes("20:00", "08:00"), 1200)

    def test_report_minutes_falls_back_on_bad_input(self):
        self.assertEqual(live_bot.report_minutes("", "08:00"), 480)
        self.assertEqual(live_bot.report_minutes(None, "08:00"), 480)
        self.assertEqual(live_bot.report_minutes("abc", "08:00"), 480)
        self.assertEqual(live_bot.report_minutes("25:99", "08:00"), 480)

    def test_report_times_from_env_defaults(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            sched = live_bot.report_times_from_env()
        self.assertEqual(sched["morning"], 480)
        self.assertEqual(sched["evening"], 1200)

    def test_report_times_from_env_custom(self):
        with mock.patch.dict(os.environ,
                             {"LIVE_BOT_REPORT_MORNING": "07:15",
                              "LIVE_BOT_REPORT_EVENING": "21:45"}):
            sched = live_bot.report_times_from_env()
        self.assertEqual(sched["morning"], 435)
        self.assertEqual(sched["evening"], 1305)

    def test_due_reports_before_schedule(self):
        # 07:00 — ни утренний (08:00), ни вечерний (20:00) ещё не наступили
        self.assertEqual(live_bot.due_reports({}, 420, {"morning": 480,
                                                        "evening": 1200}), [])

    def test_due_reports_morning_only_once(self):
        schedule = {"morning": 480, "evening": 1200}
        today = time.strftime("%Y-%m-%d", time.gmtime())
        # 09:00 — утренний пора, вечерний ещё нет
        self.assertEqual(live_bot.due_reports({}, 540, schedule), ["morning"])
        # уже отправляли сегодня — повторно не шлём
        self.assertEqual(live_bot.due_reports({"morning": today}, 540,
                                              schedule), [])

    def test_due_reports_both_after_evening(self):
        schedule = {"morning": 480, "evening": 1200}
        # 21:00 — оба отчёта пора (morning ещё не отправлялся сегодня)
        self.assertEqual(live_bot.due_reports({}, 1260, schedule),
                         ["morning", "evening"])

    def test_format_daily_report_morning(self):
        text = live_bot.format_daily_report(
            "morning", balance=1012.34, day_pnl=12.5,
            positions={"BTCUSDT": {"entry": 100.0, "stop": 97.0}},
            trades_today=3, mode="testnet", interval="1h")
        self.assertIn("Утренний отчёт", text)
        self.assertIn("1012.34", text)
        self.assertIn("+12.50", text)
        self.assertIn("Сделок за сегодня: 3", text)
        self.assertIn("BTCUSDT", text)
        self.assertIn("testnet", text)

    def test_format_daily_report_evening_no_positions(self):
        text = live_bot.format_daily_report(
            "evening", balance=1000.0, day_pnl=-5.0, positions={})
        self.assertIn("Вечерний отчёт", text)
        self.assertIn("-5.00", text)
        self.assertIn("Позиций: 0", text)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_daily_report_text_after_run(self, mock_dec):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            mock_dec.return_value = fake_decisions(
                {"state": "OPEN", "entry_ref": 100.0, "stop": 97.0})
            today = time.strftime("%Y-%m-%d", time.gmtime())
            with mock.patch.object(bot, "_live_price", return_value=100.0), \
                    mock.patch("live_bot.app.global_pause_status",
                               return_value=False), \
                    mock.patch("live_bot.app.paper_list_trades",
                               return_value=[{"date": today, "symbol": "BTCUSDT"},
                                             {"date": today, "symbol": "ETHUSDT"},
                                             {"date": "1999-01-01",
                                              "symbol": "OLDUSDT"}]), \
                    mock.patch.object(bot, "buy_hold_day", return_value={}):
                bot.run_cycle()
                text = bot.daily_report_text("evening")
            self.assertIn("Вечерний отчёт", text)
            self.assertIn("Сделок за сегодня: 2", text)
            self.assertIn("Позиций: 1", text)
            self.assertIn("BTCUSDT", text)

    def test_buy_hold_pct(self):
        candles = [{"open": 100.0, "close": 102.0},
                   {"open": 102.5, "close": 105.0}]
        self.assertAlmostEqual(live_bot.buy_hold_pct(candles), 5.0, places=6)
        self.assertIsNone(live_bot.buy_hold_pct([]))
        self.assertIsNone(live_bot.buy_hold_pct([{"open": 0, "close": 5}]))

    def test_buy_hold_day_uses_klines_and_filters(self):
        """buy_hold_day собирает B&H по всем парам, пропуская сбои."""
        def _fake_klines(sym, interval, start_time, end_time):
            if sym == "BADUSDT":
                raise Exception("нет сети")
            return [{"open": 100.0, "close": 105.0}]
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp, symbols=["BTCUSDT", "BADUSDT"])
            with mock.patch("live_bot.app.get_klines_cached",
                            side_effect=_fake_klines):
                bh = bot.buy_hold_day()
        self.assertAlmostEqual(bh["BTCUSDT"], 5.0, places=6)
        self.assertNotIn("BADUSDT", bh)

    def test_format_day_trades_section(self):
        trades = [
            {"symbol": "BTCUSDT", "entry": 100.0, "exit": 103.0},
            {"symbol": "ETHUSDT", "entry": 2000.0, "exit": 1950.0},
            {"symbol": "SOLUSDT", "entry": 150.0, "exit": 151.5},
        ]
        lines = live_bot.format_day_trades_section(trades, day_pnl=12.5)
        text = "\n".join(lines)
        self.assertIn("📋 Закрытые сделки дня:", text)
        self.assertIn("BTCUSDT: вход 100 → 103 (+3.00%)", text)
        self.assertIn("ETHUSDT: вход 2000 → 1950 (-2.50%)", text)
        self.assertIn("SOLUSDT: вход 150 → 151.5 (+1.00%)", text)
        # win rate 2/3 = 67%, суммарный P&L из состояния бота; склонение
        # «3 сделки» (не «сделок») через plural_ru
        self.assertIn("Итог: 3 сделки, win rate 67%, суммарный P&L +12.50 USDT",
                      text)

    def test_plural_ru(self):
        self.assertEqual(live_bot.plural_ru(1, "сделка", "сделки", "сделок"),
                         "сделка")
        self.assertEqual(live_bot.plural_ru(2, "сделка", "сделки", "сделок"),
                         "сделки")
        self.assertEqual(live_bot.plural_ru(3, "сделка", "сделки", "сделок"),
                         "сделки")
        self.assertEqual(live_bot.plural_ru(5, "сделка", "сделки", "сделок"),
                         "сделок")
        self.assertEqual(live_bot.plural_ru(11, "сделка", "сделки", "сделок"),
                         "сделок")
        self.assertEqual(live_bot.plural_ru(21, "сделка", "сделки", "сделок"),
                         "сделка")
        self.assertEqual(live_bot.plural_ru(24, "сделка", "сделки", "сделок"),
                         "сделки")

    def test_format_day_trades_section_empty(self):
        self.assertEqual(live_bot.format_day_trades_section([], 0.0), [])

    def test_format_buy_hold_section(self):
        bh = {"BTCUSDT": 2.5, "ETHUSDT": -0.5}
        lines = live_bot.format_buy_hold_section(bh, day_pnl=30.0, balance=1030.0)
        text = "\n".join(lines)
        self.assertIn("📈 Buy & Hold за день (равные веса): +1.00%", text)
        self.assertIn("BTCUSDT +2.50% | ETHUSDT -0.50%", text)
        # стратегия: 30/1000 = 3% > B&H 1% -> лучше
        self.assertIn("Стратегия +3.00% против B&H +1.00%:", text)
        self.assertIn("стратегия лучше B&H", text)

    def test_format_buy_hold_section_worse_verdict(self):
        bh = {"BTCUSDT": 5.0}
        lines = live_bot.format_buy_hold_section(bh, day_pnl=-10.0, balance=990.0)
        text = "\n".join(lines)
        self.assertIn("B&H лучше стратегии", text)

    def test_format_buy_hold_section_on_par_verdict(self):
        bh = {"BTCUSDT": 2.0}
        lines = live_bot.format_buy_hold_section(bh, day_pnl=20.0, balance=1020.0)
        text = "\n".join(lines)
        self.assertIn("на уровне B&H", text)

    def test_format_buy_hold_section_zero_start_equity(self):
        """Капитал на начало дня ≤ 0 — доходность стратегии не считается,
        но B&H-блок всё равно выводится с честным предупреждением."""
        lines = live_bot.format_buy_hold_section(
            {"BTCUSDT": 2.5}, day_pnl=100.0, balance=100.0)
        text = "\n".join(lines)
        self.assertIn("📈 Buy & Hold за день (равные веса): +2.50%", text)
        self.assertIn("капитал на начало дня ≤ 0", text)
        self.assertNotIn("Стратегия", text)

    def test_format_buy_hold_section_empty(self):
        self.assertEqual(live_bot.format_buy_hold_section({}, 0.0, 1000.0), [])

    def test_format_daily_report_evening_includes_day_summary(self):
        text = live_bot.format_daily_report(
            "evening", balance=1030.0, day_pnl=30.0,
            positions={"BTCUSDT": {"entry": 100.0, "stop": 97.0}},
            trades_today=1,
            closed_trades=[{"symbol": "BTCUSDT", "entry": 100.0,
                            "exit": 103.0}],
            buy_hold={"BTCUSDT": 2.5}, mode="testnet", interval="1h")
        self.assertIn("Вечерний отчёт", text)
        self.assertIn("📋 Закрытые сделки дня:", text)
        self.assertIn("📈 Buy & Hold за день", text)
        self.assertIn("⚖️ Стратегия +3.00% против B&H +2.50%:", text)

    def test_format_daily_report_morning_has_no_day_summary(self):
        text = live_bot.format_daily_report(
            "morning", balance=1030.0, day_pnl=30.0, positions={},
            trades_today=1, closed_trades=[{"symbol": "BTCUSDT",
                                            "entry": 100.0,
                                            "exit": 103.0}],
            buy_hold={"BTCUSDT": 2.5})
        self.assertIn("Утренний отчёт", text)
        self.assertNotIn("📋 Закрытые сделки дня:", text)
        self.assertNotIn("📈 Buy & Hold", text)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_daily_report_text_evening_gathers_trades_and_bh(self, mock_dec):
        """Вечерний отчёт: закрытые сделки дня + B&H собираются из журнала
        и свечей (buy_hold_day), а не только число сделок."""
        today = time.strftime("%Y-%m-%d", time.gmtime())
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            mock_dec.return_value = fake_decisions({"state": "NO_SIGNAL"})
            with mock.patch("live_bot.app.paper_list_trades",
                            return_value=[{"date": today, "symbol": "BTCUSDT",
                                           "entry": 100.0, "exit": 103.0}]), \
                    mock.patch.object(bot, "buy_hold_day",
                                      return_value={"BTCUSDT": 2.5}), \
                    mock.patch("live_bot.app.global_pause_status",
                               return_value=False):
                text = bot.daily_report_text("evening")
            self.assertIn("📋 Закрытые сделки дня:", text)
            self.assertIn("BTCUSDT: вход 100 → 103 (+3.00%)", text)
            self.assertIn("📈 Buy & Hold за день", text)

    @mock.patch.object(live_bot.signal_monitor, "decision_for_symbol")
    def test_daily_report_text_evening_survives_bh_failure(self, mock_dec):
        """B&H-данные недоступны (сбой сети) — отчёт всё равно отправляется."""
        today = time.strftime("%Y-%m-%d", time.gmtime())
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            mock_dec.return_value = fake_decisions({"state": "NO_SIGNAL"})
            with mock.patch("live_bot.app.paper_list_trades",
                            return_value=[{"date": today, "symbol": "BTCUSDT",
                                           "entry": 100.0, "exit": 101.0}]), \
                    mock.patch.object(bot, "buy_hold_day",
                                      side_effect=Exception("нет сети")), \
                    mock.patch("live_bot.app.global_pause_status",
                               return_value=False):
                text = bot.daily_report_text("evening")
            self.assertIn("Вечерний отчёт", text)
            self.assertNotIn("📈 Buy & Hold", text)
            self.assertIn("📋 Закрытые сделки дня:", text)

    def test_daily_report_text_without_run_is_safe(self):
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch("live_bot.app.paper_list_trades",
                           side_effect=Exception("нет БД")):
            bot = self._bot(tmp)
            text = bot.daily_report_text("morning")
            self.assertIn("Утренний отчёт", text)
            self.assertIn("Сделок за сегодня: 0", text)

    def _bot(self, tmp, **kw):
        kw.setdefault("balance", 1000.0)
        kw.setdefault("state_file", os.path.join(tmp, "state.json"))
        kw.setdefault("kill_file", os.path.join(tmp, "kill"))
        kw.setdefault("heartbeat_file", os.path.join(tmp, "live_bot.heartbeat"))
        kw.setdefault("risk_pct", 2.0)
        kw.setdefault("stop_pct", 3.0)
        kw.setdefault("max_positions", 5)
        kw.setdefault("daily_loss_pct", 5.0)
        kw.setdefault("symbols", ["BTCUSDT"])
        return live_bot.LiveBot(mode="paper", limit=80, **kw)


class TestBotResilience(unittest.TestCase):
    """Устойчивость автопилота: run_cycle_safe не даёт исключению убить бота,
    алерты о сбоях идут с троттлингом (1-й и каждый 5-й), а уведомления о
    запуске/остановке формируются корректно."""

    class _FakeBot:
        """Бот-заглушка: run_cycle возвращает строки или кидает исключение."""

        def __init__(self, error=None, lines=None):
            self.error = error
            self.lines = lines or ["строка сводки"]
            self.calls = 0

        def run_cycle(self):
            self.calls += 1
            if self.error:
                raise self.error
            return self.lines

    def test_success_returns_lines_and_resets_failures(self):
        bot = self._FakeBot()
        lines, failures = live_bot.run_cycle_safe(bot, consecutive_failures=3)
        self.assertEqual(lines, ["строка сводки"])
        self.assertEqual(failures, 0)  # счётчик сброшен при успехе

    def test_failure_returns_empty_and_counts(self):
        bot = self._FakeBot(error=OSError("нет сети"))
        with mock.patch("live_bot._alert") as mock_alert, \
                mock.patch("live_bot._log"):
            lines, failures = live_bot.run_cycle_safe(bot)
        self.assertEqual(lines, [])
        self.assertEqual(failures, 1)
        mock_alert.assert_called_once()
        self.assertIn("Ошибка цикла", mock_alert.call_args[0][0])

    def test_failure_counter_accumulates_across_calls(self):
        bot = self._FakeBot(error=OSError("нет сети"))
        with mock.patch("live_bot._alert"), mock.patch("live_bot._log"):
            _, f1 = live_bot.run_cycle_safe(bot)
            _, f2 = live_bot.run_cycle_safe(bot, f1)
            _, f3 = live_bot.run_cycle_safe(bot, f2)
        self.assertEqual(f3, 3)

    def test_keyboard_interrupt_not_swallowed(self):
        bot = self._FakeBot(error=KeyboardInterrupt())
        with self.assertRaises(KeyboardInterrupt):
            live_bot.run_cycle_safe(bot)

    def test_alert_throttling_first_and_fifth(self):
        # 1-й сбой алертим, 2-4 нет, 5-й снова да
        self.assertTrue(live_bot.should_alert_cycle_failure(1))
        self.assertFalse(live_bot.should_alert_cycle_failure(2))
        self.assertFalse(live_bot.should_alert_cycle_failure(4))
        self.assertTrue(live_bot.should_alert_cycle_failure(5))
        self.assertTrue(live_bot.should_alert_cycle_failure(10))
        self.assertFalse(live_bot.should_alert_cycle_failure(0))

    def test_startup_message_contains_mode_symbols_balance(self):
        msg = live_bot.format_startup_message(
            "paper", ["BTCUSDT", "ETHUSDT"], "1h", 1234.5)
        self.assertIn("🚀", msg)
        self.assertIn("paper", msg)
        self.assertIn("BTCUSDT", msg)
        self.assertIn("ETHUSDT", msg)
        self.assertIn("1234.50", msg)

    def test_shutdown_message_contains_reason(self):
        msg = live_bot.format_shutdown_message("команда /stop из Telegram")
        self.assertIn("⏹", msg)
        self.assertIn("команда /stop из Telegram", msg)


class TestDotEnv(unittest.TestCase):
    """_load_dotenv: подхват .env для запуска через Планировщик задач."""

    def test_loads_key_value_from_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_path = os.path.join(tmp, ".env")
            with open(env_path, "w", encoding="utf-8") as f:
                f.write("# комментарий\n")
                f.write("BINANCE_API_KEY=abc123\n")
                f.write("LIVE_BOT_WEBHOOK_URL=\"https://hook/x\"\n")
            # Проверяем ВНУТРИ mock.patch.dict: при выходе из контекста
            # окружение восстанавливается, и записи _load_dotenv пропадают.
            with mock.patch.dict(os.environ, {}, clear=False):
                live_bot._load_dotenv(env_path)
                self.assertEqual(os.environ.get("BINANCE_API_KEY"), "abc123")
                self.assertEqual(os.environ.get("LIVE_BOT_WEBHOOK_URL"),
                                 "https://hook/x")

    def test_does_not_override_existing_env(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_path = os.path.join(tmp, ".env")
            with open(env_path, "w", encoding="utf-8") as f:
                f.write("BINANCE_API_KEY=from_file\n")
            with mock.patch.dict(os.environ,
                                 {"BINANCE_API_KEY": "already_set"}):
                live_bot._load_dotenv(env_path)
                self.assertEqual(os.environ.get("BINANCE_API_KEY"),
                                 "already_set")

    def test_missing_file_is_noop(self):
        live_bot._load_dotenv("/нет_такого_файла/.env")  # не должно упасть


class TestSavedTelegramFallback(unittest.TestCase):
    """apply_saved_telegram_env: бот подхватывает Telegram-настройки из
    дашборда (вкладка «Telegram»), если env/.env не заданы."""

    def test_env_has_priority_over_saved(self):
        with mock.patch.dict(
                os.environ,
                {"LIVE_BOT_TELEGRAM_TOKEN": "env-token",
                 "LIVE_BOT_TELEGRAM_CHAT_ID": "env-chat"}), \
                mock.patch("live_bot.app.get_saved_telegram_settings",
                           return_value={"token": "saved-token",
                                         "chat_id": "saved-chat",
                                         "webhook_url": ""}):
            token, chat = live_bot.apply_saved_telegram_env()
        self.assertEqual((token, chat), ("env-token", "env-chat"))

    def test_falls_back_to_saved_settings(self):
        with mock.patch.dict(os.environ, {}, clear=False), \
                mock.patch("live_bot.app.get_saved_telegram_settings",
                           return_value={"token": "saved-token",
                                         "chat_id": "saved-chat",
                                         "webhook_url": "https://hook/x"}):
            token, chat = live_bot.apply_saved_telegram_env()
            self.assertEqual((token, chat), ("saved-token", "saved-chat"))
            # прокинуты в os.environ, чтобы _telegram_send/_alert работали
            self.assertEqual(os.environ.get("LIVE_BOT_TELEGRAM_TOKEN"),
                             "saved-token")
            self.assertEqual(os.environ.get("LIVE_BOT_TELEGRAM_CHAT_ID"),
                             "saved-chat")
            self.assertEqual(os.environ.get("LIVE_BOT_WEBHOOK_URL"),
                             "https://hook/x")

    def test_partial_env_fills_missing_from_saved(self):
        with mock.patch.dict(
                os.environ, {"LIVE_BOT_TELEGRAM_TOKEN": "env-token"}), \
                mock.patch("live_bot.app.get_saved_telegram_settings",
                           return_value={"token": "saved-token",
                                         "chat_id": "saved-chat",
                                         "webhook_url": ""}):
            token, chat = live_bot.apply_saved_telegram_env()
        self.assertEqual((token, chat), ("env-token", "saved-chat"))

    def test_saved_missing_returns_empty(self):
        with mock.patch.dict(os.environ, {}, clear=False), \
                mock.patch("live_bot.app.get_saved_telegram_settings",
                           return_value={"token": "", "chat_id": "",
                                         "webhook_url": ""}):
            token, chat = live_bot.apply_saved_telegram_env()
        self.assertEqual((token, chat), ("", ""))

    def test_db_failure_is_best_effort(self):
        with mock.patch.dict(os.environ, {}, clear=False), \
                mock.patch("live_bot.app.get_saved_telegram_settings",
                           side_effect=Exception("нет БД")):
            token, chat = live_bot.apply_saved_telegram_env()
        self.assertEqual((token, chat), ("", ""))
