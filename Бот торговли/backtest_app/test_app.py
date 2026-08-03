# -*- coding: utf-8 -*-
"""Юнит-тесты для бэктест-дашборда (запуск: python -m unittest test_app).

Стратегии и индикаторы тестируются на синтетических данных, без сети.
Доступ к Binance мокается.
"""
import os
import subprocess
import tempfile
import unittest
from unittest import mock

import app


def make_candles(closes, interval_ms=3600000, start_time=1600000000000):
    """Свечи из ряда цен закрытия. open = close предыдущего бара,
    high/low — с небольшими фитилями (зависят от индекса бара)."""
    candles = []
    prev_close = closes[0]
    for i, c in enumerate(closes):
        t = start_time + i * interval_ms
        o = prev_close if i > 0 else c
        high = max(o, c) + (i % 3)
        low = min(o, c) - 1
        candles.append({"time": t, "open": o, "high": high, "low": low,
                        "close": c, "volume": 1000.0})
        prev_close = c
    return candles


class TestIndicators(unittest.TestCase):

    def test_interval_to_ms(self):
        self.assertEqual(app.interval_to_ms("1h"), 3_600_000)
        self.assertEqual(app.interval_to_ms("1d"), 86_400_000)
        with self.assertRaises(ValueError):
            app.interval_to_ms("zzz")

    def test_sma(self):
        values = [1, 2, 3, 4, 5]
        result = app.sma(values, 3)
        self.assertEqual(result[:2], [None, None])
        self.assertEqual(result[2], 2.0)
        self.assertEqual(result[3], 3.0)
        self.assertEqual(result[4], 4.0)

    def test_smma(self):
        values = [1, 2, 3, 4, 5]
        result = app.smma(values, 3)
        self.assertEqual(result[:2], [None, None])
        self.assertEqual(result[2], 2.0)  # первое значение = SMA
        self.assertTrue(all(v is not None for v in result[2:]))

    def test_shift_forward(self):
        values = [1, 2, 3, None]
        result = app.shift_forward(values, 1)
        self.assertEqual(result[0], None)
        self.assertEqual(result[1], 1)
        self.assertEqual(result[2], 2)

    def test_fractals(self):
        # высокий бар на позиции 2 -> подтверждение на позиции 4
        highs = [10, 11, 20, 11, 10, 9, 8]
        lows = [8, 9, 5, 9, 8, 7, 6]
        candles = [{"high": h, "low": l} for h, l in zip(highs, lows)]
        fh, fl = app.compute_fractals(candles)
        self.assertEqual(fh[4], 20.0)  # подтверждён на баре i+2
        self.assertEqual(fh[2], None)  # в момент образования ещё неизвестен
        self.assertEqual(fl[4], 5.0)

    def test_ao(self):
        candles = make_candles([100 + i for i in range(40)])
        ao = app.compute_ao(candles)
        self.assertIsNone(ao[32])       # медленная SMA(34) ещё не определена
        self.assertIsNotNone(ao[33])    # первое значение AO на баре 33

    def test_atr(self):
        candles = make_candles([100.0] * 20)
        atr = app.compute_atr(candles, 14)
        self.assertIsNone(atr[12])
        self.assertIsNotNone(atr[13])
        self.assertTrue(all(v > 0 for v in atr[13:] if v is not None))

    def test_higher_tf_no_lookahead(self):
        # бар старшего ТФ (1h) открыт в 0, закрывается в 3600000
        higher_trend = [(0, True)]
        candles = [{"time": 3599999}, {"time": 3600001}]
        mapped = app.map_higher_trend_to_candles(candles, higher_trend, 3600000)
        self.assertIsNone(mapped[0])          # бар ещё не закрылся
        self.assertIs(mapped[1], True)        # бар уже закрылся — можно использовать


class TestSMAStrategy(unittest.TestCase):

    def setUp(self):
        # нисходящий тренд, затем резкий разворот вверх — кроссовер на баре 9
        self.closes = [100, 98, 96, 94, 92, 90, 88, 86, 100, 110, 120,
                       130, 140, 150, 160, 170]
        self.candles = make_candles(self.closes)

    def test_executes_at_next_bar_open(self):
        res = app.run_backtest_sma(self.candles, fast_period=2, slow_period=5,
                                   starting_balance=1000, fee_pct=0,
                                   slippage_pct=0, interval_ms=3600000)
        buys = [t for t in res["trades"] if t["type"] == "BUY"]
        self.assertTrue(buys, "должна быть хотя бы одна покупка")
        first = buys[0]
        # кроссовер на закрытии бара 8 -> вход на open бара 9 = close бара 8
        self.assertEqual(first["time"], self.candles[9]["time"])
        self.assertEqual(first["price"], 100.0)
        self.assertAlmostEqual(first["qty"], 1000 / 100, places=5)

    def test_stop_loss(self):
        closes = [100, 98, 96, 94, 92, 90, 88, 86, 100, 110, 85, 95, 100, 105, 110]
        res = app.run_backtest_sma(make_candles(closes), fast_period=2, slow_period=5,
                                   starting_balance=1000, stop_loss_pct=5,
                                   fee_pct=0, slippage_pct=0, interval_ms=3600000)
        stops = [t for t in res["trades"] if "стоп-лосс" in t["type"]]
        self.assertTrue(stops)
        self.assertEqual(stops[0]["price"], 95.0)  # 100 * (1 - 0.05)
        self.assertLess(stops[0]["pnl"], 0)

    def test_take_profit(self):
        closes = [100, 98, 96, 94, 92, 90, 88, 86, 100, 110, 118, 135, 130, 125, 120]
        res = app.run_backtest_sma(make_candles(closes), fast_period=2, slow_period=5,
                                   starting_balance=1000, take_profit_pct=20,
                                   fee_pct=0, slippage_pct=0, interval_ms=3600000)
        tps = [t for t in res["trades"] if "тейк-профит" in t["type"]]
        self.assertTrue(tps)
        self.assertEqual(tps[0]["price"], 120.0)  # 100 * 1.2
        self.assertEqual(tps[0]["time"], self.candles[11]["time"])

    def test_fees_reduce_returns(self):
        def run(fee):
            return app.run_backtest_sma(
                self.candles, fast_period=2, slow_period=5, starting_balance=1000,
                fee_pct=fee, slippage_pct=0, interval_ms=3600000)
        free = run(0)["stats"]
        with_fee = run(1.0)["stats"]
        self.assertGreater(free["final_balance"], with_fee["final_balance"])


class TestChaosStrategy(unittest.TestCase):

    @staticmethod
    def rally_candles():
        closes = []
        for i in range(10):
            closes.append(100 - i)                          # лёгкий спад
        closes += [95, 94, 96, 93, 97, 92, 96, 93, 95, 94]  # боковик -> фрактал
        for i in range(40):
            closes.append(110 + i * 5)                      # сильный рост
        return closes

    def test_enters_position(self):
        candles = make_candles(self.rally_candles())
        res = app.run_backtest_chaos(candles, starting_balance=1000, risk_pct=2,
                                     stop_loss_pct=5, fee_pct=0, slippage_pct=0,
                                     interval_ms=3600000)
        buys = [t for t in res["trades"] if t["type"] == "BUY"]
        self.assertTrue(buys, "Chaos должен войти в позицию на сильном росте")
        self.assertGreater(res["stats"]["final_balance"], 0)

    def test_no_trades_on_short_data(self):
        candles = make_candles([100 + i for i in range(25)])
        res = app.run_backtest_chaos(candles, starting_balance=1000,
                                     fee_pct=0, slippage_pct=0,
                                     interval_ms=3600000)
        self.assertEqual(res["stats"]["total_trades"], 0)
        self.assertEqual(res["stats"]["final_balance"], 1000)

    def test_take_profit(self):
        candles = make_candles(self.rally_candles())
        res = app.run_backtest_chaos(candles, starting_balance=1000, risk_pct=2,
                                     stop_loss_pct=5, take_profit_pct=10,
                                     fee_pct=0, slippage_pct=0, interval_ms=3600000)
        tps = [t for t in res["trades"] if "тейк-профит" in t["type"]]
        self.assertTrue(tps)

    def test_atr_stop(self):
        closes = self.rally_candles()
        closes += [140, 100, 60, 30]  # резкий обвал: ниже стопа за один бар
        candles = make_candles(closes)
        res = app.run_backtest_chaos(candles, starting_balance=1000, risk_pct=2,
                                     stop_mode="atr", atr_period=14, atr_mult=3,
                                     fee_pct=0, slippage_pct=0, interval_ms=3600000)
        stops = [t for t in res["trades"] if "стоп-лосс" in t["type"]]
        self.assertTrue(stops, "ATR-стоп должен сработать при обвале")

    def test_trailing_stop_raises_stop(self):
        closes = self.rally_candles()
        closes += [300, 280, 260, 240]  # откат после роста
        candles = make_candles(closes)
        res = app.run_backtest_chaos(candles, starting_balance=1000, risk_pct=2,
                                     stop_loss_pct=3, trail_mult=3,
                                     fee_pct=0, slippage_pct=0, interval_ms=3600000)
        stops = [t for t in res["trades"] if "стоп-лосс" in t["type"]]
        buys = [t for t in res["trades"] if t["type"] == "BUY"]
        self.assertTrue(stops and buys)
        # трейлинг поднял стоп выше цены входа -> стоп-аут по цене > цены входа
        self.assertGreater(stops[0]["price"], buys[0]["price"])

    def test_mouth_filter_blocks_entry_in_flat_market(self):
        """При узкой пасти Аллигатора (боковик) вход должен блокироваться,
        даже если формальный порядок линий (lips>teeth>jaw) уже наступил."""
        closes = []
        for i in range(60):
            closes.append(100 + (i % 4) * 0.05)  # почти плоский рынок, микро-шум
        candles = make_candles(closes)
        res_no_filter = app.run_backtest_chaos(
            candles, starting_balance=1000, risk_pct=2, stop_loss_pct=5,
            mouth_min_pct=0.0, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        res_filtered = app.run_backtest_chaos(
            candles, starting_balance=1000, risk_pct=2, stop_loss_pct=5,
            mouth_min_pct=2.0, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        buys_filtered = [t for t in res_filtered["trades"] if t["type"] == "BUY"]
        self.assertEqual(len(buys_filtered), 0,
                         "Фильтр ширины пасти должен блокировать вход во флэте")

    def test_exit_line_teeth_holds_longer_than_lips(self):
        """При выходе по Teeth (медленнее Lips) позиция должна закрываться
        не раньше, чем при выходе по Lips на одном и том же откате."""
        closes = self.rally_candles()
        closes += [c for c in range(closes[-1] - 5, closes[-1] - 60, -5)]  # плавный откат
        candles = make_candles(closes)
        res_lips = app.run_backtest_chaos(
            candles, starting_balance=1000, risk_pct=2, stop_loss_pct=50,
            exit_line="lips", fee_pct=0, slippage_pct=0, interval_ms=3600000)
        res_teeth = app.run_backtest_chaos(
            candles, starting_balance=1000, risk_pct=2, stop_loss_pct=50,
            exit_line="teeth", fee_pct=0, slippage_pct=0, interval_ms=3600000)
        exit_lips = [t for t in res_lips["trades"] if t["type"] != "BUY"][0]
        exit_teeth = [t for t in res_teeth["trades"] if t["type"] != "BUY"][0]
        self.assertGreaterEqual(exit_teeth["time"], exit_lips["time"],
                                "Выход по Teeth не должен наступать раньше выхода по Lips")

    def test_signal_exit_executes_at_next_bar_open(self):
        """Сигнальный выход должен исполняться на open СЛЕДУЮЩЕГО бара
        (как вход), а не мгновенно по close бара, на котором обнаружен сигнал."""
        closes = self.rally_candles()
        closes += [c for c in range(closes[-1] - 5, closes[-1] - 60, -5)]
        candles = make_candles(closes)
        res = app.run_backtest_chaos(
            candles, starting_balance=1000, risk_pct=2, stop_loss_pct=50,
            exit_line="lips", fee_pct=0, slippage_pct=0, interval_ms=3600000)
        exit_trade = [t for t in res["trades"] if t["type"] != "BUY"][0]
        exit_time = exit_trade["time"]
        exit_candle = next(c for c in candles if c["time"] == exit_time)
        # Цена исполнения должна совпадать с open этого бара (без проскальзывания),
        # а не с close предыдущего бара, на котором сработал сигнал.
        self.assertAlmostEqual(exit_trade["price"], exit_candle["open"], places=6)


class TestDonchianStrategy(unittest.TestCase):

    def test_enters_on_breakout_next_open(self):
        # боковик, затем пробой максимума канала (N=5) на баре 6
        closes = [100.0] * 6 + [110, 111, 112, 113, 114, 115]
        candles = make_candles(closes)
        res = app.run_backtest_donchian(candles, donchian_period=5,
                                        starting_balance=1000, risk_pct=2,
                                        stop_loss_pct=5, fee_pct=0,
                                        slippage_pct=0, interval_ms=3600000)
        buys = [t for t in res["trades"] if t["type"] == "BUY"]
        self.assertTrue(buys, "Дончиан должен войти при пробое канала")
        # сигнал на закрытии бара 6 (close 110 > максимума баров 1-5) ->
        # вход на open бара 7 = close бара 6 = 110.0
        self.assertEqual(buys[0]["time"], candles[7]["time"])
        self.assertEqual(buys[0]["price"], 110.0)

    def test_no_trades_on_flat(self):
        # без пробоя максимума канала сделок нет, баланс не меняется
        candles = make_candles([100.0] * 40)
        res = app.run_backtest_donchian(candles, donchian_period=20,
                                        starting_balance=1000, fee_pct=0,
                                        slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res["stats"]["total_trades"], 0)
        self.assertEqual(res["stats"]["final_balance"], 1000)

    def test_atr_filter_blocks_entry(self):
        # огромный множитель фильтра -> вход ни разу не проходит
        candles = make_candles([100.0] * 6 + [110, 111, 112, 113, 114, 115])
        res = app.run_backtest_donchian(candles, donchian_period=5,
                                        atr_filter_period=5,
                                        atr_filter_mult=100.0, atr_period=2,
                                        starting_balance=1000, fee_pct=0,
                                        slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res["stats"]["total_trades"], 0)


class TestReversalStrategy(unittest.TestCase):

    @staticmethod
    def v_shape_closes():
        # подъём, резкое падение до перепроданности, затем разворот вверх
        closes = ([100 + i for i in range(15)] +
                  [114 - 3 * i for i in range(15)] +
                  [75 + 2 * i for i in range(25)])
        return closes

    def test_enters_on_rsi_reversal_next_open(self):
        closes = self.v_shape_closes()
        candles = make_candles(closes)
        res = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                        starting_balance=1000, risk_pct=2,
                                        stop_loss_pct=5, fee_pct=0,
                                        slippage_pct=0, interval_ms=3600000)
        buys = [t for t in res["trades"] if t["type"] == "BUY"]
        self.assertTrue(buys, "Reversal должен войти после разворота RSI из перепроданности")
        # сигнал на закрытии бара idx-1 -> вход на open бара idx
        rsi = app.compute_rsi(closes, 14)
        first_buy_time = buys[0]["time"]
        idx = [c["time"] for c in candles].index(first_buy_time)
        self.assertEqual(buys[0]["price"], candles[idx]["open"])
        # сигнал: на закрытии idx-1 RSI был ниже oversold, а на закрытии idx — уже нет
        self.assertLess(rsi[idx - 2], 30.0)
        self.assertGreaterEqual(rsi[idx - 1], 30.0)

    def test_no_trades_on_steady_uptrend(self):
        # RSI почти всегда вверху — перепроданности нет, сделок нет
        candles = make_candles([100 + i for i in range(50)])
        res = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                        starting_balance=1000, fee_pct=0,
                                        slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res["stats"]["total_trades"], 0)
        self.assertEqual(res["stats"]["final_balance"], 1000)

    def test_vol_filter_blocks_entry(self):
        # огромный множитель фильтра волатильности -> вход ни разу не проходит
        candles = make_candles(self.v_shape_closes())
        res = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                        vol_filter_period=5,
                                        vol_filter_mult=100.0, atr_period=2,
                                        starting_balance=1000, fee_pct=0,
                                        slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res["stats"]["total_trades"], 0)

    def test_compute_ema(self):
        closes = [100] * 20 + [120] * 20
        ema = app.compute_ema(closes, 10)
        self.assertEqual(len(ema), len(closes))
        # первые period-1 значений None, дальше числа
        self.assertTrue(all(v is None for v in ema[:9]))
        self.assertTrue(all(v is not None for v in ema[9:]))
        # после роста цены EMA растёт выше seed
        self.assertGreater(ema[-1], ema[9])
        # EMA50 на длинном ряду тоже работает
        ema50 = app.compute_ema(closes, 50)
        self.assertEqual(len(ema50), len(closes))

    def _downtrend_closes(self):
        # Подъём, затяжное глубокое падение (RSI в перепроданности) и слабый отскок,
        # при котором цена остаётся ниже EMA50. Длина ряда > 100 баров, чтобы
        # EMA50 был уже прогрет к моменту сигнала.
        up = [100 + 3 * i for i in range(60)]               # 100 -> 277
        top = up[-1]
        drop = [top - 4 * (b + 1) for b in range(25)]       # 277 -> 177
        bottom = drop[-1]
        bounce = [bottom + 2 * r for r in range(25)]        # слабый отскок 177 -> 227
        return up + drop + bounce

    def test_trend_filter_blocks_entry_when_ema_falling(self):
        closes = self._downtrend_closes()
        candles = make_candles(closes)
        # без фильтра вход есть
        res_no = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertGreater(res_no["stats"]["total_trades"], 0)
        # EMA50 к моменту сигнала уже прогрет — блокировка реальная,
        # а не из-за отсутствия данных на прогрев. Фильтр проверяет наклон
        # EMA на баре сигнала (idx-1): если EMA падает — вход запрещён.
        ema = app.compute_ema(closes, 50)
        first_buy = next(t for t in res_no["trades"] if t["type"] == "BUY")
        idx = [c["time"] for c in candles].index(first_buy["time"])
        sig = idx - 1
        self.assertIsNotNone(ema[sig])
        self.assertIsNotNone(ema[sig - 1])
        self.assertLess(ema[sig], ema[sig - 1])
        # с тренд-фильтром EMA50 (наклон) тот же сигнал заблокирован
        res_tf = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           trend_ema_period=50,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res_tf["stats"]["total_trades"], 0)

    def test_trend_filter_allows_entry_when_ema_rising(self):
        # Крутой подъём (EMA50 далеко ниже цены), затем глубокое падение
        # (RSI в перепроданности) и сильный отскок — на баре сигнала EMA50
        # уже развернулась вверх (наклон >= 0), фильтр пропускает вход.
        up = [100 + 6 * i for i in range(80)]               # 100 -> 574
        top = up[-1]
        drop = [top - 8 * (b + 1) for b in range(15)]       # 574 -> 454
        bottom = drop[-1]
        bounce = [bottom + 8 * r for r in range(20)]        # сильный отскок 454 -> 606
        closes = up + drop + bounce
        candles = make_candles(closes)
        res_no = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertGreater(res_no["stats"]["total_trades"], 0)
        # с фильтром вход тоже есть, и на баре сигнала наклон EMA50 >= 0
        res_tf = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           trend_ema_period=50,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertGreater(res_tf["stats"]["total_trades"], 0)
        ema = app.compute_ema(closes, 50)
        first_buy = next(t for t in res_tf["trades"] if t["type"] == "BUY")
        idx = [c["time"] for c in candles].index(first_buy["time"])
        sig = idx - 1
        self.assertIsNotNone(ema[sig])
        self.assertIsNotNone(ema[sig - 1])
        self.assertGreaterEqual(ema[sig], ema[sig - 1])

    def test_trend_filter_parsing_via_dispatch(self):
        closes = self._downtrend_closes()
        candles = make_candles(closes)
        # volfm=0, чтобы фильтр волатильности не блокировал входы на синтетике
        # (тест проверяет именно тренд-фильтр, а не ATR-фильтр)
        res, error, status = app._run_strategy_on_candles(
            candles, "AAAUSDT",
            {"strategy": "reversal", "rsiperiod": "14", "oversold": "30",
             "exitrsi": "70", "volfilt": "20", "volfm": "0",
             "risk": "2", "stop": "5", "trendema": "50"},
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error)
        # EMA падает -> вход заблокирован тренд-фильтром (наклон)
        self.assertEqual(res["stats"]["total_trades"], 0)
        # trendema=0 -> тот же ряд даёт входы
        res2, error2, _ = app._run_strategy_on_candles(
            candles, "AAAUSDT",
            {"strategy": "reversal", "rsiperiod": "14", "oversold": "30",
             "exitrsi": "70", "volfilt": "20", "volfm": "0",
             "risk": "2", "stop": "5", "trendema": "0"},
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error2)
        self.assertGreater(res2["stats"]["total_trades"], 0)

    def _rsi_downtrend_closes(self):
        # Затяжной подъём, затем длительное падение (RSI(50) уходит ниже 40),
        # резкий провал (RSI(14) в перепроданности) и слабый отскок — на баре
        # сигнала RSI(50) всё ещё < 40. Ряд подобран эмпирически: без фильтра
        # 1 сделка, с фильтром trendrsi=50 — 0.
        up = [100 + 2 * i for i in range(90)]                # 100 -> 278
        decl = [up[-1] - 1.5 * (k + 1) for k in range(60)]   # 278 -> 188
        top_d = decl[-1]
        drop = [top_d - 10 * (k + 1) for k in range(10)]     # 188 -> 88
        bottom = drop[-1]
        bounce = [bottom + 6 * r for r in range(8)]          # слабый отскок
        return up + decl + drop + bounce

    def test_trend_rsi_filter_blocks_entry_when_rsi50_low(self):
        closes = self._rsi_downtrend_closes()
        candles = make_candles(closes)
        res_no = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertGreater(res_no["stats"]["total_trades"], 0)
        # На баре сигнала (idx-1) RSI(50) ниже 40 — фильтр реально блокирует
        rsi50 = app.compute_rsi(closes, 50)
        first_buy = next(t for t in res_no["trades"] if t["type"] == "BUY")
        idx = [c["time"] for c in candles].index(first_buy["time"])
        sig = idx - 1
        self.assertIsNotNone(rsi50[sig])
        self.assertLess(rsi50[sig], 40)
        # С фильтром trendrsi=50 тот же сигнал заблокирован
        res_tf = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           trend_rsi_period=50,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res_tf["stats"]["total_trades"], 0)

    def test_trend_rsi_filter_allows_entry_when_rsi50_high(self):
        # Долгий подъём (RSI(50) далеко выше 40), резкое проседание
        # (RSI(14) в перепроданности) и сильный отскок — на баре сигнала
        # RSI(50) >= 40, фильтр пропускает вход. Ряд подобран эмпирически:
        # и без фильтра, и с фильтром 1 сделка.
        up = [100 + 4 * i for i in range(60)]                # 100 -> 336
        top = up[-1]
        drop = [top - 10 * (k + 1) for k in range(12)]       # 336 -> 216
        bottom = drop[-1]
        bounce = [bottom + 8 * r for r in range(12)]         # сильный отскок
        closes = up + drop + bounce
        candles = make_candles(closes)
        res_no = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertGreater(res_no["stats"]["total_trades"], 0)
        # С фильтром вход тоже есть, и на баре сигнала RSI(50) >= 40
        res_tf = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           trend_rsi_period=50,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertGreater(res_tf["stats"]["total_trades"], 0)
        rsi50 = app.compute_rsi(closes, 50)
        first_buy = next(t for t in res_tf["trades"] if t["type"] == "BUY")
        idx = [c["time"] for c in candles].index(first_buy["time"])
        sig = idx - 1
        self.assertIsNotNone(rsi50[sig])
        self.assertGreaterEqual(rsi50[sig], 40)

    def test_trend_rsi_filter_parsing_via_dispatch(self):
        closes = self._rsi_downtrend_closes()
        candles = make_candles(closes)
        # volfm=0, чтобы фильтр волатильности не вмешивался
        res, error, status = app._run_strategy_on_candles(
            candles, "AAAUSDT",
            {"strategy": "reversal", "rsiperiod": "14", "oversold": "30",
             "exitrsi": "70", "volfilt": "20", "volfm": "0",
             "risk": "2", "stop": "5", "trendrsi": "50"},
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error)
        # RSI(50) ниже 40 -> вход заблокирован RSI-фильтром
        self.assertEqual(res["stats"]["total_trades"], 0)
        # trendrsi=0 -> тот же ряд даёт входы
        res2, error2, _ = app._run_strategy_on_candles(
            candles, "AAAUSDT",
            {"strategy": "reversal", "rsiperiod": "14", "oversold": "30",
             "exitrsi": "70", "volfilt": "20", "volfm": "0",
             "risk": "2", "stop": "5", "trendrsi": "0"},
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error2)
        self.assertGreater(res2["stats"]["total_trades"], 0)

    def test_compute_adx_shape(self):
        # На длинном ряду ADX и DI дают числа после разогрева
        closes = ([100 + i for i in range(20)] +
                  [120 - 3 * i for i in range(30)] +
                  [30 + i for i in range(20)])
        candles = make_candles(closes)
        adx, plus_di, minus_di = app.compute_adx(candles, 14)
        self.assertEqual(len(adx), len(candles))
        self.assertEqual(len(plus_di), len(candles))
        self.assertEqual(len(minus_di), len(candles))
        # DI начинают считать с бара period, ADX — позже
        self.assertTrue(all(v is None for v in plus_di[:14]))
        self.assertTrue(all(v is None for v in minus_di[:14]))
        self.assertTrue(any(v is not None for v in adx))
        # В падении DI- должен доминировать над DI+ на прогретых участках
        minus_vals = [v for v in minus_di if v is not None]
        plus_vals = [v for v in plus_di if v is not None]
        self.assertTrue(minus_vals and plus_vals)
        self.assertGreater(sum(minus_vals) / len(minus_vals),
                           sum(plus_vals) / len(plus_vals))

    def test_regime_adx_blocks_strong_downtrend(self):
        # Затяжной подъём, затем длительное падение — ADX растёт, DI- > DI+.
        # На баре сигнала разворота RSI фильтр должен запретить вход.
        up = [100 + 3 * i for i in range(60)]                # 100 -> 277
        top = up[-1]
        drop = [top - 4 * (b + 1) for b in range(25)]       # 277 -> 177
        bottom = drop[-1]
        bounce = [bottom + 2 * r for r in range(25)]        # слабый отскок
        closes = up + drop + bounce
        candles = make_candles(closes)
        # без фильтра вход есть
        res_no = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertGreater(res_no["stats"]["total_trades"], 0)
        # на баре сигнала ADX прогрет и DI- > DI+
        adx, pdi, mdi = app.compute_adx(candles, 14)
        first_buy = next(t for t in res_no["trades"] if t["type"] == "BUY")
        idx = [c["time"] for c in candles].index(first_buy["time"])
        sig = idx - 1
        self.assertIsNotNone(adx[sig])
        self.assertIsNotNone(mdi[sig])
        self.assertIsNotNone(pdi[sig])
        self.assertGreater(mdi[sig], pdi[sig])
        # с режимным фильтром ADX (порог 20) тот же сигнал заблокирован
        res_rg = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           regime_mode="adx",
                                           regime_adx_threshold=20,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res_rg["stats"]["total_trades"], 0)

    def test_regime_adx_allows_sideways(self):
        # Боковик: цена осциллирует вокруг уровня 100, с острыми провалами
        # (RSI уходит в перепроданность и разворачивается) — без выраженного
        # тренда ADX низкий, DI чередуются. Режимный фильтр не должен убивать
        # входы (в отличие от даунтренда). volfm=0, чтобы фильтр волатильности
        # не вмешивался: тест изолирует именно режимный фильтр.
        closes = []
        for _ in range(5):
            closes += [100.0] * 8          # плато
            closes += [92.0, 88.0]         # острый провал (RSI << 30)
            closes += [94.0, 97.0, 100.0]  # возврат к базе (разворот RSI вверх)
        candles = make_candles(closes)
        res_no = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           vol_filter_mult=0,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        res_rg = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           vol_filter_mult=0,
                                           regime_mode="adx",
                                           regime_adx_threshold=20,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        # без фильтра боковик даёт сделки, и с ADX-фильтром сделки остаются
        self.assertGreater(res_no["stats"]["total_trades"], 0)
        self.assertGreater(res_rg["stats"]["total_trades"], 0)

    def test_regime_ema_blocks_falling_ema(self):
        # Тот же даунтренд, что и для ADX: EMA200 за lookback падает на баре
        # сигнала -> вход заблокирован. Фильтр по наклону длинной EMA.
        up = [100 + 3 * i for i in range(60)]
        top = up[-1]
        drop = [top - 4 * (b + 1) for b in range(25)]
        bottom = drop[-1]
        bounce = [bottom + 2 * r for r in range(25)]
        closes = up + drop + bounce
        candles = make_candles(closes)
        res_no = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertGreater(res_no["stats"]["total_trades"], 0)
        res_rg = app.run_backtest_reversal(candles, rsi_period=14, oversold=30,
                                           regime_mode="ema",
                                           regime_ema_period=50,
                                           regime_ema_lookback=10,
                                           starting_balance=1000, risk_pct=2,
                                           stop_loss_pct=5, fee_pct=0,
                                           slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res_rg["stats"]["total_trades"], 0)

    def test_regime_filter_parsing_via_dispatch(self):
        up = [100 + 3 * i for i in range(60)]
        top = up[-1]
        drop = [top - 4 * (b + 1) for b in range(25)]
        bottom = drop[-1]
        bounce = [bottom + 2 * r for r in range(25)]
        closes = up + drop + bounce
        candles = make_candles(closes)
        # regime=adx -> вход заблокирован
        res, error, status = app._run_strategy_on_candles(
            candles, "AAAUSDT",
            {"strategy": "reversal", "rsiperiod": "14", "oversold": "30",
             "exitrsi": "70", "volfilt": "20", "volfm": "0",
             "risk": "2", "stop": "5", "regime": "adx",
             "regimeadxp": "14", "regimeadxt": "20"},
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error)
        self.assertEqual(res["stats"]["total_trades"], 0)
        # regime=off -> тот же ряд даёт входы
        res2, error2, _ = app._run_strategy_on_candles(
            candles, "AAAUSDT",
            {"strategy": "reversal", "rsiperiod": "14", "oversold": "30",
             "exitrsi": "70", "volfilt": "20", "volfm": "0",
             "risk": "2", "stop": "5", "regime": "off"},
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error2)
        self.assertGreater(res2["stats"]["total_trades"], 0)


class TestClassicStrategy(unittest.TestCase):
    """Стратегия «Classic» (Мэрфи + Нисон + Швагер)."""

    @staticmethod
    def engulfing_candles(decline_after=0):
        """Восходящий тренд (60 баров) -> медвежий бар -> бычье поглощение,
        затем рост (decline_after=0) или падение на 2/бар (decline_after>0)."""
        closes = [100 + i * 0.5 for i in range(60)]
        candles = []
        t = 1600000000000
        prev_close = closes[0]
        for c in closes:
            candles.append({"time": t, "open": prev_close,
                            "high": max(prev_close, c) + 1,
                            "low": min(prev_close, c) - 1,
                            "close": c, "volume": 1000.0})
            t += 3600000
            prev_close = c
        # медвежий бар
        o = prev_close
        c_bear = prev_close - 4
        candles.append({"time": t, "open": o, "high": o + 1,
                        "low": c_bear - 1, "close": c_bear, "volume": 1000.0})
        t += 3600000
        prev_close = c_bear
        # бычье поглощение: open <= close пред. бара, close >= open пред. бара
        o2 = prev_close
        c2 = o + 5
        candles.append({"time": t, "open": o2, "high": c2 + 1,
                        "low": o2 - 1, "close": c2, "volume": 1000.0})
        t += 3600000
        prev_close = c2
        if decline_after:
            for _ in range(decline_after):
                c3 = prev_close - 2
                candles.append({"time": t, "open": prev_close,
                                "high": prev_close + 1, "low": c3 - 1,
                                "close": c3, "volume": 1000.0})
                t += 3600000
                prev_close = c3
        else:
            for _ in range(10):
                c3 = prev_close + 1
                candles.append({"time": t, "open": prev_close,
                                "high": c3 + 1, "low": prev_close - 1,
                                "close": c3, "volume": 1000.0})
                t += 3600000
                prev_close = c3
        return candles

    def test_enters_on_bullish_engulfing_next_open(self):
        candles = self.engulfing_candles()
        res = app.run_backtest_classic(candles, trend_ema_period=50,
                                       pattern="engulfing", starting_balance=1000,
                                       risk_pct=2, stop_loss_pct=5, fee_pct=0,
                                       slippage_pct=0, interval_ms=3600000)
        buys = [t for t in res["trades"] if t["type"] == "BUY"]
        self.assertTrue(buys, "Classic должен войти после бычьего поглощения в тренде")
        # сигнал на закрытии бара 61 -> вход по open бара 62
        first = buys[0]
        idx = [c["time"] for c in candles].index(first["time"])
        self.assertEqual(idx, 62)
        self.assertEqual(first["price"], candles[62]["open"])

    def test_no_trades_in_downtrend(self):
        # цена всё время ниже EMA50 — трендовый фильтр Мэрфи блокирует входы
        candles = make_candles([100 - i for i in range(80)])
        res = app.run_backtest_classic(candles, trend_ema_period=50,
                                       pattern="any", starting_balance=1000,
                                       fee_pct=0, slippage_pct=0,
                                       interval_ms=3600000)
        self.assertEqual(res["stats"]["total_trades"], 0)
        self.assertEqual(res["stats"]["final_balance"], 1000)

    def test_pullback_filter_blocks_entry(self):
        # откат к EMA5: поглощение закрывается выше EMA5 -> входа нет
        candles = self.engulfing_candles()
        res = app.run_backtest_classic(candles, trend_ema_period=50,
                                       pullback_ema_period=5,
                                       pattern="engulfing", starting_balance=1000,
                                       fee_pct=0, slippage_pct=0,
                                       interval_ms=3600000)
        self.assertEqual(res["stats"]["total_trades"], 0)

    def test_trend_exit_on_close_below_ema(self):
        # после входа цена падает ниже EMA50, но не до стопа -> выход по сигналу
        candles = self.engulfing_candles(decline_after=12)
        res = app.run_backtest_classic(candles, trend_ema_period=50,
                                       pattern="engulfing", starting_balance=1000,
                                       risk_pct=2, stop_loss_pct=20, fee_pct=0,
                                       slippage_pct=0, interval_ms=3600000)
        sells = [t for t in res["trades"] if t["type"].startswith("SELL")]
        self.assertTrue(any(t["reason"] == "signal" for t in sells),
                        "Ожидался выход по сигналу (тренд сломан): %s" % sells)

    def test_pattern_detectors(self):
        def candle(o, c, h, l):
            return {"time": 0, "open": o, "high": h, "low": l,
                    "close": c, "volume": 1000.0}
        # молот: тело 1, нижняя тень 2 (>=2x), верхней почти нет
        hammer = [candle(100, 99, 100, 98), candle(100, 101, 101, 98)]
        self.assertTrue(app.detect_bullish_candlestick(hammer, 1, "hammer"))
        # утренняя звезда: большая чёрная, дожи, белая выше середины первой
        morning = [candle(110, 100, 110, 99),
                   candle(100.5, 100, 101, 99.5),
                   candle(100, 108, 109, 100)]
        self.assertTrue(app.detect_bullish_candlestick(morning, 2, "morning"))
        # обычный бычий бар без паттерна
        plain = [candle(100, 99, 100, 98), candle(100, 101, 101, 100)]
        self.assertFalse(app.detect_bullish_candlestick(plain, 1, "engulfing"))
        self.assertFalse(app.detect_bullish_candlestick(plain, 1, "hammer"))

    def test_dispatch_classic(self):
        candles = self.engulfing_candles()
        res, error, status = app._run_strategy_on_candles(
            candles, "AAAUSDT",
            {"strategy": "classic", "trendema": "50", "pattern": "engulfing",
             "pullback": "0", "risk": "2", "stop": "5", "stopmode": "pct"},
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error)
        self.assertGreater(res["stats"]["total_trades"], 0)

    def test_wf_grid_and_run_strategy(self):
        self.assertIn("classic", app.WF_GRIDS)
        entry = app.WF_GRIDS["classic"][0]
        candles = self.engulfing_candles()
        res = app._run_strategy(candles, "classic", entry, 1000, 0, 0, 3600000)
        self.assertIn("stats", res)
        self.assertIn("final_balance", res["stats"])
        self.assertIn("classic", app.STRATEGIES)


class TestPortfolio(unittest.TestCase):

    def test_merge_equity_curves(self):
        a = [{"time": 1, "equity": 100.0}, {"time": 2, "equity": 110.0},
             {"time": 4, "equity": 120.0}]
        b = [{"time": 2, "equity": 50.0}, {"time": 3, "equity": 60.0}]
        merged = app.merge_equity_curves([a, b])
        times = [p["time"] for p in merged]
        self.assertEqual(times, [1, 2, 3, 4])
        by_time = {p["time"]: p["equity"] for p in merged}
        self.assertEqual(by_time[1], 100.0)   # только a
        self.assertEqual(by_time[2], 160.0)   # 110 + 50
        self.assertEqual(by_time[3], 170.0)   # carry-forward: 110 + 60
        self.assertEqual(by_time[4], 180.0)   # 120 + 60

    def test_merge_equity_curves_empty(self):
        self.assertEqual(app.merge_equity_curves([]), [])
        self.assertEqual(app.merge_equity_curves([[], []]), [])

    def test_portfolio_backtest_aggregates(self):
        closes_a = [100, 98, 96, 94, 92, 90, 88, 86, 100, 110, 120,
                    130, 140, 150, 160, 170]
        closes_b = [200, 195, 190, 185, 180, 175, 170, 165, 160, 210,
                    220, 230, 240, 250, 260, 270]
        candles_a = make_candles(closes_a, start_time=1600000000000)
        candles_b = make_candles(closes_b, start_time=1600000000000)
        args = {"strategy": "sma", "fast": "2", "slow": "5"}
        res, error, status = app.run_portfolio_backtest(
            {"AAAUSDT": candles_a, "BBBUSDT": candles_b}, args,
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error)
        self.assertEqual(status, 200)
        self.assertEqual(len(res["per_symbol"]), 2)
        # стартовый баланс делится поровну, итог = сумма суб-балансов
        s = res["stats"]
        self.assertEqual(s["starting_balance"], 1000)
        self.assertAlmostEqual(
            s["final_balance"],
            res["per_symbol"][0]["stats"]["final_balance"] +
            res["per_symbol"][1]["stats"]["final_balance"], places=1)
        # сделки помечены парой
        self.assertTrue(all("symbol" in t for t in res["trades"]))
        # бенчмарк агрегата посчитан
        self.assertTrue(res["benchmark_curve"])

    def test_portfolio_walkforward(self):
        closes_a = [100 + i for i in range(700)]
        closes_b = [50 + i for i in range(700)]
        candles_a = make_candles(closes_a)
        candles_b = make_candles(closes_b)
        res = app.portfolio_walkforward_optimize(
            [candles_a, candles_b], "sma", train_bars=200, test_bars=50,
            balance=1000, fee_pct=0.1, slippage_pct=0.05, interval_ms=3600000)
        self.assertNotIn("error", res)
        self.assertGreaterEqual(len(res["folds"]), 2)
        for f in res["folds"]:
            self.assertEqual(len(f["oos_per_symbol"]), 2)
            self.assertIn("params", f)
        s = res["summary"]
        self.assertEqual(s["symbols"], 2)
        self.assertGreaterEqual(s["total_oos_trades"], 0)

    def test_portfolio_walkforward_too_few_data(self):
        candles_a = make_candles([100 + i for i in range(60)])
        res = app.portfolio_walkforward_optimize(
            [candles_a], "sma", train_bars=200, test_bars=50,
            balance=1000, fee_pct=0.1, slippage_pct=0.05, interval_ms=3600000)
        self.assertIn("error", res)
        self.assertEqual(res["folds"], [])

    def test_portfolio_montecarlo_on_merged_trades(self):
        # Осциллирующий ряд, чтобы SMA fast=2/slow=5 давал много кроссоверов
        # и, как следствие, достаточно закрытых сделок для Monte Carlo.
        def wave(base, amp, period, n=120):
            return [base + amp * ((i % period) - period / 2) / (period / 2)
                    for i in range(n)]
        closes_a = wave(100, 15, 12)
        closes_b = wave(200, 20, 14)
        candles_a = make_candles(closes_a, start_time=1600000000000)
        candles_b = make_candles(closes_b, start_time=1600000000000)
        args = {"strategy": "sma", "fast": "2", "slow": "5"}
        res, error, status = app.run_portfolio_backtest(
            {"AAAUSDT": candles_a, "BBBUSDT": candles_b}, args,
            balance=1000, fee_pct=0, slippage_pct=0, interval_ms=3600000)
        self.assertIsNone(error)
        closed = [t for t in res["trades"] if "pnl" in t]
        self.assertGreaterEqual(len(closed), 5)
        mc = app.monte_carlo_trades(
            closed, starting_balance=res["stats"]["starting_balance"],
            iterations=100, seed=7)
        self.assertNotIn("error", mc)
        self.assertEqual(mc["trades_count"], len(closed))
        self.assertEqual(mc["iterations"], 100)
        self.assertGreaterEqual(mc["prob_profit_pct"], 0)
        self.assertLessEqual(mc["prob_profit_pct"], 100)
        self.assertEqual(len(mc["histogram"]["labels"]), 25)

    def test_portfolio_montecarlo_too_few_trades(self):
        mc = app.monte_carlo_trades(
            [{"pnl_pct": 1.0}, {"pnl_pct": -0.5}],
            starting_balance=1000, iterations=100)
        self.assertIn("error", mc)


class TestMetricsAndResult(unittest.TestCase):

    def test_buy_hold_benchmark(self):
        closes = [100, 98, 96, 94, 92, 90, 88, 86, 100, 110, 120,
                  130, 140, 150, 160, 170]
        candles = make_candles(closes)
        res = app.run_backtest_sma(candles, fast_period=2, slow_period=5,
                                   starting_balance=1000, fee_pct=0,
                                   slippage_pct=0, interval_ms=3600000)
        bh = res["benchmark_curve"]
        self.assertEqual(bh[-1]["equity"], 1700.0)  # 1000 * 170 / 100
        self.assertEqual(res["stats"]["benchmark_return_pct"], 70.0)
        self.assertEqual(res["stats"]["excess_return_pct"],
                         round(res["stats"]["total_return_pct"] - 70.0, 2))

    def test_metrics_present(self):
        closes = [100, 98, 96, 94, 92, 90, 88, 86, 100, 110, 120,
                  105, 110, 115, 120, 130, 140, 150, 160, 170]
        candles = make_candles(closes)
        res = app.run_backtest_sma(candles, fast_period=2, slow_period=5,
                                   starting_balance=1000, stop_loss_pct=10,
                                   fee_pct=0.1, slippage_pct=0.05,
                                   interval_ms=3600000)
        s = res["stats"]
        for key in ("sharpe_ratio", "sortino_ratio", "calmar_ratio", "cagr_pct",
                    "max_drawdown_duration_bars", "max_drawdown_duration_days",
                    "avg_trade_pct", "expectancy_pct", "avg_win_pct",
                    "avg_loss_pct", "max_consecutive_losses", "avg_holding_bars"):
            self.assertIn(key, s)
        self.assertIsInstance(s["sharpe_ratio"], float)
        self.assertGreaterEqual(s["max_drawdown_duration_bars"], 0)

    def test_flat_no_trades(self):
        # без кроссовера сделок нет, баланс не меняется
        candles = make_candles([100 + i for i in range(30)])
        res = app.run_backtest_sma(candles, fast_period=5, slow_period=10,
                                   starting_balance=1000, fee_pct=0,
                                   slippage_pct=0, interval_ms=3600000)
        self.assertEqual(res["stats"]["total_trades"], 0)
        self.assertEqual(res["stats"]["final_balance"], 1000)


class TestCache(unittest.TestCase):

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self._orig_db = app.DB_PATH
        app.DB_PATH = os.path.join(self.tmp_dir, "test_cache.db")

    def tearDown(self):
        app.DB_PATH = self._orig_db

    def _rows(self, n, start=1600000000000):
        return [[start + i * 3600000, 100 + i, 101 + i, 99 + i, 100.5 + i, 10.0]
                for i in range(n)]

    def test_recent_mode_caches_and_reuses(self):
        rows = self._rows(50)
        with mock.patch.object(app, "fetch_klines_raw", return_value=rows) as m:
            c1 = app.get_klines_cached("BTCUSDT", "1h", 50)
            c2 = app.get_klines_cached("BTCUSDT", "1h", 50)
            self.assertEqual(len(c1), 50)
            self.assertEqual(c1, c2)
            # 1-й вызов: первичная загрузка; 2-й: проверка новых баров (пусто)
            self.assertEqual(m.call_count, 2)

    def test_window_mode(self):
        rows = self._rows(100)
        with mock.patch.object(app, "fetch_klines_raw", return_value=rows) as m:
            c = app.get_klines_cached("ETHUSDT", "1h",
                                      start_time=1600000000000,
                                      end_time=1600000000000 + 99 * 3600000)
            self.assertEqual(len(c), 100)
            self.assertEqual(m.call_count, 1)
            self.assertEqual(c[0]["time"], 1600000000000)
            self.assertEqual(c[-1]["time"], 1600000000000 + 99 * 3600000)

    def test_cache_merges_windows(self):
        rows_a = self._rows(50)
        rows_b = self._rows(50, start=1600000000000 + 50 * 3600000)
        with mock.patch.object(app, "fetch_klines_raw",
                               side_effect=[rows_a, rows_b]) as m:
            c1 = app.get_klines_cached("SOLUSDT", "1h", 50)
            c2 = app.get_klines_cached("SOLUSDT", "1h", 100)
            self.assertEqual(len(c2), 100)
            self.assertEqual(c2[0]["time"], 1600000000000)
            self.assertEqual(c2[-1]["time"], 1600000000000 + 99 * 3600000)
            # строго больше одного обращения к API (два разных окна)
            self.assertGreater(m.call_count, 1)


class TestPaperJournal(unittest.TestCase):
    """Журнал бумажной торговли: хранилище, метрики, MC-коридор, Gate-чеклисты."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self._orig_db = app.DB_PATH
        app.DB_PATH = os.path.join(self.tmp_dir, "test_journal.db")

    def tearDown(self):
        app.DB_PATH = self._orig_db

    def test_add_list_delete(self):
        tid = app.paper_add_trade("2026-07-10", "BTCUSDT", 100.0, 105.0)
        self.assertIsNotNone(tid)
        trades = app.paper_list_trades()
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0]["symbol"], "BTCUSDT")
        self.assertEqual(trades[0]["entry"], 100.0)
        self.assertEqual(trades[0]["exit"], 105.0)
        self.assertTrue(app.paper_delete_trade(tid))
        self.assertEqual(app.paper_list_trades(), [])
        self.assertFalse(app.paper_delete_trade(999999))

    def test_sorted_by_date_and_clear(self):
        app.paper_add_trade("2026-07-10", "BTCUSDT", 100.0, 101.0)
        app.paper_add_trade("2026-07-01", "ETHUSDT", 100.0, 102.0)
        dates = [t["date"] for t in app.paper_list_trades()]
        self.assertEqual(dates, ["2026-07-01", "2026-07-10"])
        app.paper_clear_trades()
        self.assertEqual(app.paper_list_trades(), [])

    def test_metrics_basic(self):
        app.paper_add_trade("2026-07-01", "BTCUSDT", 100.0, 103.0)   # +3%
        app.paper_add_trade("2026-07-02", "ETHUSDT", 100.0, 98.0)    # -2%
        m = app.paper_metrics(app.paper_list_trades(),
                              starting_balance=1000, fee_pct=0)
        self.assertEqual(m["total_trades"], 2)
        self.assertEqual(m["wins"], 1)
        self.assertEqual(m["losses"], 1)
        self.assertAlmostEqual(m["avg_trade_pct"], 0.5, places=2)
        self.assertAlmostEqual(m["final_balance"], 1000 * 1.03 * 0.98, places=2)
        self.assertAlmostEqual(m["total_return_pct"], (1.03 * 0.98 - 1) * 100, places=2)

    def test_metrics_fee_subtracted(self):
        app.paper_add_trade("2026-07-01", "BTCUSDT", 100.0, 103.0)   # +3% raw
        m = app.paper_metrics(app.paper_list_trades(),
                              starting_balance=1000, fee_pct=0.1)
        # комиссия за вход и выход: 3% - 0.2% = 2.8%
        self.assertAlmostEqual(m["avg_trade_pct"], 2.8, places=2)

    def test_metrics_slippage_latency(self):
        app.paper_add_trade("2026-07-01", "BTCUSDT", 100.5, 103.0,
                            signal=100.0, latency=5)
        app.paper_add_trade("2026-07-02", "ETHUSDT", 201.0, 200.0,
                            signal=200.0, latency=120)
        m = app.paper_metrics(app.paper_list_trades(),
                              starting_balance=1000, fee_pct=0)
        # (100.5/100-1)*100 = 0.5%; (201/200-1)*100 = 0.5% -> медиана 0.5
        self.assertAlmostEqual(m["slippage_median_pct"], 0.5, places=3)
        self.assertAlmostEqual(m["latency_median_s"], 62.5, places=1)

    def test_metrics_weekly(self):
        app.paper_add_trade("2026-07-01", "BTCUSDT", 100.0, 102.0)  # неделя 1: +2%
        app.paper_add_trade("2026-07-02", "ETHUSDT", 100.0, 99.0)   # неделя 1: -1%
        app.paper_add_trade("2026-07-10", "SOLUSDT", 100.0, 103.0)  # неделя 2: +3%
        m = app.paper_metrics(app.paper_list_trades(),
                              starting_balance=1000, fee_pct=0)
        self.assertEqual(m["total_weeks"], 2)
        self.assertEqual(m["profitable_weeks"], 2)  # 1.02*0.99 > 1 и 1.03 > 1
        self.assertAlmostEqual(m["worst_week_pct"],
                               (1.02 * 0.99 - 1) * 100, places=2)

    def test_metrics_empty(self):
        m = app.paper_metrics([], starting_balance=1000)
        self.assertIn("error", m)

    def test_metrics_bad_price(self):
        app.paper_add_trade("2026-07-01", "BTCUSDT", 0, 100)
        m = app.paper_metrics(app.paper_list_trades(), starting_balance=1000)
        self.assertIn("error", m)

    def test_corridor_shape(self):
        pnl = [1.0, -1.0, 2.0, -0.5, 1.5, 0.5, -2.0, 3.0, 1.0, -1.0]
        c = app.monte_carlo_corridor(pnl, starting_balance=1000, iterations=200)
        self.assertIsNotNone(c)
        self.assertEqual(len(c["5"]), 10)
        self.assertEqual(len(c["95"]), 10)
        # p5 <= медиана <= p95 на последней сделке
        self.assertLessEqual(c["5"][-1], c["50"][-1])
        self.assertLessEqual(c["50"][-1], c["95"][-1])

    def test_corridor_too_few_trades(self):
        self.assertIsNone(app.monte_carlo_corridor([1.0, -1.0, 1.0, 1.0]))

    def test_gates_early_verdict(self):
        app.paper_add_trade("2026-07-01", "BTCUSDT", 100.0, 103.0)
        m = app.paper_metrics(app.paper_list_trades(), starting_balance=1000,
                              fee_pct=0)
        gates = app.paper_gate_checklist(m, None, m["total_trades"],
                                         False, [], False, False)
        self.assertIn("РАНО", gates["verdict"])
        self.assertFalse(gates["gate2_passed"])

    def test_gates_stop_on_losses(self):
        for i in range(45):
            app.paper_add_trade("2026-07-%02d" % (i % 28 + 1), "BTCUSDT",
                                100.0, 98.0)  # -2% каждый
        m = app.paper_metrics(app.paper_list_trades(), starting_balance=1000,
                              fee_pct=0)
        gates = app.paper_gate_checklist(m, None, m["total_trades"],
                                         True, [10.0], True, True)
        self.assertIn("СТОП", gates["verdict"])

    def test_gates_passed_with_good_trades(self):
        # 45 сделок по +0.5%: средняя +0.5% >= +0.20, win rate 100%,
        # PF высокий, просадки нет
        for i in range(45):
            app.paper_add_trade("2026-07-%02d" % (i % 28 + 1), "BTCUSDT",
                                100.0, 100.5, signal=100.0, latency=10)
        m = app.paper_metrics(app.paper_list_trades(), starting_balance=1000,
                              fee_pct=0)
        pnl = m["pnl_pcts"]
        corr = app.monte_carlo_corridor(pnl, starting_balance=1000, iterations=200)
        self.assertIsNotNone(corr)
        gates = app.paper_gate_checklist(m, corr, m["total_trades"],
                                         False, [100.0, 100.0], True, True)
        self.assertTrue(gates["gate2_passed"])
        self.assertIn("ПРОЙДЕНО", gates["verdict"])


class TestAuthAndKeys(unittest.TestCase):
    """Авторизация дашборда и хранение API-ключей Binance."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self._orig_db = app.DB_PATH
        app.DB_PATH = os.path.join(self.tmp_dir, "test_auth.db")
        self.client = app.app.test_client()

    def tearDown(self):
        app.DB_PATH = self._orig_db

    # --- хранение ключей (функции) ---
    def test_save_get_delete_keys(self):
        app.save_api_keys("KEY123", "SECRET456")
        keys = app.get_saved_api_keys()
        self.assertEqual(keys["api_key"], "KEY123")
        self.assertEqual(keys["api_secret"], "SECRET456")
        app.delete_saved_api_keys()
        keys = app.get_saved_api_keys()
        self.assertEqual(keys["api_key"], "")
        self.assertEqual(keys["api_secret"], "")

    def test_mask_key(self):
        self.assertEqual(app.mask_key(""), "")
        self.assertEqual(app.mask_key("abcdefghij"), "ab***")
        self.assertEqual(app.mask_key("1234567890abc"), "123456***0abc")

    # --- пароль ---
    def test_set_and_verify_password(self):
        app.set_dashboard_password("мой-пароль")
        self.assertTrue(app.is_auth_configured())
        self.assertTrue(app.verify_dashboard_password("мой-пароль"))
        self.assertFalse(app.verify_dashboard_password("неверный"))
        h = app.get_dashboard_password_hash()
        self.assertEqual(len(h), 64)  # sha256 hex
        self.assertTrue(all(ch in "0123456789abcdef" for ch in h))

    def test_env_password_priority(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "env-secret"}):
            self.assertTrue(app.verify_dashboard_password("env-secret"))
            self.assertFalse(app.verify_dashboard_password("env-secret2"))

    def test_not_configured_when_no_password(self):
        self.assertFalse(app.is_auth_configured())

    # --- HTTP: логин и защита роутов ---
    def test_protected_api_requires_login(self):
        r = self.client.get("/api/keys")
        self.assertEqual(r.status_code, 401)
        r = self.client.get("/api/backtest?symbol=BTCUSDT&strategy=sma&limit=100")
        self.assertEqual(r.status_code, 401)

    def test_login_wrong_and_right_password(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            r = self.client.post("/api/login", json={"password": "wrong"})
            self.assertEqual(r.status_code, 401)
            r = self.client.post("/api/login", json={"password": "secret"})
            self.assertEqual(r.status_code, 200)
            self.assertTrue(r.json["ok"])

    def test_auth_status(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            r = self.client.get("/api/auth_status")
            self.assertFalse(r.json["authed"])
            self.client.post("/api/login", json={"password": "secret"})
            r = self.client.get("/api/auth_status")
            self.assertTrue(r.json["authed"])

    def test_keys_crud_via_api(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            self.client.post("/api/login", json={"password": "secret"})
            # сохранить
            r = self.client.post("/api/keys", json={"api_key": "AAA111BBB222",
                                                     "api_secret": "SSS999"})
            self.assertEqual(r.status_code, 200)
            self.assertTrue(r.json["ok"])
            self.assertIn("AAA111***B222", r.json["api_key"])
            # прочитать (маска, секрет не возвращается)
            r = self.client.get("/api/keys")
            self.assertTrue(r.json["api_key_set"])
            self.assertTrue(r.json["api_secret_set"])
            self.assertNotIn("SSS999", r.get_data(as_text=True))
            # удалить
            r = self.client.delete("/api/keys")
            self.assertEqual(r.status_code, 200)
            r = self.client.get("/api/keys")
            self.assertFalse(r.json["api_key_set"])

    def test_keys_save_requires_both_fields(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            self.client.post("/api/login", json={"password": "secret"})
            r = self.client.post("/api/keys", json={"api_key": "only"})
            self.assertEqual(r.status_code, 400)

    # --- Telegram-настройки ---
    def test_save_get_delete_telegram_settings(self):
        app.save_telegram_settings("123:ABC", "-100777",
                                   "https://hook/x")
        s = app.get_saved_telegram_settings()
        self.assertEqual(s["token"], "123:ABC")
        self.assertEqual(s["chat_id"], "-100777")
        self.assertEqual(s["webhook_url"], "https://hook/x")
        app.delete_saved_telegram_settings()
        s = app.get_saved_telegram_settings()
        self.assertEqual(s["token"], "")
        self.assertEqual(s["chat_id"], "")
        self.assertEqual(s["webhook_url"], "")

    def test_telegram_crud_via_api(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            self.client.post("/api/login", json={"password": "secret"})
            # сохранить
            r = self.client.post("/api/telegram",
                                 json={"token": "123456:ABC-DEF",
                                       "chat_id": "-100777"})
            self.assertEqual(r.status_code, 200)
            self.assertTrue(r.json["ok"])
            self.assertIn("123456***-DEF", r.json["token_mask"])
            # прочитать (маска, полный токен не возвращается)
            r = self.client.get("/api/telegram")
            self.assertTrue(r.json["token_set"])
            self.assertEqual(r.json["chat_id"], "-100777")
            self.assertNotIn("123456:ABC-DEF", r.get_data(as_text=True))
            # удалить
            r = self.client.delete("/api/telegram")
            self.assertEqual(r.status_code, 200)
            r = self.client.get("/api/telegram")
            self.assertFalse(r.json["token_set"])

    def test_telegram_save_requires_both_fields(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            self.client.post("/api/login", json={"password": "secret"})
            r = self.client.post("/api/telegram", json={"token": "only"})
            self.assertEqual(r.status_code, 400)

    def test_telegram_test_uses_saved_settings(self):
        app.save_telegram_settings("123:ABC", "-100777")
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}), \
                mock.patch("app.requests.post") as mock_post:
            resp = mock.Mock()
            resp.status_code = 200
            resp.json.return_value = {"ok": True}
            mock_post.return_value = resp
            self.client.post("/api/login", json={"password": "secret"})
            # пустые поля -> берутся сохранённые
            r = self.client.post("/api/telegram_test", json={})
            self.assertEqual(r.status_code, 200)
            self.assertTrue(r.json["ok"])
            # URL содержит сохранённый токен
            self.assertIn("/bot123:ABC/sendMessage",
                          mock_post.call_args[0][0])

    def test_telegram_test_returns_error_on_failure(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}), \
                mock.patch("app.requests.post",
                           side_effect=Exception("нет сети")):
            self.client.post("/api/login", json={"password": "secret"})
            r = self.client.post("/api/telegram_test",
                                 json={"token": "123:ABC",
                                       "chat_id": "42"})
            self.assertEqual(r.status_code, 400)
            self.assertIn("error", r.json)

    def test_telegram_endpoints_require_auth(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            self.assertEqual(self.client.get("/api/telegram").status_code, 401)
            r = self.client.post("/api/telegram", json={})
            self.assertEqual(r.status_code, 401)
            r = self.client.delete("/api/telegram")
            self.assertEqual(r.status_code, 401)
            r = self.client.post("/api/telegram_test", json={})
            self.assertEqual(r.status_code, 401)

    def test_first_run_typed_password_sets_it_and_logs_in(self):
        # без DASH_PASSWORD и без сохранённого пароля: введённый пароль
        # становится паролем дашборда и сразу логинит
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": ""}):
            r = self.client.post("/api/login", json={"password": "мой-пароль"})
            self.assertEqual(r.status_code, 200)
            self.assertTrue(r.json["ok"])
            self.assertTrue(app.verify_dashboard_password("мой-пароль"))

    def test_first_run_empty_password_generates_one(self):
        # без пароля: сервер генерирует и возвращает его один раз
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": ""}):
            r = self.client.post("/api/login", json={"password": ""})
            self.assertEqual(r.status_code, 200)
            gen = r.json.get("generated_password")
            self.assertTrue(gen)
            self.assertTrue(app.verify_dashboard_password(gen))

    def test_main_page_served_without_login(self):
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("login-overlay", r.get_data(as_text=True))

    def test_logout(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            self.client.post("/api/login", json={"password": "secret"})
            r = self.client.post("/api/logout")
            self.assertEqual(r.status_code, 200)
            r = self.client.get("/api/keys")
            self.assertEqual(r.status_code, 401)

    # --- журнал безопасности (audit) ---
    def test_audit_log_and_list(self):
        app.audit_log("login", "успешный вход", "127.0.0.1")
        app.audit_log("login_failed", "неверный пароль", "10.0.0.1")
        events = app.audit_list()
        self.assertGreaterEqual(len(events), 2)
        self.assertEqual(events[0]["event"], "login_failed")  # свежие сверху
        self.assertEqual(events[0]["ip"], "10.0.0.1")
        self.assertTrue(events[0]["ts"])

    def test_audit_events_on_login_and_keys(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            # неудачный вход фиксируется
            self.client.post("/api/login", json={"password": "wrong"})
            events = app.audit_list(limit=20)
            self.assertEqual(events[0]["event"], "login_failed")
            # успешный вход
            self.client.post("/api/login", json={"password": "secret"})
            events = app.audit_list(limit=20)
            self.assertEqual(events[0]["event"], "login")
            # сохранение и удаление ключей
            self.client.post("/api/keys", json={"api_key": "AAA111BBB222",
                                                 "api_secret": "SSS999"})
            events = app.audit_list(limit=20)
            self.assertEqual(events[0]["event"], "keys_saved")
            self.client.delete("/api/keys")
            events = app.audit_list(limit=20)
            self.assertEqual(events[0]["event"], "keys_deleted")

    def test_audit_api_protected(self):
        r = self.client.get("/api/audit")
        self.assertEqual(r.status_code, 401)
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            self.client.post("/api/login", json={"password": "secret"})
            r = self.client.get("/api/audit")
            self.assertEqual(r.status_code, 200)
            self.assertIn("events", r.json)

    def test_audit_clear(self):
        app.audit_log("login", "x", "1.1.1.1")
        self.assertGreaterEqual(len(app.audit_list()), 1)
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            self.client.post("/api/login", json={"password": "secret"})
            r = self.client.post("/api/audit_clear")
            self.assertEqual(r.status_code, 200)
            # после очистки остаётся только запись о самой очистке
            events = app.audit_list()
            self.assertEqual(events[0]["event"], "audit_cleared")
            self.assertLessEqual(len(events), 2)

    # --- защита от перебора пароля ---
    def test_recent_failed_logins_counts(self):
        app.audit_log("login_failed", "x", "1.2.3.4")
        app.audit_log("login_failed", "x", "1.2.3.4")
        self.assertEqual(app.recent_failed_logins("1.2.3.4"), 2)
        self.assertEqual(app.recent_failed_logins("9.9.9.9"), 0)

    def test_recent_failed_logins_ignores_old_events(self):
        # событие старше окна блокировки не считается
        import sqlite3 as _sq
        conn = _sq.connect(app.DB_PATH)
        try:
            app._ensure_audit_schema(conn)
            conn.execute("INSERT INTO audit (ts, event, ip) VALUES (?,?,?)",
                         ("2000-01-01 00:00:00", "login_failed", "1.2.3.4"))
            conn.commit()
        finally:
            conn.close()
        self.assertEqual(app.recent_failed_logins("1.2.3.4"), 0)

    def test_login_blocked_after_max_attempts(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            # первые 5 неудачных попыток — 401
            for _ in range(app.MAX_LOGIN_ATTEMPTS):
                r = self.client.post("/api/login", json={"password": "wrong"})
                self.assertEqual(r.status_code, 401)
            # 6-я попытка — даже с правильным паролем 429 (блокировка)
            r = self.client.post("/api/login", json={"password": "secret"})
            self.assertEqual(r.status_code, 429)
            self.assertIn("попыт", r.json["error"].lower())

    def test_login_blocked_only_same_ip(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            for _ in range(app.MAX_LOGIN_ATTEMPTS + 1):
                r = self.client.post(
                    "/api/login", json={"password": "wrong"},
                    headers={"X-Forwarded-For": "5.5.5.5"})
            # чужой IP не заблокирован — логинится нормально
            r = self.client.post(
                "/api/login", json={"password": "secret"},
                headers={"X-Forwarded-For": "6.6.6.6"})
            self.assertEqual(r.status_code, 200)
            self.assertTrue(r.json["ok"])

    def test_successful_login_clears_failed_counter(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            # 3 неудачные попытки, потом успешный вход
            for _ in range(3):
                self.client.post("/api/login", json={"password": "wrong"})
            r = self.client.post("/api/login", json={"password": "secret"})
            self.assertEqual(r.status_code, 200)
            # счётчик сброшен — снова можно ошибаться 5 раз
            for _ in range(app.MAX_LOGIN_ATTEMPTS):
                r = self.client.post("/api/login", json={"password": "wrong"})
                self.assertEqual(r.status_code, 401)
            r = self.client.post("/api/login", json={"password": "secret"})
            self.assertEqual(r.status_code, 429)


class TestAgentAssistant(unittest.TestCase):
    """AI Ассистент: чат-команды, циклы агента, конфликты позиций, toggle/goal."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self._orig_db = app.DB_PATH
        app.DB_PATH = os.path.join(self.tmp_dir, "test_ai.db")
        self.client = app.app.test_client()
        os.environ["DASH_PASSWORD"] = "test1234"
        self.client.post("/api/login", json={"password": "test1234"})

    def tearDown(self):
        app.DB_PATH = self._orig_db
        os.environ.pop("DASH_PASSWORD", None)

    # --- Чат ---

    def test_chat_help_and_unknown(self):
        self.assertIn("торговый ассистент", app.assistant_respond("помощь"))
        self.assertIn("не понял", app.assistant_respond("какой-то бред"))

    def test_chat_status_reports_slots(self):
        app.watchlist_add("BTCUSDT", "1h", "sma", {"fast": "5", "slow": "20"})
        closes = [100 + i for i in range(40)]
        with mock.patch("app.get_klines_cached",
                        return_value=make_candles(closes)):
            out = app.assistant_respond("статус агента")
        self.assertIn("Статус агента", out)
        self.assertIn("BTCUSDT", out)
        self.assertIn("stopped", out)

    def test_chat_balance_empty_journal(self):
        out = app.assistant_respond("покажи баланс")
        self.assertIn("Журнал бумаги пуст", out)

    def test_chat_create_slot(self):
        out = app.assistant_respond("создай BTC тренд-стратегию")
        self.assertIn("Добавил слот", out)
        slots = app.watchlist_list()
        self.assertEqual(len(slots), 1)
        self.assertEqual(slots[0]["symbol"], "BTCUSDT")
        self.assertEqual(slots[0]["strategy"], "sma")

    def test_chat_create_detects_strategy_and_symbol(self):
        out = app.assistant_respond("создай ETH reversal стратегию")
        self.assertIn("Добавил слот", out)
        slot = app.watchlist_list()[0]
        self.assertEqual(slot["symbol"], "ETHUSDT")
        self.assertEqual(slot["strategy"], "reversal")

    def test_chat_conflicts_none(self):
        out = app.assistant_respond("конфликты")
        self.assertIn("Конфликтов позиций нет", out)

    # --- Циклы агента ---

    def test_cycle_requires_running_slots(self):
        app.watchlist_add("BTCUSDT", "1h", "sma", {"fast": "5", "slow": "20"})
        res = app.run_agent_cycle()
        self.assertIn("error", res)
        self.assertIn("Нет запущенных", res["error"])

    def test_cycle_runs_and_logs(self):
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma",
                                    {"fast": "5", "slow": "20"})
        app.agent_set_running(slot_id, True)
        # walkforward_optimize требует минимум train(400)+2*test(100)=600 баров
        closes = ([100 + (i % 4) for i in range(320)]
                  + [120 + i for i in range(160)]
                  + [180 - i for i in range(160)])
        candles = make_candles(closes)
        with mock.patch("app.get_klines_cached", return_value=candles):
            res = app.run_agent_cycle()
        self.assertNotIn("error", res)
        self.assertEqual(res["cycle_num"], 1)
        self.assertIn("Cycle #1", res["summary"])
        self.assertEqual(res["details"][0]["symbol"], "BTCUSDT")
        self.assertEqual(res["details"][0]["status"], "ok")
        # изменения параметров: ключ changes существует, и лучшие параметры
        # WF должны быть применены обратно в слот
        self.assertIn("changes", res["details"][0])
        slot = app.watchlist_list()[0]
        self.assertIn("fast", slot["params"])
        self.assertIn("slow", slot["params"])
        cyc = app.agent_recent_cycles(5)
        self.assertEqual(len(cyc), 1)
        self.assertEqual(cyc[0]["cycle_num"], 1)
        # повторный цикл увеличивает номер
        with mock.patch("app.get_klines_cached", return_value=candles):
            res2 = app.run_agent_cycle()
        self.assertEqual(res2["cycle_num"], 2)

    def test_cycle_skips_fetch_error(self):
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma",
                                    {"fast": "5", "slow": "20"})
        app.agent_set_running(slot_id, True)
        with mock.patch("app.get_klines_cached",
                        side_effect=Exception("нет сети")):
            res = app.run_agent_cycle()
        self.assertEqual(res["details"][0]["status"], "error")
        self.assertIn("нет сети", res["details"][0]["note"])

    # --- Toggle / цель ---

    def test_agent_toggle_and_goal(self):
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma",
                                    {"fast": "5", "slow": "20"})
        self.assertFalse(app.agent_is_running(slot_id))
        app.agent_set_running(slot_id, True)
        self.assertTrue(app.agent_is_running(slot_id))
        app.agent_set_profit_target(slot_id, 5.0)
        self.assertEqual(app.agent_profit_target(slot_id), 5.0)

    def test_api_toggle_route(self):
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma",
                                    {"fast": "5", "slow": "20"})
        r = self.client.post("/api/agent_toggle",
                             json={"slot_id": slot_id, "running": True})
        self.assertEqual(r.status_code, 200)
        self.assertTrue(app.agent_is_running(slot_id))

    def test_api_assistant_route(self):
        r = self.client.post("/api/assistant", json={"message": "статус"})
        self.assertEqual(r.status_code, 200)
        self.assertIn("reply", r.json)

    def test_api_agent_cycle_route_no_running(self):
        app.watchlist_add("BTCUSDT", "1h", "sma", {"fast": "5", "slow": "20"})
        r = self.client.post("/api/agent_cycle", json={})
        self.assertEqual(r.status_code, 400)
        self.assertIn("Нет запущенных", r.json["error"])

    # --- Конфликты ---

    def test_detect_conflicts_two_open_on_same_symbol(self):
        st1 = {"symbol": "BTCUSDT", "in_position": True,
               "strategy": "sma", "id": 1}
        st2 = {"symbol": "BTCUSDT", "in_position": True,
               "strategy": "reversal", "id": 2}
        st3 = {"symbol": "ETHUSDT", "in_position": True,
               "strategy": "sma", "id": 3}
        conflicts = app.detect_position_conflicts([st1, st2, st3])
        self.assertEqual(len(conflicts), 1)
        self.assertEqual(conflicts[0]["symbol"], "BTCUSDT")
        self.assertIn("Конфликт позиций", conflicts[0]["text"])

    def test_detect_conflicts_ignores_closed_and_errors(self):
        st1 = {"symbol": "BTCUSDT", "in_position": False,
               "strategy": "sma", "id": 1}
        st2 = {"symbol": "BTCUSDT", "in_position": True,
               "strategy": "reversal", "id": 2, "error": "нет данных"}
        self.assertEqual(app.detect_position_conflicts([st1, st2]), [])

    def test_grid_to_ui_mapping_keeps_semantics(self):
        """Маппинг WF-сетки в ключи слота не должен путать семантику:
        volfm (множитель) остаётся volfm, а не превращается в volfilt (период)."""
        m = app.GRID_TO_UI_KEYS["reversal"]
        # rsi в сетке -> rsiperiod в слоте
        self.assertEqual(m["rsi"], "rsiperiod")
        # volfm в сетке — множитель ATR, в слоте тоже volfm (identity,
        # не маппится в период volfilt)
        self.assertNotIn("volfm", m)
        # все ключи маппинга есть в слоте reversal (AGENT_DEFAULT_PARAMS)
        defaults = app.AGENT_DEFAULT_PARAMS["reversal"]
        for grid_key, ui_key in m.items():
            self.assertIn(ui_key, defaults)
        # chaos: mouth (ширина пасти) -> mouthfilt — то же поле
        self.assertEqual(app.GRID_TO_UI_KEYS["chaos"]["mouth"], "mouthfilt")
        self.assertIn("mouthfilt", app.AGENT_DEFAULT_PARAMS["chaos"])
        # classic: ema/pat/pull -> trendema/pattern/pullback
        self.assertEqual(app.GRID_TO_UI_KEYS["classic"]["ema"], "trendema")
        self.assertEqual(app.GRID_TO_UI_KEYS["classic"]["pat"], "pattern")
        self.assertEqual(app.GRID_TO_UI_KEYS["classic"]["pull"], "pullback")

    def test_api_agent_state_shape(self):
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma",
                                    {"fast": "5", "slow": "20"})
        app.agent_set_running(slot_id, True)
        closes = [100 + i for i in range(80)] + [170 - i for i in range(40)]
        with mock.patch("app.get_klines_cached", return_value=make_candles(closes)):
            r = self.client.get("/api/agent_state")
        self.assertEqual(r.status_code, 200)
        d = r.json
        self.assertIn("cards", d)
        self.assertIn("conflicts", d)
        self.assertIn("cycles", d)
        self.assertEqual(d["cards"][0]["running"], True)
        self.assertEqual(d["summary"]["total_slots"], 1)


class TestTicker(unittest.TestCase):
    """Живая лента тикеров: кэш, роут, fallback при ошибке сети."""

    def setUp(self):
        self.client = app.app.test_client()
        # Сбрасываем кэш, чтобы тесты не зависели от предыдущих вызовов
        app._TICKER_CACHE["data"] = None
        app._TICKER_CACHE["ts"] = 0.0

    def _fake_rows(self):
        return [{"symbol": "BTCUSDT", "lastPrice": "60000.5",
                 "priceChangePercent": "2.35"},
                {"symbol": "DOGEUSDT", "lastPrice": "0.1203",
                 "priceChangePercent": "-1.1"}]

    def test_snapshot_parses_and_caches(self):
        with mock.patch("app.requests.get") as mget:
            mget.return_value.status_code = 200
            mget.return_value.json.return_value = self._fake_rows()
            data = app.get_ticker_snapshot(max_age=60)
        self.assertEqual(len(data), 2)
        self.assertEqual(data[0]["symbol"], "BTCUSDT")
        self.assertAlmostEqual(data[0]["price"], 60000.5)
        self.assertAlmostEqual(data[0]["change_pct"], 2.35)
        # Второй вызов в пределах max_age не должен дёргать сеть
        with mock.patch("app.requests.get", side_effect=AssertionError("сеть не трогаем")):
            again = app.get_ticker_snapshot(max_age=60)
        self.assertEqual(again, data)

    def test_snapshot_fallback_on_error(self):
        app._TICKER_CACHE["data"] = None
        with mock.patch("app.requests.get", side_effect=Exception("нет сети")):
            data = app.get_ticker_snapshot()
        self.assertEqual(data, [])

    def test_snapshot_returns_last_cache_after_failure(self):
        with mock.patch("app.requests.get") as mget:
            mget.return_value.status_code = 200
            mget.return_value.json.return_value = self._fake_rows()
            app.get_ticker_snapshot(max_age=60)
        # Делаем кэш просроченным: следующий вызов пойдёт в сеть, упадёт
        # и должен вернуть последний успешный кэш (реальный путь fallback).
        app._TICKER_CACHE["ts"] = 0.0
        with mock.patch("app.requests.get", side_effect=Exception("нет сети")):
            data = app.get_ticker_snapshot(max_age=60)
        self.assertEqual(len(data), 2)

    def test_api_ticker_public_and_shape(self):
        with mock.patch("app.requests.get") as mget:
            mget.return_value.status_code = 200
            mget.return_value.json.return_value = self._fake_rows()
            resp = self.client.get("/api/ticker")
        self.assertEqual(resp.status_code, 200)  # публичный — без авторизации
        d = resp.get_json()
        self.assertTrue(d["ok"])
        self.assertEqual(len(d["data"]), 2)
        self.assertIn("price", d["data"][0])


class TestCommandCenter(unittest.TestCase):
    """Командный центр: watchlist (слоты), пересчёт статуса, журнал сигналов."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self._orig_db = app.DB_PATH
        app.DB_PATH = os.path.join(self.tmp_dir, "test_cc.db")
        self.client = app.app.test_client()

    def tearDown(self):
        app.DB_PATH = self._orig_db

    def test_watchlist_add_list_remove(self):
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma", {"fast": "5", "slow": "20"})
        self.assertIsNotNone(slot_id)
        slots = app.watchlist_list()
        self.assertEqual(len(slots), 1)
        self.assertEqual(slots[0]["symbol"], "BTCUSDT")
        self.assertEqual(slots[0]["params"]["fast"], "5")
        self.assertTrue(app.watchlist_remove(slot_id))
        self.assertEqual(len(app.watchlist_list()), 0)

    def test_watchlist_remove_unknown_id_returns_false(self):
        self.assertFalse(app.watchlist_remove(9999))

    def test_compute_slot_status_reports_position_and_logs_signal(self):
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma", {"fast": "2", "slow": "5"})
        closes = [100, 98, 96, 94, 92, 90, 88, 86, 100, 110, 120, 130, 140]
        candles = make_candles(closes)
        slot = app.watchlist_list()[0]
        with mock.patch("app.get_klines_cached", return_value=candles):
            status = app.compute_slot_status(slot)
        self.assertEqual(status["symbol"], "BTCUSDT")
        self.assertIn("in_position", status)
        self.assertNotIn("error", status)
        # Сделки (если были) должны были записаться в журнал сигналов
        log = app.recent_signal_log()
        self.assertEqual(len(log), status["total_trades"])

    def test_compute_slot_status_does_not_duplicate_log_entries(self):
        """Повторный пересчёт на тех же данных не должен дублировать уже
        залогированные сделки в журнале сигналов."""
        app.watchlist_add("BTCUSDT", "1h", "sma", {"fast": "2", "slow": "5"})
        closes = [100, 98, 96, 94, 92, 90, 88, 86, 100, 110, 120, 130, 140]
        candles = make_candles(closes)
        with mock.patch("app.get_klines_cached", return_value=candles):
            slot = app.watchlist_list()[0]
            app.compute_slot_status(slot)
            log_after_first = app.recent_signal_log()
            # Повторный вызов с обновлённым слотом (свежий last_logged_time)
            slot_refreshed = app.watchlist_list()[0]
            app.compute_slot_status(slot_refreshed)
            log_after_second = app.recent_signal_log()
        self.assertEqual(len(log_after_first), len(log_after_second),
                         "Повторный пересчёт не должен дублировать записи журнала")

    def test_compute_slot_status_handles_fetch_error_gracefully(self):
        app.watchlist_add("BADCOIN", "1h", "sma", {})
        slot = app.watchlist_list()[0]
        with mock.patch("app.get_klines_cached", side_effect=Exception("нет сети")):
            status = app.compute_slot_status(slot)
        self.assertIn("error", status)
        self.assertEqual(status["symbol"], "BADCOIN")

    def test_api_watchlist_routes_protected(self):
        # Роуты командного центра должны требовать авторизацию
        r = self.client.get("/api/command_center")
        self.assertEqual(r.status_code, 401)
        r = self.client.get("/api/watchlist")
        self.assertEqual(r.status_code, 401)
        r = self.client.post("/api/watchlist_add", json={"symbol": "BTCUSDT"})
        self.assertEqual(r.status_code, 401)

    def test_api_watchlist_add_rejects_bad_interval(self):
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            r = self.client.post("/api/login", json={"password": "secret"})
            self.assertEqual(r.status_code, 200)
            r = self.client.post("/api/watchlist_add",
                                 json={"symbol": "BTCUSDT", "interval": "zzz",
                                       "strategy": "sma", "params": {}})
            self.assertEqual(r.status_code, 400)
            self.assertIn("таймфрейм", r.json["error"].lower())
            # слот не создан
            self.assertEqual(len(app.watchlist_list()), 0)

    def test_api_watchlist_add_stores_backtest_params(self):
        """Параметры, отправленные как в бэктесте (Reversal с trendrsi=50),
        сохраняются в слоте и используются при пересчёте статуса — командный
        центр следит за проверенной конфигурацией, а не за дефолтами."""
        params = {"rsiperiod": "14", "oversold": "30", "exitrsi": "70",
                  "volfilt": "20", "volfm": "0", "trendema": "0",
                  "trendrsi": "50", "risk": "2", "stop": "3"}
        with mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"}):
            r = self.client.post("/api/login", json={"password": "secret"})
            self.assertEqual(r.status_code, 200)
            r = self.client.post("/api/watchlist_add",
                                 json={"symbol": "BTCUSDT", "interval": "1h",
                                       "strategy": "reversal", "balance": 1000,
                                       "fee_pct": 0.1, "slippage_pct": 0.05,
                                       "params": params})
            self.assertEqual(r.status_code, 200)
            slot = app.watchlist_list()[0]
            self.assertEqual(slot["params"]["trendrsi"], "50")
            self.assertEqual(slot["fee_pct"], 0.1)
            self.assertEqual(slot["slippage_pct"], 0.05)
            # пересчёт статуса использует сохранённые параметры (свечи — синтетика,
            # чтобы тест оставался без сети)
            closes = [100 + i for i in range(60)]
            candles = make_candles(closes)
            with mock.patch("app.get_klines_cached", return_value=candles):
                r = self.client.get("/api/command_center")
            self.assertEqual(r.status_code, 200)
            d = r.json
            self.assertEqual(d["summary"]["total_slots"], 1)
            st = d["slots"][0]
            self.assertEqual(st["symbol"], "BTCUSDT")
            self.assertIn("total_trades", st)
            self.assertIn("stats", st)
            # параметры возвращаются в статусе слота — карточка показывает их,
            # а не «по умолчанию»
            self.assertIn("params", st)
            self.assertEqual(st["params"]["trendrsi"], "50")


class TestPausePresets(unittest.TestCase):
    """Пульт (глобальная пауза) и пресеты стратегий."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self._orig_db = app.DB_PATH
        app.DB_PATH = os.path.join(self.tmp_dir, "test_pp.db")
        self.client = app.app.test_client()
        os.environ["DASH_PASSWORD"] = "test1234"
        self.client.post("/api/login", json={"password": "test1234"})

    def tearDown(self):
        app.DB_PATH = self._orig_db
        os.environ.pop("DASH_PASSWORD", None)

    # --- Пульт ---

    def test_pause_default_off(self):
        self.assertFalse(app.global_pause_status())

    def test_pause_set_and_clear(self):
        app.set_global_pause(True)
        self.assertTrue(app.global_pause_status())
        app.set_global_pause(False)
        self.assertFalse(app.global_pause_status())

    def test_pause_api_get_and_post(self):
        r = self.client.get("/api/global_pause")
        self.assertEqual(r.status_code, 200)
        self.assertFalse(r.json["paused"])
        r = self.client.post("/api/global_pause", json={"paused": True})
        self.assertEqual(r.status_code, 200)
        self.assertTrue(app.global_pause_status())

    def test_cycle_blocked_when_paused(self):
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma",
                                    {"fast": "5", "slow": "20"})
        app.agent_set_running(slot_id, True)
        app.set_global_pause(True)
        res = app.run_agent_cycle()
        self.assertIn("error", res)
        self.assertIn("паузе", res["error"])

    def test_pause_logged_to_audit(self):
        app.set_global_pause(True)
        events = [e["event"] for e in app.audit_list(10)]
        self.assertIn("pause_on", events)

    # --- Пресеты ---

    def test_preset_save_list(self):
        pid = app.preset_save("Reversal BTC", "BTCUSDT", "1h", "reversal",
                              {"rsiperiod": "14", "trendrsi": "50"},
                              balance=2000.0, fee_pct=0.2, slippage_pct=0.1)
        self.assertIsNotNone(pid)
        presets = app.preset_list()
        self.assertEqual(len(presets), 1)
        self.assertEqual(presets[0]["name"], "Reversal BTC")
        self.assertEqual(presets[0]["params"]["trendrsi"], "50")
        # баланс/комиссии сохраняются, чтобы слот повторял проверенный прогон
        self.assertEqual(presets[0]["balance"], 2000.0)
        self.assertEqual(presets[0]["fee_pct"], 0.2)
        self.assertEqual(presets[0]["slippage_pct"], 0.1)

    def test_preset_delete(self):
        pid = app.preset_save("X", "BTCUSDT", "1h", "sma", {"fast": "5"})
        self.assertTrue(app.preset_delete(pid))
        self.assertEqual(len(app.preset_list()), 0)
        self.assertFalse(app.preset_delete(99999))

    def test_preset_apply_creates_slot(self):
        pid = app.preset_save("Reversal BTC", "BTCUSDT", "1h", "reversal",
                              {"rsiperiod": "14", "trendrsi": "50"},
                              balance=2000.0, fee_pct=0.2, slippage_pct=0.1)
        slot_id = app.preset_apply(pid)
        self.assertIsNotNone(slot_id)
        slot = app.watchlist_list()[0]
        self.assertEqual(slot["symbol"], "BTCUSDT")
        self.assertEqual(slot["strategy"], "reversal")
        self.assertEqual(slot["params"]["trendrsi"], "50")
        # слот наследует баланс/комиссии пресета — конфигурация точная
        self.assertEqual(slot["balance"], 2000.0)
        self.assertEqual(slot["fee_pct"], 0.2)
        self.assertEqual(slot["slippage_pct"], 0.1)

    def test_preset_apply_unknown_returns_none(self):
        self.assertIsNone(app.preset_apply(99999))

    def test_api_presets_routes(self):
        r = self.client.post("/api/presets",
                             json={"name": "SMA BTC", "symbol": "BTCUSDT",
                                   "interval": "1h", "strategy": "sma",
                                   "params": {"fast": "5"},
                                   "balance": 1500, "fee_pct": 0.15,
                                   "slippage_pct": 0.08})
        self.assertEqual(r.status_code, 200)
        pid = r.json["id"]
        r = self.client.get("/api/presets")
        self.assertEqual(len(r.json["presets"]), 1)
        self.assertEqual(r.json["presets"][0]["balance"], 1500.0)
        r = self.client.post("/api/presets_apply", json={"id": pid})
        self.assertEqual(r.status_code, 200)
        slot = app.watchlist_list()[0]
        self.assertEqual(slot["strategy"], "sma")
        self.assertEqual(slot["balance"], 1500.0)
        self.assertEqual(slot["fee_pct"], 0.15)
        r = self.client.post("/api/presets_delete", json={"id": pid})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(len(app.preset_list()), 0)

    def test_api_presets_requires_name(self):
        r = self.client.post("/api/presets", json={"name": " "})
        self.assertEqual(r.status_code, 400)

    def test_api_pause_blocks_agent_state_banner(self):
        app.set_global_pause(True)
        slot_id = app.watchlist_add("BTCUSDT", "1h", "sma",
                                    {"fast": "5", "slow": "20"})
        closes = [100 + i for i in range(40)]
        with mock.patch("app.get_klines_cached",
                        return_value=make_candles(closes)):
            r = self.client.get("/api/agent_state")
        self.assertEqual(r.json["paused"], True)
        self.assertEqual(r.json["summary"]["paused"], True)


class TestPWA(unittest.TestCase):
    """PWA: манифест, service worker, фавикон и иконки — публичны и валидны."""

    def setUp(self):
        self.client = app.app.test_client()

    def test_manifest_public_and_valid(self):
        r = self.client.get("/manifest.json")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.content_type.split(";")[0], "application/manifest+json")
        d = r.get_json()
        self.assertEqual(d["name"], "Skoll Trading — терминал алготрейдинга")
        self.assertEqual(d["short_name"], "Skoll")
        self.assertEqual(d["display"], "standalone")
        self.assertEqual(d["start_url"], "/")
        self.assertTrue(d["icons"], "в манифесте должны быть иконки")

    def test_manifest_icons_exist_on_disk(self):
        d = self.client.get("/manifest.json").get_json()
        for icon in d["icons"]:
            fname = os.path.basename(icon["src"])
            p = os.path.join(app.app.static_folder, fname)
            self.assertTrue(os.path.exists(p), "нет файла иконки: %s" % icon["src"])
            self.assertGreater(os.path.getsize(p), 200)

    def test_sw_public_with_scope_header(self):
        r = self.client.get("/sw.js")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.headers.get("Service-Worker-Allowed"), "/")
        self.assertIn("application/javascript", r.content_type)
        body = r.data.decode("utf-8")
        self.assertIn("addEventListener('fetch'", body)
        self.assertIn("caches.open", body)

    def test_favicon_svg_public(self):
        r = self.client.get("/static/favicon.svg")
        self.assertEqual(r.status_code, 200)
        body = r.data.decode("utf-8")
        self.assertIn("<svg", body)
        self.assertIn("linearGradient", body)

    def test_icons_served(self):
        for name in ("icon-180.png", "icon-192.png", "icon-512.png"):
            r = self.client.get("/static/%s" % name)
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.data[:8], b"\x89PNG\r\n\x1a\n")

    def test_index_has_pwa_links(self):
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        body = r.data.decode("utf-8")
        self.assertIn('rel="manifest" href="/manifest.json"', body)
        self.assertIn('rel="icon" type="image/svg+xml"', body)
        self.assertIn('name="theme-color"', body)
        self.assertIn("apple-touch-icon", body)
        self.assertIn("serviceWorker.register('/sw.js')", body)


class TestRobustness(unittest.TestCase):
    """Робастность: доля Келли, риск разорения (MC), payoff ratio."""

    def test_kelly_positive_edge(self):
        # 60% побед, avg_win=2, avg_loss=1 -> f* = 0.6 - 0.4/2 = 0.40, кап 0.25
        pnl = [2.0] * 6 + [-1.0] * 4
        self.assertAlmostEqual(app.kelly_fraction(pnl, cap=0.5), 0.40, places=2)

    def test_kelly_capped(self):
        pnl = [2.0] * 6 + [-1.0] * 4
        self.assertAlmostEqual(app.kelly_fraction(pnl), 0.25, places=2)  # кап 0.25

    def test_kelly_no_edge(self):
        # 50/50, равные плечи -> f* = 0.5 - 0.5/1 = 0
        pnl = [1.0, -1.0] * 20
        self.assertEqual(app.kelly_fraction(pnl), 0.0)

    def test_kelly_too_few_trades(self):
        self.assertEqual(app.kelly_fraction([1.0, -1.0]), 0.0)

    def test_kelly_all_wins(self):
        # нет убытков — возвращаем 0 (нет потерь для оценки b)
        self.assertEqual(app.kelly_fraction([1.0] * 10), 0.0)

    def test_risk_of_ruin_all_losses(self):
        # -4% x 20: компаунд 0.96^20 ~ 0.44 < 0.5 — разорение гарантировано
        pnl = [-4.0] * 20
        ror = app.risk_of_ruin_pct(pnl, iterations=500, seed=1)
        self.assertEqual(ror, 100.0)

    def test_risk_of_ruin_all_wins(self):
        pnl = [2.0] * 20
        ror = app.risk_of_ruin_pct(pnl, iterations=500, seed=1)
        self.assertEqual(ror, 0.0)

    def test_risk_of_ruin_deterministic_seed(self):
        pnl = [3.0, -1.0, 1.5, -2.0, 0.8] * 10
        a = app.risk_of_ruin_pct(pnl, iterations=400, seed=7)
        b = app.risk_of_ruin_pct(pnl, iterations=400, seed=7)
        self.assertEqual(a, b)

    def test_risk_of_ruin_too_few_trades(self):
        self.assertIsNone(app.risk_of_ruin_pct([1.0, -1.0, 1.0, 1.0]))
        self.assertIsNone(app.risk_of_ruin_pct([1.0] * 9))

    def test_build_result_includes_robustness(self):
        candles = make_candles([100, 101, 99, 102, 98, 103, 104, 105, 106, 107,
                                108, 109, 110, 111, 112, 113, 114, 115, 116, 117])
        res = app.run_backtest_sma(candles, fast_period=2, slow_period=5,
                                   starting_balance=1000, fee_pct=0.1,
                                   slippage_pct=0.05)
        s = res["stats"]
        self.assertIn("payoff_ratio", s)
        self.assertIn("kelly_fraction", s)
        self.assertIn("risk_of_ruin_pct", s)
        self.assertGreaterEqual(s["kelly_fraction"], 0.0)

    def test_payoff_ratio_math(self):
        # +2% и -1% -> payoff = 2.0
        candles = make_candles([100, 102, 99, 102, 98, 103, 104, 105, 106, 107,
                                108, 109, 110, 111, 112, 113, 114, 115, 116, 117])
        res = app.run_backtest_sma(candles, fast_period=2, slow_period=5,
                                   starting_balance=1000, fee_pct=0.1,
                                   slippage_pct=0.05)
        s = res["stats"]
        if s["avg_loss_pct"] < 0:
            expected = round(s["avg_win_pct"] / abs(s["avg_loss_pct"]), 2)
            self.assertAlmostEqual(s["payoff_ratio"], expected, places=2)


class TestChecksTab(unittest.TestCase):
    """Вкладка «Проверки»: список скриптов и запуск из дашборда."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self._orig_db = app.DB_PATH
        app.DB_PATH = os.path.join(self.tmp_dir, "test_checks.db")
        self.client = app.app.test_client()
        self._env = mock.patch.dict(os.environ, {"DASH_PASSWORD": "secret"})
        self._env.start()
        r = self.client.post("/api/login", json={"password": "secret"})
        self.assertEqual(r.status_code, 200)

    def tearDown(self):
        self._env.stop()
        app.DB_PATH = self._orig_db

    # --- список ---
    def test_list_requires_auth(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            anon = app.app.test_client()
            r = anon.get("/api/checks")
        self.assertEqual(r.status_code, 401)

    def test_list_returns_scripts(self):
        r = self.client.get("/api/checks")
        self.assertEqual(r.status_code, 200)
        names = [c["name"] for c in r.json["checks"]]
        self.assertIn("alert_healthcheck", names)
        self.assertIn("failure_sim", names)
        for c in r.json["checks"]:
            self.assertTrue(c["label"])
            self.assertTrue(c["desc"])

    # --- запуск ---
    def test_run_requires_auth(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            anon = app.app.test_client()
            r = anon.post("/api/checks/run", json={"check": "failure_sim"})
        self.assertEqual(r.status_code, 401)

    def test_run_unknown_check_400(self):
        r = self.client.post("/api/checks/run", json={"check": "nope"})
        self.assertEqual(r.status_code, 400)
        self.assertIn("Неизвестная", r.json["error"])

    def test_run_success_returns_output_and_exit(self):
        fake = mock.Mock()
        fake.returncode = 0
        fake.stdout = "СИМУЛЯТОР ОТКАЗОВ\nИтог: 7/7 сценариев пройдено\n"
        fake.stderr = ""
        with mock.patch("app.subprocess.run", return_value=fake) as m:
            r = self.client.post("/api/checks/run",
                                 json={"check": "failure_sim"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json["exit_code"], 0)
        self.assertIn("7/7", r.json["output"])
        # Запускается нужный скрипт тем же интерпретатором python
        cmd = m.call_args.args[0]
        self.assertTrue(cmd[0].endswith("python") or "python" in cmd[0])
        self.assertTrue(cmd[1].endswith("failure_sim.py"))

    def test_run_failure_exit_1(self):
        fake = mock.Mock()
        fake.returncode = 1
        fake.stdout = "ПРОВАЛЕН"
        fake.stderr = ""
        with mock.patch("app.subprocess.run", return_value=fake):
            r = self.client.post("/api/checks/run",
                                 json={"check": "alert_healthcheck"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json["exit_code"], 1)

    def test_run_timeout_504(self):
        with mock.patch("app.subprocess.run",
                        side_effect=subprocess.TimeoutExpired(
                            cmd=["x"], timeout=1)):
            r = self.client.post("/api/checks/run",
                                 json={"check": "failure_sim"})
        self.assertEqual(r.status_code, 504)
        self.assertIn("3 минуты", r.json["error"])

    def test_run_exception_500(self):
        with mock.patch("app.subprocess.run",
                        side_effect=RuntimeError("нет python")):
            r = self.client.post("/api/checks/run",
                                 json={"check": "failure_sim"})
        self.assertEqual(r.status_code, 500)
        self.assertIn("Не удалось запустить", r.json["error"])

    def test_run_script_missing_500(self):
        # Подменяем путь скрипта на несуществующий
        fake_cfg = dict(app.CHECK_SCRIPTS["failure_sim"])
        fake_cfg["script"] = "no_such_file.py"
        with mock.patch.dict(app.CHECK_SCRIPTS, {"failure_sim": fake_cfg}):
            r = self.client.post("/api/checks/run",
                                 json={"check": "failure_sim"})
        self.assertEqual(r.status_code, 500)
        self.assertIn("не найден", r.json["error"])


if __name__ == "__main__":
    unittest.main()
