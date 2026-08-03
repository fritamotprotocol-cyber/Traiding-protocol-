# -*- coding: utf-8 -*-
"""Юнит-тесты для signal_monitor.py (запуск: python -m unittest test_signal_monitor).

Тесты без сети: get_klines_cached мокается, стратегия и индикаторы считаются
на синтетических свечах. Проверяются:
  - _entry_signal_at: сигнал есть/нет, фильтр волатильности, RSI-фильтр тренда;
  - _stop_price: %-стоп, ATR-стоп и откат на %-стоп при отсутствии ATR;
  - analyze_symbol: разбор состояний ДЕРЖАТЬ / ОТКРЫТЬ / ЗАКРЫТО / НЕТ СИГНАЛА.
"""
import time
import unittest
from unittest import mock

import signal_monitor


def make_candles(closes, interval_ms=3600000, start_time=1600000000000):
    """Свечи из ряда цен закрытия (как в test_app.py)."""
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


def params(**overrides):
    """Копия рекомендованных параметров с возможными переопределениями."""
    p = dict(signal_monitor.PARAMS)
    p.update(overrides)
    return p


def v_shape_closes():
    # Подъём, резкое падение до перепроданности, затем разворот вверх
    return ([100 + i for i in range(15)] +
            [114 - 3 * i for i in range(15)] +
            [75 + 2 * i for i in range(25)])


class TestEntrySignalAt(unittest.TestCase):
    """_entry_signal_at: зеркало условий входа Reversal."""

    @staticmethod
    def _crossover_idx(closes, oversold=30):
        rsi = signal_monitor.app.compute_rsi(closes, 14)
        for idx in range(1, len(rsi)):
            if (rsi[idx - 1] is not None and rsi[idx] is not None
                    and rsi[idx - 1] < oversold and rsi[idx] >= oversold):
                return idx
        return None

    def test_signal_present_on_rsi_crossover(self):
        closes = v_shape_closes()
        candles = make_candles(closes)
        idx = self._crossover_idx(closes)
        self.assertIsNotNone(idx, "ряд должен содержать разворот RSI через 30")
        p = params(vol_filter_mult=0, trend_rsi_period=0)
        self.assertTrue(signal_monitor._entry_signal_at(candles, idx, p))

    def test_no_signal_on_steady_uptrend(self):
        candles = make_candles([100 + i for i in range(80)])
        p = params(vol_filter_mult=0, trend_rsi_period=0)
        self.assertFalse(signal_monitor._entry_signal_at(
            candles, len(candles) - 1, p))

    def test_vol_filter_blocks_signal(self):
        closes = v_shape_closes()
        candles = make_candles(closes)
        idx = self._crossover_idx(closes)
        self.assertIsNotNone(idx)
        # Огромный множитель -> ATR <= 100 * средний ATR -> вход запрещён
        p = params(vol_filter_mult=100.0, vol_filter_period=5, atr_period=2,
                   trend_rsi_period=0)
        self.assertFalse(signal_monitor._entry_signal_at(candles, idx, p))

    def test_trendrsi_blocks_signal_in_downtrend(self):
        # Затяжной подъём, затем длительное падение — на баре разворота RSI(14)
        # RSI(50) всё ещё < 40 -> вход запрещён
        up = [100 + 2 * i for i in range(90)]
        decl = [up[-1] - 1.5 * (k + 1) for k in range(60)]
        top_d = decl[-1]
        drop = [top_d - 10 * (k + 1) for k in range(10)]
        bottom = drop[-1]
        bounce = [bottom + 6 * r for r in range(8)]
        closes = up + decl + drop + bounce
        candles = make_candles(closes)
        idx = self._crossover_idx(closes)
        self.assertIsNotNone(idx)
        p = params(vol_filter_mult=0, trend_rsi_period=50)
        self.assertFalse(signal_monitor._entry_signal_at(candles, idx, p))
        # Без RSI-фильтра тренда тот же бар даёт сигнал
        p0 = params(vol_filter_mult=0, trend_rsi_period=0)
        self.assertTrue(signal_monitor._entry_signal_at(candles, idx, p0))

    def test_trendrsi_allows_signal_above_40(self):
        # Крутой подъём (RSI(50) далеко выше 40), резкое проседание и сильный
        # отскок — RSI(50) на баре сигнала >= 40, фильтр пропускает
        up = [100 + 4 * i for i in range(60)]
        top = up[-1]
        drop = [top - 10 * (k + 1) for k in range(12)]
        bottom = drop[-1]
        bounce = [bottom + 8 * r for r in range(12)]
        closes = up + drop + bounce
        candles = make_candles(closes)
        idx = self._crossover_idx(closes)
        self.assertIsNotNone(idx)
        p = params(vol_filter_mult=0, trend_rsi_period=50)
        self.assertTrue(signal_monitor._entry_signal_at(candles, idx, p))
        # на баре сигнала RSI(50) действительно >= 40 (фильтр пропускает)
        rsi50 = signal_monitor.app.compute_rsi(closes, 50)
        self.assertIsNotNone(rsi50[idx])
        self.assertGreaterEqual(rsi50[idx], 40)


class TestStopPrice(unittest.TestCase):
    """_stop_price: %-стоп, ATR-стоп и откат на %-стоп при отсутствии ATR."""

    def test_pct_stop(self):
        p = params(stop_mode="pct", stop_loss_pct=3.0)
        self.assertAlmostEqual(signal_monitor._stop_price(100.0, 5.0, p), 97.0)

    def test_atr_stop(self):
        p = params(stop_mode="atr", atr_mult=3.0, stop_loss_pct=3.0)
        self.assertAlmostEqual(signal_monitor._stop_price(100.0, 2.0, p), 94.0)

    def test_atr_fallback_to_pct_when_atr_missing(self):
        p = params(stop_mode="atr", atr_mult=3.0, stop_loss_pct=3.0)
        # ATR недоступен (None или 0) -> как в стратегии, откат на %-стоп
        self.assertAlmostEqual(signal_monitor._stop_price(100.0, None, p), 97.0)
        self.assertAlmostEqual(signal_monitor._stop_price(100.0, 0, p), 97.0)


class TestAnalyzeSymbolStates(unittest.TestCase):
    """analyze_symbol: разбор состояний на синтетике (get_klines_cached мокнут).

    Волны подобраны эмпирически, чтобы бэктест давал нужное конечное
    состояние. Везде vol_filter_mult=0 — фильтр волатильности отключён,
    чтобы тестировать именно разбор состояний, а не ATR-фильтр.
    """

    @staticmethod
    def _analyze(closes, **p_overrides):
        candles = make_candles(closes)
        p = params(vol_filter_mult=0, trend_rsi_period=0, **p_overrides)
        with mock.patch.object(signal_monitor.app, "get_klines_cached",
                               return_value=candles):
            return signal_monitor.analyze_symbol("TESTUSDT", "1h", 300, p,
                                                 1000, 0, 0)

    def test_hold_state_position_open_at_end(self):
        # Подъём, глубокое падение (вход после разворота RSI), затем боковик
        # на дне: RSI не достигает 70, стоп не пробит -> позиция открыта до
        # конца периода -> ДЕРЖАТЬ с ценой входа и стопом
        up = [100 + 3 * i for i in range(40)]                # 100 -> 217
        top = up[-1]
        drop = [top - 5 * (k + 1) for k in range(25)]        # 217 -> 92
        bottom = drop[-1]
        # боковик чуть выше дна: стоп 3% не пробивается, RSI не доходит до 70
        drift = [bottom + 8 + (k % 4) for k in range(25)]
        closes = up + drop + drift
        line = self._analyze(closes)
        self.assertIn("ДЕРЖАТЬ", line)
        self.assertIn("вход", line)
        self.assertIn("стоп", line)

    def test_no_signal_state_flat_uptrend(self):
        closes = [100 + i for i in range(80)]
        line = self._analyze(closes)
        self.assertIn("НЕТ СИГНАЛА", line)

    def test_open_signal_on_last_closed_bar(self):
        # Подъём, падение до перепроданности, и разворот RSI вверх происходит
        # РОВНО на последнем закрытом баре -> позиций нет, есть сигнал ->
        # ОТКРЫТЬ с ценой входа и стопом
        up = [100 + 3 * i for i in range(40)]
        top = up[-1]
        drop = [top - 6 * (k + 1) for k in range(20)]        # 217 -> 97
        bottom = drop[-1]
        # последние бары: RSI уже у дна, затем два сильных отскока вверх —
        # пересчение 30 вверх на последнем баре
        closes = up + drop + [bottom + 4, bottom + 12, bottom + 22]
        line = self._analyze(closes)
        self.assertIn("ОТКРЫТЬ", line)
        self.assertIn("вход", line)
        self.assertIn("стоп", line)

    def test_closed_state_exit_on_last_bar(self):
        # Позиция открыта после падения, затем цена растёт: RSI достигает 70
        # на последнем баре -> выход по сигналу на последнем баре -> ЗАКРЫТО
        up = [100 + 3 * i for i in range(40)]
        top = up[-1]
        drop = [top - 5 * (k + 1) for k in range(25)]        # 217 -> 92
        bottom = drop[-1]
        rise = [bottom + 2 * r for r in range(10)]           # 92 -> 110
        closes = up + drop + rise
        # последний бар: обвал сквозь стоп-лосс -> выход по стопу на последнем баре
        closes = closes + [closes[-1] - 30]
        line = self._analyze(closes)
        self.assertIn("ЗАКРЫТО", line)
        self.assertIn("выход", line)

    def test_data_error_state(self):
        # get_klines_cached бросает исключение -> в отчёте ОШИБКА данных
        with mock.patch.object(signal_monitor.app, "get_klines_cached",
                               side_effect=RuntimeError("network down")):
            line = signal_monitor.analyze_symbol("TESTUSDT", "1h", 300,
                                                 params(vol_filter_mult=0),
                                                 1000, 0, 0)
        self.assertIn("ОШИБКА данных", line)

    def test_too_few_closed_bars(self):
        # Меньше 60 закрытых баров -> сообщение о недостатке данных
        candles = make_candles([100 + i for i in range(30)])
        with mock.patch.object(signal_monitor.app, "get_klines_cached",
                               return_value=candles):
            line = signal_monitor.analyze_symbol("TESTUSDT", "1h", 300,
                                                 params(vol_filter_mult=0),
                                                 1000, 0, 0)
        self.assertIn("мало закрытых баров", line)

    def test_last_bar_not_closed_dropped(self):
        # Волна, где разворот RSI вверх через 30 происходит РОВНО на последнем
        # баре: если бы этот (ещё не закрытый) бар не отбрасывался, монитор
        # показал бы ОТКРЫТЬ. С корректным отбрасыванием последний закрытый
        # бар сигнала не даёт -> НЕТ СИГНАЛА.
        up = [100 + 3 * i for i in range(40)]
        top = up[-1]
        drop = [top - 6 * (k + 1) for k in range(20)]        # 217 -> 97
        bottom = drop[-1]
        closes = up + drop + [bottom + 4, bottom + 12, bottom + 22]
        candles = make_candles(closes)
        # контроль: без отбрасывания на этом ряду есть сигнал на последнем баре
        self.assertTrue(signal_monitor._entry_signal_at(
            candles, len(candles) - 1, params(vol_filter_mult=0,
                                              trend_rsi_period=0)))
        # делаем последний бар «текущим»: время в будущем относительно now
        candles[-1]["time"] = int(time.time() * 1000) + 3600000
        with mock.patch.object(signal_monitor.app, "get_klines_cached",
                               return_value=candles):
            line = signal_monitor.analyze_symbol("TESTUSDT", "1h", 300,
                                                 params(vol_filter_mult=0),
                                                 1000, 0, 0)
        self.assertIn("НЕТ СИГНАЛА", line)


if __name__ == "__main__":
    unittest.main()
