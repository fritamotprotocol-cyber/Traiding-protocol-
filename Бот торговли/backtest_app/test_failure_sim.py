# -*- coding: utf-8 -*-
"""test_failure_sim.py — юнит-тесты симулятора отказов live_bot.

Прогоняет все сценарии из failure_sim.run_all() и проверяет, что каждый из
них завершился успешно (бот пережил отказ без потери позиций и без
дублирующих ордеров). Отдельно проверяется структура отчёта: каждому
сценарию соответствует (имя, ok, сообщение).

Запуск:
  python -m unittest test_failure_sim -v
"""

import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import failure_sim  # noqa: E402


class TestFailureSim(unittest.TestCase):
    """Все сценарии симулятора отказов должны проходить."""

    def test_all_scenarios_pass(self):
        results = failure_sim.run_all()
        failed = [(name, message) for name, ok, message in results if not ok]
        self.assertEqual(
            failed, [],
            "Проваленные сценарии: %s" % " | ".join(
                "%s (%s)" % (n, m) for n, m in failed))

    def test_every_scenario_returns_struct(self):
        results = failure_sim.run_all()
        self.assertEqual(len(results), len(failure_sim.SCENARIOS))
        for name, ok, message in results:
            self.assertIsInstance(name, str)
            self.assertIsInstance(ok, bool)
            self.assertIsInstance(message, str)

    def test_each_named_scenario_exits_cleanly(self):
        """Каждая функция-сценарий возвращает (ok, msg), не бросая исключение."""
        for name, fn in failure_sim.SCENARIOS:
            with self.subTest(scenario=name):
                try:
                    result = fn()
                except Exception as e:  # noqa: BLE001
                    self.fail("сценарий %s бросил исключение: %r" % (name, e))
                self.assertIsInstance(result, tuple)
                self.assertEqual(len(result), 2)
                self.assertIsInstance(result[0], bool)
                self.assertIsInstance(result[1], str)

    def test_failure_client_raises_binance_error_on_network_down(self):
        client = failure_sim.FailureClient()
        client.network_down = True
        with self.assertRaises(failure_sim.live_bot.BinanceError):
            client.get_balance("USDT")


class TestFailureSimAlerts(unittest.TestCase):
    """Алерты при провале сценария: notify_failures + main()."""

    def _results(self, *fail_names):
        """Фейковые результаты: все пройдены, кроме указанных."""
        return [(name, name not in fail_names, "сбой по плану")
                for name, _ in failure_sim.SCENARIOS]

    def test_no_alerts_when_all_pass(self):
        with mock.patch("failure_sim.live_bot._alert") as mock_alert:
            sent = failure_sim.notify_failures(self._results())
        self.assertEqual(sent, 0)
        mock_alert.assert_not_called()

    def test_alert_sent_per_failed_scenario_plus_summary(self):
        """На каждый провал — отдельный алерт, плюс итоговый со счётчиком."""
        names = [n for n, _ in failure_sim.SCENARIOS[:2]]
        with mock.patch("failure_sim.live_bot._alert") as mock_alert:
            sent = failure_sim.notify_failures(self._results(*names))
        self.assertEqual(sent, 3)  # 2 провала + 1 итог
        texts = [c[0][0] for c in mock_alert.call_args_list]
        for name in names:
            self.assertTrue(any("ПРОВАЛ сценария «%s»" % name in t
                                for t in texts))
        self.assertTrue(any("2/" in t and "ПРОВАЛЕНО" in t for t in texts))

    def test_alert_channel_error_does_not_crash(self):
        """Best-effort, как run_cycle_safe: ошибка отправки не роняет."""
        with mock.patch("failure_sim.live_bot._alert",
                        side_effect=Exception("нет сети")):
            sent = failure_sim.notify_failures(
                self._results(failure_sim.SCENARIOS[0][0]))
        self.assertGreaterEqual(sent, 0)  # пережило, алерт посчитан частично

    def test_notify_failures_with_empty_results(self):
        self.assertEqual(failure_sim.notify_failures([]), 0)

    def test_main_no_alert_flag_silent(self):
        """--no-alert: даже при провале _alert не вызывается."""
        results = [(n, False, "провал") for n, _ in failure_sim.SCENARIOS]
        with mock.patch("failure_sim.run_all", return_value=results), \
                mock.patch("failure_sim.live_bot._alert") as mock_alert, \
                mock.patch("failure_sim.live_bot._load_dotenv"), \
                mock.patch("failure_sim.live_bot.apply_saved_telegram_env"):
            code = failure_sim.main(["--no-alert"])
        self.assertEqual(code, 1)  # провалы есть -> ненулевой код
        mock_alert.assert_not_called()

    def test_main_alerts_on_failure_by_default(self):
        results = [(failure_sim.SCENARIOS[0][0], False, "сбой")]
        with mock.patch("failure_sim.run_all", return_value=results), \
                mock.patch("failure_sim.live_bot._alert") as mock_alert, \
                mock.patch("failure_sim.live_bot._load_dotenv"), \
                mock.patch("failure_sim.live_bot.apply_saved_telegram_env"):
            code = failure_sim.main([])
        self.assertEqual(code, 1)
        self.assertTrue(mock_alert.called)
        texts = [c[0][0] for c in mock_alert.call_args_list]
        self.assertTrue(any("ПРОВАЛ сценария" in t for t in texts))

    def test_main_loads_dotenv_and_telegram_settings(self):
        """main() подхватывает .env и Telegram из дашборда (для Планировщика)."""
        with mock.patch("failure_sim.run_all",
                        return_value=self._results()), \
                mock.patch("failure_sim.live_bot._load_dotenv") as m_dotenv, \
                mock.patch("failure_sim.live_bot.apply_saved_telegram_env"
                           ) as m_tg, \
                mock.patch("failure_sim.live_bot._alert"):
            code = failure_sim.main([])
        self.assertEqual(code, 0)
        m_dotenv.assert_called_once()
        m_tg.assert_called_once()

    def test_main_dotenv_failure_is_best_effort(self):
        with mock.patch("failure_sim.run_all",
                        return_value=self._results()), \
                mock.patch("failure_sim.live_bot._load_dotenv",
                           side_effect=Exception("нет .env")), \
                mock.patch("failure_sim.live_bot.apply_saved_telegram_env",
                           side_effect=Exception("нет БД")), \
                mock.patch("failure_sim.live_bot._alert"):
            code = failure_sim.main([])
        self.assertEqual(code, 0)  # симулятор пережил сбои подхвата


if __name__ == "__main__":
    unittest.main()
