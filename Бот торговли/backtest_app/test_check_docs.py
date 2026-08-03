# -*- coding: utf-8 -*-
"""Юнит-тесты check_docs.py: извлечение вкладок/стратегий/env и сверка доков.

Без сети: всё на синтетических строках.
"""

import os
import unittest

import check_docs


class TestExtractTabs(unittest.TestCase):
    def test_tabs_from_html(self):
        src = ('<button class="tab-btn" id="tab-btn-backtest" '
               'onclick="switchTab(\'backtest\')">'
               '<span class="nav-ico">🧪</span>'
               '<span class="nav-label">Бэктест</span></button>'
               '<button class="tab-btn" id="tab-btn-keys" '
               'onclick="switchTab(\'keys\')">'
               '<span class="nav-ico">🔑</span>'
               '<span class="nav-label">Ключи API</span></button>')
        self.assertEqual(check_docs.extract_tabs(src),
                         [("backtest", "Бэктест"), ("keys", "Ключи API")])

    def test_pause_button_not_a_tab(self):
        """Кнопка ПАУЗЫ (nav-label с id, без tab-btn-) не должна попасть."""
        src = ('<button class="tab-btn" id="tab-btn-ai" '
               'onclick="switchTab(\'ai\')">'
               '<span class="nav-label">AI Ассистент</span></button>'
               '<span class="nav-ico" id="pause-ico">⏸️</span>'
               '<span class="nav-label" id="pause-label">Загружаю…</span>')
        self.assertEqual(check_docs.extract_tabs(src), [("ai", "AI Ассистент")])


class TestExtractStrategies(unittest.TestCase):
    def test_strategies_with_labels(self):
        src = ('STRATEGIES = ("sma", "chaos", "donchian", "reversal", "classic")\n'
               'AGENT_STRATEGY_LABELS = {\n'
               '    "sma": "SMA Crossover",\n'
               '    "chaos": "Chaos: Аллигатор+Фракталы+AO",\n'
               '    "donchian": "Donchian: канал + ATR",\n'
               '    "reversal": "Reversal: RSI + ATR",\n'
               '    "classic": "Classic: Мэрфи+Нисон+Швагер",\n'
               '}')
        got = check_docs.extract_strategies(src)
        self.assertEqual(len(got), 5)
        self.assertEqual(got[0], ("sma", "SMA Crossover"))
        self.assertEqual(got[3], ("reversal", "Reversal: RSI + ATR"))

    def test_strategies_fallback_key_when_no_labels(self):
        src = 'STRATEGIES = ("sma", "chaos")'
        got = check_docs.extract_strategies(src)
        self.assertEqual(got, [("sma", "sma"), ("chaos", "chaos")])


class TestExtractEnvVars(unittest.TestCase):
    def test_direct_os_environ(self):
        self.assertEqual(check_docs.extract_env_vars(
            ['x = os.environ.get("PORT", 5000)']), ["PORT"])

    def test_constant_resolution(self):
        """os.environ.get(CONST, ...) при CONST = "VALUE" резолвится."""
        src = ('DASH_PASSWORD_ENV = "DASH_PASSWORD"\n'
               'def f():\n'
               '    return os.environ.get(DASH_PASSWORD_ENV, "")')
        self.assertEqual(check_docs.extract_env_vars([src]), ["DASH_PASSWORD"])

    def test_get_env_key_pattern(self):
        """live_bot читает ключи через _get_env_key("BINANCE_API_KEY")."""
        src = 'k = _get_env_key("BINANCE_API_KEY")\ns = _get_env_key("BINANCE_API_SECRET")'
        self.assertEqual(check_docs.extract_env_vars([src]),
                         ["BINANCE_API_KEY", "BINANCE_API_SECRET"])

    def test_dedupe_across_sources(self):
        self.assertEqual(check_docs.extract_env_vars(
            ['os.environ.get("PORT", 1)', 'os.environ.get("PORT", 2)']),
            ["PORT"])


class TestCheckDoc(unittest.TestCase):
    def test_missing_tab_warned(self):
        tabs = [("keys", "Ключи API")]
        problems = check_docs.check_doc("README.md", "текст без вкладок",
                                        tabs, [], [])
        self.assertEqual(len(problems), 1)
        self.assertIn("Ключи API", problems[0])

    def test_missing_env_warned(self):
        problems = check_docs.check_doc("README.md", "текст",
                                        [], [], ["DASH_PASSWORD"])
        self.assertEqual(len(problems), 1)
        self.assertIn("DASH_PASSWORD", problems[0])

    def test_missing_strategy_warned(self):
        problems = check_docs.check_doc("README.md", "текст",
                                        [], [("reversal", "Reversal: RSI + ATR")], [])
        self.assertEqual(len(problems), 1)
        self.assertIn("Reversal", problems[0])

    def test_ok_when_all_present(self):
        problems = check_docs.check_doc(
            "README.md",
            "Тут есть Бэктест, Reversal и DASH_PASSWORD",
            [("backtest", "Бэктест")], [("reversal", "Reversal: RSI + ATR")],
            ["DASH_PASSWORD"])
        self.assertEqual(problems, [])

    def test_reverse_env_unknown_token(self):
        problems = check_docs.reverse_env_check(
            "README.md", "Настройка BINANCE_API_BASE и DASH_PASSWORD",
            ["DASH_PASSWORD"])
        self.assertEqual(len(problems), 1)
        self.assertIn("BINANCE_API_BASE", problems[0])

    def test_reverse_env_known_token_ok(self):
        problems = check_docs.reverse_env_check(
            "README.md", "Настройка DASH_PASSWORD", ["DASH_PASSWORD"])
        self.assertEqual(problems, [])


class TestMainExitCode(unittest.TestCase):
    def test_main_returns_1_on_discrepancy(self):
        """Синтетический док без вкладок -> код возврата 1 (временный файл)."""
        tmp = check_docs.ROOT / "_check_docs_tmp.md"
        try:
            tmp.write_text("Текст без вкладок и стратегий", encoding="utf-8")
            rc = check_docs.main(["--docs", tmp.name, "--quiet"])
            self.assertEqual(rc, 1)
        finally:
            if tmp.exists():
                os.remove(tmp)

    def test_main_returns_0_when_clean(self):
        """После правок INSTRUCTIONS.md оба дока должны быть согласованы."""
        rc = check_docs.main(["--quiet"])
        self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
