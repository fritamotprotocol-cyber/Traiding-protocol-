# -*- coding: utf-8 -*-
"""test_install_services.py — юнит-тесты install_services.py без реального
schtasks: команды мокаются, проверяются XML-шаблон, .bat-обёртка и вызовы
Планировщика (Create/Delete/Query)."""

import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import install_services as svc  # noqa: E402


class TestRunBat(unittest.TestCase):
    def test_make_run_bat_writes_cd_and_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = svc.make_run_bat(tmp, mode="testnet", watch=15)
            self.assertTrue(os.path.exists(path))
            with open(path, encoding="utf-8") as f:
                text = f.read()
            self.assertIn('cd /d "%~dp0"', text)
            self.assertIn("python live_bot.py --mode testnet --watch 15", text)
            self.assertIn("live_bot.log", text)


class TestBotTaskXml(unittest.TestCase):
    def test_xml_has_logon_trigger_and_restart(self):
        xml = svc.bot_task_xml(r"C:\skoll", r"C:\skoll\run_live_bot.bat")
        self.assertIn("<LogonTrigger>", xml)
        self.assertIn("<RestartOnFailure>", xml)
        self.assertIn("<Interval>PT1M</Interval>", xml)
        self.assertIn("<Count>3</Count>", xml)

    def test_xml_has_command_and_workdir(self):
        xml = svc.bot_task_xml(r"C:\skoll", r"C:\skoll\run_live_bot.bat")
        self.assertIn(r"C:\skoll\run_live_bot.bat", xml)
        self.assertIn(r"C:\skoll", xml)

    def test_xml_escapes_ampersand(self):
        xml = svc.bot_task_xml(r"C:\a&b", r"C:\a&b\run.bat")
        self.assertIn("a&amp;b", xml)


class TestSchtasksCalls(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.patcher = mock.patch.object(svc, "_schtasks",
                                         side_effect=self._fake_schtasks)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)

    def _fake_schtasks(self, args, dry_run=False):
        self.calls.append((list(args), dry_run))
        return (0, "", "")

    def test_install_creates_both_tasks(self):
        with tempfile.TemporaryDirectory() as tmp:
            results = svc.install(project=tmp, mode="paper", watch=10)
        # две задачи: бот (через XML) и сторож
        self.assertEqual(len(self.calls), 2)
        create_bot = [a for a, _ in self.calls if svc.TASK_BOT in a]
        create_hb = [a for a, _ in self.calls if svc.TASK_HEARTBEAT in a]
        self.assertEqual(len(create_bot), 1)
        self.assertEqual(len(create_hb), 1)
        # бот создаётся через /XML
        self.assertIn("/XML", create_bot[0])
        # сторож — каждые 10 минут, /TR — путь к .bat (флаги захардкожены
        # в самом heartbeat_check.bat, поэтому в /TR их нет)
        self.assertIn("/SC", create_hb[0])
        self.assertIn("MINUTE", create_hb[0])
        self.assertIn("10", create_hb[0])
        self.assertNotIn("--max-age", create_hb[0])
        self.assertTrue(any("heartbeat_check.bat" in a for a in create_hb[0]))
        self.assertEqual(results[svc.TASK_BOT][0], 0)
        self.assertEqual(results[svc.TASK_HEARTBEAT][0], 0)

    def test_uninstall_deletes_both(self):
        svc.uninstall()
        self.assertEqual(len(self.calls), 2)
        for args, _ in self.calls:
            self.assertIn("/Delete", args)

    def test_status_queries_both(self):
        svc.status()
        self.assertEqual(len(self.calls), 2)
        for args, _ in self.calls:
            self.assertIn("/Query", args)


class TestDryRun(unittest.TestCase):
    """Без мока _schtasks — проверяем реальный dry-run путь."""

    def test_dry_run_skips_actual_schtasks(self):
        # Реальный _schtasks с dry_run=True не вызывает subprocess (только
        # печатает команду) — работает на любой ОС и доказывает, что
        # dry-run ничего не выполняет.
        code, out, err = svc._schtasks(["/Query", "/TN", "x"], dry_run=True)
        self.assertEqual(code, 0)
        self.assertEqual(out, "")
        self.assertEqual(err, "")


class TestMain(unittest.TestCase):
    def test_main_rejects_non_windows(self):
        # main() возвращает код 1 на не-Windows (SystemExit бросает только
        # обёртка if __name__ == "__main__": sys.exit(main()))
        with mock.patch("install_services.os.name", "posix"):
            self.assertEqual(svc.main(["--status"]), 1)


if __name__ == "__main__":
    unittest.main()
