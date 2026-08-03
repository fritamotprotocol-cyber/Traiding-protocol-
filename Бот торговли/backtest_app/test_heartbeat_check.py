# -*- coding: utf-8 -*-
"""Юнит-тесты для heartbeat_check.py (запуск: python -m unittest test_heartbeat_check)."""
import json
import os
import tempfile
import time
import unittest
from unittest import mock

import heartbeat_check


class TestHeartbeatCheck(unittest.TestCase):
    def _write(self, tmp, data):
        path = os.path.join(tmp, "hb.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f)
        return path

    def test_missing_file_is_a_problem(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "does_not_exist.json")
            ok, msg = heartbeat_check.check(20, path)
            self.assertFalse(ok)
            self.assertIn("не найден", msg)

    def test_fresh_heartbeat_is_ok(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write(tmp, {"ts": int(time.time()), "mode": "paper",
                                     "open_positions": 1})
            ok, msg = heartbeat_check.check(20, path)
            self.assertTrue(ok)

    def test_stale_heartbeat_is_a_problem(self):
        with tempfile.TemporaryDirectory() as tmp:
            stale_ts = int(time.time()) - 60 * 60  # час назад
            path = self._write(tmp, {"ts": stale_ts, "mode": "testnet",
                                     "open_positions": 2})
            ok, msg = heartbeat_check.check(20, path)
            self.assertFalse(ok)
            self.assertIn("НЕ отчитывался", msg)
            self.assertIn("testnet", msg)

    def test_kill_switch_stale_is_not_a_problem(self):
        """Если бот остановился через kill-switch — это штатная остановка,
        не авария, даже если heartbeat давно не обновлялся."""
        with tempfile.TemporaryDirectory() as tmp:
            stale_ts = int(time.time()) - 60 * 60
            path = self._write(tmp, {"ts": stale_ts, "kill_switch": True})
            ok, msg = heartbeat_check.check(20, path)
            self.assertTrue(ok)
            self.assertIn("kill-switch", msg)

    def test_corrupted_heartbeat_is_a_problem(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "hb.json")
            with open(path, "w", encoding="utf-8") as f:
                f.write("не json совсем")
            ok, msg = heartbeat_check.check(20, path)
            self.assertFalse(ok)

    def test_main_exits_nonzero_and_alerts_on_problem(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "missing.json")
            with mock.patch("sys.argv", ["heartbeat_check.py",
                                         "--heartbeat-file", path]), \
                    mock.patch.object(heartbeat_check.live_bot, "_alert") as mock_alert:
                with self.assertRaises(SystemExit) as cm:
                    heartbeat_check.main()
            self.assertEqual(cm.exception.code, 1)
            mock_alert.assert_called_once()

    def test_main_exits_zero_on_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write(tmp, {"ts": int(time.time())})
            with mock.patch("sys.argv", ["heartbeat_check.py",
                                         "--heartbeat-file", path, "--quiet"]):
                with self.assertRaises(SystemExit) as cm:
                    heartbeat_check.main()
            self.assertEqual(cm.exception.code, 0)


if __name__ == "__main__":
    unittest.main()
