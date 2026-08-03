# -*- coding: utf-8 -*-
"""Юнит-тесты alert_healthcheck.py (без сети).

Проверяют выбор каналов (webhook/Telegram), независимую верификацию
доставки (HTTP-статус webhook, ok=true Telegram), best-effort при сбоях
канала и exit-коды main() для Планировщика.
"""
import io
import os
import sys
import unittest
from contextlib import redirect_stdout
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import alert_healthcheck as ahc  # noqa: E402
import live_bot  # noqa: E402


class FakeResp:
    """Мини-ответ requests: status_code + json()/text."""

    def __init__(self, status_code=200, body=None, text=""):
        self.status_code = status_code
        self._body = body
        self.text = text

    def json(self):
        if self._body is None:
            raise ValueError("no json")
        return self._body


ENV_WEBHOOK = {"LIVE_BOT_WEBHOOK_URL": "https://discord.com/api/webhooks/abc"}
ENV_TELEGRAM = {"LIVE_BOT_TELEGRAM_TOKEN": "123:ABC",
                "LIVE_BOT_TELEGRAM_CHAT_ID": "456"}
MSG = "test-alert"


class TestConfiguredChannels(unittest.TestCase):
    def test_no_channels(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(ahc.configured_channels(), [])

    def test_webhook_only(self):
        with mock.patch.dict(os.environ, ENV_WEBHOOK, clear=True):
            self.assertEqual(ahc.configured_channels(), ["webhook"])

    def test_telegram_only(self):
        with mock.patch.dict(os.environ, ENV_TELEGRAM, clear=True):
            self.assertEqual(ahc.configured_channels(), ["telegram"])

    def test_both(self):
        env = dict(ENV_WEBHOOK, **ENV_TELEGRAM)
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(ahc.configured_channels(),
                             ["webhook", "telegram"])

    def test_telegram_missing_chat_id(self):
        env = {"LIVE_BOT_TELEGRAM_TOKEN": "123:ABC"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(ahc.configured_channels(), [])


class TestVerifyWebhook(unittest.TestCase):
    def test_ok_204(self):
        with mock.patch.dict(os.environ, ENV_WEBHOOK, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(204)) as m_post:
                ok, detail = ahc.verify_webhook(MSG)
        self.assertTrue(ok)
        self.assertIn("204", detail)
        m_post.assert_called_once()

    def test_ok_200_with_body(self):
        with mock.patch.dict(os.environ, ENV_WEBHOOK, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(200, {"ok": True})):
                ok, detail = ahc.verify_webhook(MSG)
        self.assertTrue(ok)

    def test_http_500(self):
        with mock.patch.dict(os.environ, ENV_WEBHOOK, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(500)):
                ok, detail = ahc.verify_webhook(MSG)
        self.assertFalse(ok)
        self.assertIn("500", detail)

    def test_slack_ok_false_in_body(self):
        with mock.patch.dict(os.environ, ENV_WEBHOOK, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(200, {"ok": False})):
                ok, detail = ahc.verify_webhook(MSG)
        self.assertFalse(ok)
        self.assertIn("ok=false", detail)

    def test_network_error(self):
        with mock.patch.dict(os.environ, ENV_WEBHOOK, clear=True):
            with mock.patch("requests.post",
                            side_effect=RuntimeError("нет сети")):
                ok, detail = ahc.verify_webhook(MSG)
        self.assertFalse(ok)
        self.assertIn("сбой", detail)

    def test_no_url(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            ok, detail = ahc.verify_webhook(MSG)
        self.assertFalse(ok)
        self.assertIn("не задан", detail)

    def test_custom_field_env(self):
        env = dict(ENV_WEBHOOK, LIVE_BOT_WEBHOOK_FIELD="text")
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(204)) as m_post:
                ahc.verify_webhook(MSG)
        kwargs = m_post.call_args.kwargs
        self.assertEqual(kwargs["json"], {"text": MSG})


class TestVerifyTelegram(unittest.TestCase):
    def test_ok(self):
        with mock.patch.dict(os.environ, ENV_TELEGRAM, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(200, {"ok": True})):
                ok, detail = ahc.verify_telegram(MSG)
        self.assertTrue(ok)
        self.assertIn("ok=true", detail)

    def test_bad_token(self):
        body = {"ok": False, "description": "Not Found"}
        with mock.patch.dict(os.environ, ENV_TELEGRAM, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(404, body)):
                ok, detail = ahc.verify_telegram(MSG)
        self.assertFalse(ok)
        self.assertIn("Not Found", detail)

    def test_wrong_chat_id(self):
        body = {"ok": False, "description": "chat not found"}
        with mock.patch.dict(os.environ, ENV_TELEGRAM, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(400, body)):
                ok, detail = ahc.verify_telegram(MSG)
        self.assertFalse(ok)
        self.assertIn("chat not found", detail)

    def test_network_error(self):
        with mock.patch.dict(os.environ, ENV_TELEGRAM, clear=True):
            with mock.patch("requests.post",
                            side_effect=RuntimeError("таймаут")):
                ok, detail = ahc.verify_telegram(MSG)
        self.assertFalse(ok)
        self.assertIn("сбой", detail)

    def test_missing_env(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            ok, detail = ahc.verify_telegram(MSG)
        self.assertFalse(ok)
        self.assertIn("не заданы", detail)


class TestRunHealthcheck(unittest.TestCase):
    def test_no_channels_returns_1(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch("live_bot._alert") as m_alert:
                report, code = ahc.run_healthcheck(MSG)
        self.assertEqual(report, [])
        self.assertEqual(code, 1)
        m_alert.assert_not_called()

    def test_webhook_ok_sends_alert_and_verifies(self):
        with mock.patch.dict(os.environ, ENV_WEBHOOK, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(204)) as m_post:
                with mock.patch("live_bot._alert") as m_alert:
                    report, code = ahc.run_healthcheck(MSG)
        self.assertEqual(code, 0)
        self.assertEqual(len(report), 1)
        self.assertEqual(report[0]["channel"], "webhook")
        self.assertTrue(report[0]["ok"])
        # Тестовый алерт ушёл РОВНО тем путём, что и бот
        m_alert.assert_called_once_with(MSG)
        # Плюс независимая проверка канала
        m_post.assert_called_once()

    def test_telegram_fail_returns_1(self):
        body = {"ok": False, "description": "Bad Request"}
        with mock.patch.dict(os.environ, ENV_TELEGRAM, clear=True):
            with mock.patch("requests.post",
                            return_value=FakeResp(400, body)):
                with mock.patch("live_bot._alert"):
                    report, code = ahc.run_healthcheck(MSG)
        self.assertEqual(code, 1)
        self.assertEqual(report[0]["channel"], "telegram")
        self.assertFalse(report[0]["ok"])

    def test_both_channels_both_checked(self):
        env = dict(ENV_WEBHOOK, **ENV_TELEGRAM)
        def _side(url, **kw):
            if "discord" in url:
                return FakeResp(204)
            return FakeResp(200, {"ok": True})
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch("requests.post", side_effect=_side):
                with mock.patch("live_bot._alert"):
                    report, code = ahc.run_healthcheck(MSG)
        self.assertEqual(code, 0)
        self.assertEqual([r["channel"] for r in report],
                         ["webhook", "telegram"])
        self.assertTrue(all(r["ok"] for r in report))

    def test_default_message_contains_timestamp(self):
        msg = ahc.default_test_message()
        self.assertIn("тестовый алерт", msg)
        self.assertIn("UTC", msg)


class TestMain(unittest.TestCase):
    def _patch_env(self, env):
        return mock.patch.dict(os.environ, env, clear=True)

    def test_main_quiet_no_channels(self):
        with self._patch_env({}):
            with mock.patch("live_bot._alert"):
                with mock.patch("live_bot._load_dotenv"):
                    with mock.patch("live_bot.apply_saved_telegram_env"):
                        buf = io.StringIO()
                        with redirect_stdout(buf):
                            code = ahc.main(["--quiet"])
        self.assertEqual(code, 1)
        self.assertIn("каналы не настроены", buf.getvalue())

    def test_main_quiet_ok(self):
        with self._patch_env(ENV_WEBHOOK):
            with mock.patch("requests.post", return_value=FakeResp(204)):
                with mock.patch("live_bot._alert"):
                    with mock.patch("live_bot._load_dotenv"):
                        with mock.patch("live_bot.apply_saved_telegram_env"):
                            buf = io.StringIO()
                            with redirect_stdout(buf):
                                code = ahc.main(["--quiet"])
        self.assertEqual(code, 0)
        self.assertIn("1/1 каналов живы", buf.getvalue())

    def test_main_quiet_fail(self):
        with self._patch_env(ENV_TELEGRAM):
            with mock.patch("requests.post",
                            return_value=FakeResp(401,
                                                  {"ok": False,
                                                   "description": "x"})):
                with mock.patch("live_bot._alert"):
                    with mock.patch("live_bot._load_dotenv"):
                        with mock.patch("live_bot.apply_saved_telegram_env"):
                            buf = io.StringIO()
                            with redirect_stdout(buf):
                                code = ahc.main(["--quiet"])
        self.assertEqual(code, 1)
        self.assertIn("0/1 каналов живы", buf.getvalue())

    def test_main_full_report_prints_channels(self):
        with self._patch_env(ENV_WEBHOOK):
            with mock.patch("requests.post", return_value=FakeResp(204)):
                with mock.patch("live_bot._alert"):
                    with mock.patch("live_bot._load_dotenv"):
                        with mock.patch("live_bot.apply_saved_telegram_env"):
                            buf = io.StringIO()
                            with redirect_stdout(buf):
                                code = ahc.main([])
        self.assertEqual(code, 0)
        out = buf.getvalue()
        self.assertIn("ПРОВЕРКА КАНАЛА АЛЕРТОВ", out)
        self.assertIn("ДОСТАВЛЕНО", out)

    def test_main_env_load_failure_is_best_effort(self):
        with self._patch_env(ENV_WEBHOOK):
            with mock.patch("requests.post", return_value=FakeResp(204)):
                with mock.patch("live_bot._alert"):
                    with mock.patch("live_bot._load_dotenv",
                                    side_effect=RuntimeError("сбой")):
                        with mock.patch("live_bot.apply_saved_telegram_env",
                                        side_effect=RuntimeError("сбой")):
                            buf = io.StringIO()
                            with redirect_stdout(buf):
                                code = ahc.main(["--quiet"])
        self.assertEqual(code, 0)


if __name__ == "__main__":
    unittest.main()
