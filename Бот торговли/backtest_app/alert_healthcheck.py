# -*- coding: utf-8 -*-
"""alert_healthcheck.py - проверка, что канал доставки алертов ЖИВ.

Раз в день (из Планировщика/CI) скрипт делает две вещи:

  1. шлёт РЕАЛЬНЫЙ тестовый алерт через live_bot._alert - ровно тем путём,
     которым бот шлёт алерты о сделках, сбоях и провалах failure_sim
     (вебхук LIVE_BOT_WEBHOOK_URL и/или Telegram LIVE_BOT_TELEGRAM_TOKEN +
     LIVE_BOT_TELEGRAM_CHAT_ID);
  2. НЕЗАВИСИМО проверяет каждый настроенный канал реальным HTTP-запросом
     (вебхук - POST и проверка статуса ответа; Telegram - sendMessage и
     проверка ok=true в ответе API), потому что live_bot._alert best-effort
     и молча проглатывает ошибки: по самому боту нельзя понять, доходят ли
     алерты на самом деле.

Отчёт показывает по каждому каналу: настроен / ДОСТАВЛЕНО / СБОЙ (причина).
Код возврата: 0 - все настроенные каналы доставили; 1 - сбой канала или ни
один канал не настроен (для Планировщика/CI).

Запуск:
  python alert_healthcheck.py            # полный отчёт
  python alert_healthcheck.py --quiet    # одна строка итога (для Планировщика)

Настройки берутся из .env и сохранённых во вкладке «Telegram» дашборда
(как в live_bot.main) - работает из-под Планировщика с чистым окружением.
"""

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import requests  # noqa: E402

import live_bot  # noqa: E402

TELEGRAM_API = "https://api.telegram.org/bot%s/sendMessage"


def configured_channels():
    """Имена настроенных каналов алертов: 'webhook', 'telegram' (или [])."""
    channels = []
    if os.environ.get("LIVE_BOT_WEBHOOK_URL", "").strip():
        channels.append("webhook")
    token = os.environ.get("LIVE_BOT_TELEGRAM_TOKEN", "").strip()
    chat_id = os.environ.get("LIVE_BOT_TELEGRAM_CHAT_ID", "").strip()
    if token and chat_id:
        channels.append("telegram")
    return channels


def verify_webhook(message):
    """Проверяет вебхук: POST тестового сообщения, ожидаем статус < 400.

    Discord/Slack отвечают 204/200; Slack при ошибке возвращает 200 с
    телом {"ok": false} - ловим и этот случай. Возвращает (ok, detail).
    """
    url = os.environ.get("LIVE_BOT_WEBHOOK_URL", "").strip()
    field = os.environ.get("LIVE_BOT_WEBHOOK_FIELD", "content").strip() or "content"
    if not url:
        return False, "LIVE_BOT_WEBHOOK_URL не задан"
    try:
        resp = requests.post(url, json={field: message}, timeout=10)
        ok = resp.status_code < 400
        detail = "HTTP %d" % resp.status_code
        if resp.status_code == 200 and ok:
            try:
                body = resp.json()
            except Exception:
                body = None
            if isinstance(body, dict) and body.get("ok") is False:
                ok = False
                detail += " (ok=false в теле ответа)"
        return ok, detail
    except Exception as e:  # noqa: BLE001 - проверка должна пережить сбой
        return False, "сбой: %s" % e


def verify_telegram(message):
    """Проверяет Telegram: sendMessage, ожидаем HTTP 200 и ok=true.

    Плохой токен/chat_id -> HTTP 400/401 с ok=false и description - причину
    показываем в отчёте. Возвращает (ok, detail).
    """
    token = os.environ.get("LIVE_BOT_TELEGRAM_TOKEN", "").strip()
    chat_id = os.environ.get("LIVE_BOT_TELEGRAM_CHAT_ID", "").strip()
    if not (token and chat_id):
        return False, "LIVE_BOT_TELEGRAM_TOKEN / CHAT_ID не заданы"
    try:
        resp = requests.post(TELEGRAM_API % token,
                             json={"chat_id": chat_id, "text": message,
                                   "disable_web_page_preview": True},
                             timeout=10)
        try:
            data = resp.json()
        except Exception:
            data = {}
        ok = resp.status_code == 200 and data.get("ok") is True
        ok_str = str(data.get("ok")).lower()
        detail = "HTTP %d, ok=%s" % (resp.status_code, ok_str)
        if data.get("description"):
            detail += " (%s)" % data["description"]
        return ok, detail
    except Exception as e:  # noqa: BLE001
        return False, "сбой: %s" % e


def default_test_message():
    """Текст тестового алерта с меткой времени (UTC)."""
    return ("🩺 Skoll: тестовый алерт канала, %s UTC - если вы это видите, "
            "доставка работает." % time.strftime("%Y-%m-%d %H:%M", time.gmtime()))


def run_healthcheck(message=None):
    """Полный прогон: тестовый алерт через live_bot._alert + независимая
    проверка каждого настроенного канала. Возвращает (report, exit_code).

    report: список dict {channel, ok, detail}; exit_code 0/1.
    """
    if message is None:
        message = default_test_message()
    channels = configured_channels()
    report = []
    if not channels:
        return report, 1
    # 1) Реальный тестовый алерт РОВНО тем путём, которым бот шлёт алерты
    #    (вебхук + Telegram, best-effort - ошибки внутри проглатываются).
    try:
        live_bot._alert(message)
    except Exception:  # noqa: BLE001 - как failure_sim.notify_failures
        pass
    # 2) Независимая проверка каждого канала: бот не сообщает об ошибках
    #    доставки, поэтому проверяем сами, с проверкой HTTP-ответа.
    for channel in channels:
        if channel == "webhook":
            ok, detail = verify_webhook(message)
        else:
            ok, detail = verify_telegram(message)
        report.append({"channel": channel, "ok": ok, "detail": detail})
    exit_code = 0 if all(r["ok"] for r in report) else 1
    return report, exit_code


def print_report(report, message):
    print("ПРОВЕРКА КАНАЛА АЛЕРТОВ (реальная доставка)")
    print("=" * 60)
    print("Тестовое сообщение: %s" % message)
    if not report:
        print("⚠️ НИ ОДИН КАНАЛ НЕ НАСТРОЕН: задайте LIVE_BOT_WEBHOOK_URL и/или")
        print("   LIVE_BOT_TELEGRAM_TOKEN + LIVE_BOT_TELEGRAM_CHAT_ID (вкладка")
        print("   «Telegram» в дашборде или .env). Алерты бота никуда не доходят.")
        return
    for r in report:
        mark = "✅ ДОСТАВЛЕНО" if r["ok"] else "❌ СБОЙ"
        verdict = "канал жив" if r["ok"] else "проверьте настройки"
        print("  [%s] %s: %s - %s" % (mark, r["channel"], r["detail"], verdict))
    print("=" * 60)
    ok = sum(1 for r in report if r["ok"])
    print("Итог: %d/%d каналов доставили" % (ok, len(report)))


def main(argv=None):
    ap = argparse.ArgumentParser(description="Проверка живости канала алертов")
    ap.add_argument("--quiet", action="store_true",
                    help="печатать только итог (для Планировщика)")
    ap.add_argument("--message", default=None,
                    help="текст тестового алерта (по умолчанию автогенерируется)")
    args = ap.parse_args(argv)

    # Подхват .env и настроек Telegram из дашборда - как в live_bot.main:
    # из-под Планировщика окружение чистое, а ключи лежат в .env/БД.
    try:
        live_bot._load_dotenv()
    except Exception:
        pass
    try:
        live_bot.apply_saved_telegram_env()
    except Exception:
        pass

    message = args.message or default_test_message()
    report, exit_code = run_healthcheck(message)
    if args.quiet:
        if not report:
            print("alert_healthcheck: каналы не настроены (exit 1)")
        else:
            ok = sum(1 for r in report if r["ok"])
            print("alert_healthcheck: %d/%d каналов живы (exit %d)"
                  % (ok, len(report), exit_code))
    else:
        print_report(report, message)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
