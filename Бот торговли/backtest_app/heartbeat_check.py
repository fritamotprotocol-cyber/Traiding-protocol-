# -*- coding: utf-8 -*-
"""heartbeat_check.py — сторож «мёртвой руки» для live_bot.py.

live_bot.py обновляет файл live_bot.heartbeat в конце КАЖДОГО цикла. Этот
скрипт — НЕЗАВИСИМЫЙ процесс: если сам бот упал, завис или его убила ОС,
бот физически не может никого предупредить (алерты шлются ИЗНУТРИ него).
Поэтому проверку должен делать кто-то снаружи, запускаемый ОС по расписанию
(cron / Планировщик задач Windows), а не сам бот.

Использование:
    python heartbeat_check.py                     # разовая проверка
    python heartbeat_check.py --max-age 20         # допуск в минутах (по
                                                     # умолчанию 20 — с
                                                     # запасом от --watch N)

Код возврата: 0 — бот жив (heartbeat свежий), 1 — бот молчит дольше
допустимого или файл вообще отсутствует. Удобно дергать по cron и
реагировать на ненулевой код (например, слать алерт или перезапускать бота).

Настройка cron (каждые 10 минут, Linux):
    */10 * * * * cd /path/to/bot && python heartbeat_check.py --max-age 20

Планировщик заданий Windows: создайте задачу с триггером "повторять
каждые 10 минут", действие — запуск python.exe с этим скриптом.

Алерт при обнаружении проблемы шлётся через ту же переменную окружения
LIVE_BOT_WEBHOOK_URL, что и у live_bot.py (тот же вебхук, тот же формат).
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import live_bot  # noqa: E402 — переиспользуем _alert и HEARTBEAT_FILE


def check(max_age_min=20, heartbeat_file=None):
    """Возвращает (ok: bool, message: str)."""
    path = heartbeat_file or live_bot.HEARTBEAT_FILE
    if not os.path.exists(path):
        return False, ("Файл heartbeat (%s) не найден — бот ни разу не "
                       "отчитался о цикле, либо ещё не запускался." % path)
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError) as e:
        return False, "Не удалось прочитать heartbeat: %s" % e
    ts = data.get("ts")
    if ts is None:
        return False, "Heartbeat повреждён: нет поля ts"
    age_sec = time.time() - ts
    age_min = age_sec / 60.0
    if data.get("kill_switch"):
        # Бот сам остановился из-за kill-switch — это НЕ авария, не алертим.
        return True, ("Бот остановлен через kill-switch (штатно), "
                      "heartbeat %.1f мин назад" % age_min)
    if age_min > max_age_min:
        mode = data.get("mode", "?")
        positions = data.get("open_positions", "?")
        return False, ("Бот НЕ отчитывался %.1f мин (допуск %d мин)! "
                       "Последний известный режим: %s, открытых позиций: %s. "
                       "Процесс мог упасть или зависнуть — проверьте вручную."
                       % (age_min, max_age_min, mode, positions))
    return True, "Бот жив, heartbeat %.1f мин назад" % age_min


def main():
    ap = argparse.ArgumentParser(description="Сторож heartbeat live_bot.py")
    ap.add_argument("--max-age", type=float, default=20,
                    help="допустимый возраст heartbeat в минутах "
                         "(по умолчанию 20 — с запасом от --watch N)")
    ap.add_argument("--heartbeat-file", default=None)
    ap.add_argument("--quiet", action="store_true",
                    help="не печатать в консоль при успехе (для cron)")
    args = ap.parse_args()

    ok, message = check(args.max_age, args.heartbeat_file)
    if ok:
        if not args.quiet:
            print("[OK] %s" % message)
        sys.exit(0)
    print("[ПРОБЛЕМА] %s" % message)
    live_bot._alert("heartbeat_check: %s" % message)
    sys.exit(1)


if __name__ == "__main__":
    main()
