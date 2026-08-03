# -*- coding: utf-8 -*-
"""install_services.py — установка live_bot.py + heartbeat_check.py как задач
Планировщика заданий Windows (schtasks) с автоперезапуском при падении.

Почему Планировщик заданий, а не `sc create`:
  - `sc create` требует, чтобы процесс был НАСТОЯЩЕЙ службой Windows
    (Python-скрипт службой не является — нужен NSSM/srvany);
  - Планировщик умеет из коробки: автозапуск при входе в Windows,
    перезапуск при падении (RestartOnFailure), запуск по расписанию
    (сторож каждые 10 минут) — без установки сторонних программ и
    без прав администратора.

Создаются две задачи:
  SkollLiveBot    — запускает run_live_bot.bat (генерируется здесь):
                    python live_bot.py --mode testnet --watch 15, лог в
                    live_bot.log. Запуск при входе в систему, перезапуск
                    через 1 минуту при падении (до 3 раз).
  SkollHeartbeat  — каждые 10 минут запускает heartbeat_check.bat
                    (сторож «мёртвой руки», шлёт алерт на LIVE_BOT_WEBHOOK_URL).

Использование (из папки backtest_app):
  python install_services.py                  # установить (режим testnet)
  python install_services.py --mode paper     # бумага
  python install_services.py --mode real      # реальный счёт (осторожно!)
  python install_services.py --watch 30       # интервал цикла 30 минут
  python install_services.py --status         # состояние задач
  python install_services.py --uninstall      # удалить задачи
  python install_services.py --dry-run        # только показать команды

Перед установкой заполните .env (см. .env.example): ключи Binance и
LIVE_BOT_WEBHOOK_URL — live_bot.py сам подхватит их при старте (функция
_load_dotenv), потому что в сессии Планировщика окружение чистое.

Это НЕ финансовая рекомендация. Реальная торговля рискованна.
"""

import argparse
import os
import subprocess
import sys
import tempfile
import xml.sax.saxutils as sax

TASK_BOT = "SkollLiveBot"
TASK_HEARTBEAT = "SkollHeartbeat"
RUNNER_BAT = "run_live_bot.bat"
HEARTBEAT_BAT = "heartbeat_check.bat"
LOG_FILE = "live_bot.log"


def project_dir():
    """Папка, где лежит этот скрипт (и весь проект)."""
    return os.path.dirname(os.path.abspath(__file__))


def make_run_bat(project, mode="testnet", watch=15):
    """Генерирует run_live_bot.bat: cd в папку, запуск бота, лог в файл.

    Отдельный .bat нужен, потому что у задачи Планировщика нет видимого
    stdout — весь вывод бота уходит в live_bot.log рядом с проектом.
    """
    lines = [
        "@echo off",
        'cd /d "%~dp0"',
        "python live_bot.py --mode %s --watch %d >> %s 2>&1"
        % (mode, watch, LOG_FILE),
    ]
    path = os.path.join(project, RUNNER_BAT)
    with open(path, "w", encoding="utf-8") as f:
        f.write("\r\n".join(lines) + "\r\n")
    return path


def bot_task_xml(project, runner_bat):
    """XML задачи SkollLiveBot: вход в Windows + автоперезапуск при падении.

    schtasks /Create /XML требует файл в кодировке UTF-16 — пишем его так же.
    """
    command = sax.escape(runner_bat)
    workdir = sax.escape(project)
    return ('<?xml version="1.0" encoding="UTF-16"?>\n'
            '<Task version="1.2" '
            'xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">\n'
            '  <RegistrationInfo>\n'
            '    <Description>Skoll Trading - торговый бот live_bot.py '
            '(автоперезапуск при падении)</Description>\n'
            '    <URI>\\SkollLiveBot</URI>\n'
            '  </RegistrationInfo>\n'
            '  <Triggers>\n'
            '    <LogonTrigger>\n'
            '      <Enabled>true</Enabled>\n'
            '    </LogonTrigger>\n'
            '  </Triggers>\n'
            '  <Principals>\n'
            '    <Principal id="Author">\n'
            '      <LogonType>InteractiveToken</LogonType>\n'
            '      <RunLevel>LeastPrivilege</RunLevel>\n'
            '    </Principal>\n'
            '  </Principals>\n'
            '  <Settings>\n'
            '    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>\n'
            '    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>\n'
            '    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>\n'
            '    <AllowHardTerminate>true</AllowHardTerminate>\n'
            '    <StartWhenAvailable>true</StartWhenAvailable>\n'
            '    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>\n'
            '    <IdleSettings>\n'
            '      <StopOnIdleEnd>false</StopOnIdleEnd>\n'
            '      <RestartOnIdle>false</RestartOnIdle>\n'
            '    </IdleSettings>\n'
            '    <AllowStartOnDemand>true</AllowStartOnDemand>\n'
            '    <Enabled>true</Enabled>\n'
            '    <Hidden>false</Hidden>\n'
            '    <RunOnlyIfIdle>false</RunOnlyIfIdle>\n'
            '    <WakeToRun>false</WakeToRun>\n'
            '    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>\n'
            '    <Priority>7</Priority>\n'
            '    <RestartOnFailure>\n'
            '      <Interval>PT1M</Interval>\n'
            '      <Count>3</Count>\n'
            '    </RestartOnFailure>\n'
            '  </Settings>\n'
            '  <Actions Context="Author">\n'
            '    <Exec>\n'
            '      <Command>%s</Command>\n'
            '      <WorkingDirectory>%s</WorkingDirectory>\n'
            '    </Exec>\n'
            '  </Actions>\n'
            '</Task>\n' % (command, workdir))


def _schtasks(args, dry_run=False):
    """Запускает schtasks.exe; возвращает (код, stdout, stderr).

    При dry_run печатает команду и возвращает (0, "", "").
    """
    cmd = ["schtasks"] + args
    if dry_run:
        print("  [dry-run] " + " ".join('"%s"' % a if " " in a else a
                                        for a in cmd))
        return (0, "", "")
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        return (proc.returncode, proc.stdout, proc.stderr)
    except FileNotFoundError:
        return (127, "", "schtasks не найден - нужен Windows")
    except subprocess.TimeoutExpired:
        return (124, "", "schtasks превысил таймаут")


def install(mode="testnet", watch=15, dry_run=False, project=None):
    """Создаёт обе задачи. Возвращает {имя_задачи: (код, out, err)}."""
    project = project or project_dir()
    runner_bat = make_run_bat(project, mode=mode, watch=watch)
    results = {}

    # 1) Бот: XML с LogonTrigger + RestartOnFailure
    xml_text = bot_task_xml(project, runner_bat)
    fd, xml_path = tempfile.mkstemp(suffix=".xml", prefix="skoll_")
    try:
        with os.fdopen(fd, "w", encoding="utf-16") as f:
            f.write(xml_text)
        code, out, err = _schtasks(["/Create", "/F", "/TN", TASK_BOT,
                                    "/XML", xml_path], dry_run=dry_run)
    finally:
        if os.path.exists(xml_path):
            os.unlink(xml_path)
    results[TASK_BOT] = (code, out, err)

    # 2) Сторож: каждые 10 минут heartbeat_check.bat (свои флаги --max-age
    #    и --quiet уже захардкожены в самом .bat, поэтому в /TR их не дублируем)
    hb_bat = os.path.join(project, HEARTBEAT_BAT)
    code, out, err = _schtasks(["/Create", "/F", "/TN", TASK_HEARTBEAT,
                                "/SC", "MINUTE", "/MO", "10", "/TR",
                                '"%s"' % hb_bat],
                               dry_run=dry_run)
    results[TASK_HEARTBEAT] = (code, out, err)
    return results


def uninstall(dry_run=False):
    """Удаляет обе задачи. Возвращает {имя_задачи: (код, out, err)}."""
    results = {}
    for task in (TASK_BOT, TASK_HEARTBEAT):
        code, out, err = _schtasks(["/Delete", "/F", "/TN", task],
                                   dry_run=dry_run)
        results[task] = (code, out, err)
    return results


def status(dry_run=False):
    """Состояние обеих задач. Возвращает {имя_задачи: (код, out, err)}."""
    results = {}
    for task in (TASK_BOT, TASK_HEARTBEAT):
        code, out, err = _schtasks(["/Query", "/TN", task, "/FO", "LIST"],
                                   dry_run=dry_run)
        results[task] = (code, out, err)
    return results


def _report(results, label):
    print("\n%s" % label)
    for task, (code, out, err) in results.items():
        if code == 0:
            print("  [OK]   %s" % task)
        else:
            detail = (err or out or "").strip()
            print("  [FAIL] %s: %s" % (task, detail))
    return 0 if all(code == 0 for code, _, _ in results.values()) else 1


def main(argv=None):
    ap = argparse.ArgumentParser(
        description="Установка live_bot.py + heartbeat_check.py как задач "
                    "Планировщика Windows")
    ap.add_argument("--mode", choices=["paper", "testnet", "real"],
                    default="testnet",
                    help="режим бота (по умолчанию testnet)")
    ap.add_argument("--watch", type=int, default=15,
                    help="интервал цикла бота в минутах (по умолчанию 15)")
    ap.add_argument("--status", action="store_true",
                    help="показать состояние задач")
    ap.add_argument("--uninstall", action="store_true",
                    help="удалить задачи")
    ap.add_argument("--dry-run", action="store_true",
                    help="только показать команды, ничего не менять")
    args = ap.parse_args(argv)

    if os.name != "nt":
        print("Этот инструмент работает только на Windows (schtasks). "
              "На Linux используйте systemd-шаблоны из проекта: "
              "live_bot.service, heartbeat_check.service/.timer.")
        return 1

    if args.status:
        return _report(status(dry_run=args.dry_run),
                       "Состояние задач Планировщика:")
    if args.uninstall:
        return _report(uninstall(dry_run=args.dry_run),
                       "Удаление задач:")
    return _report(install(mode=args.mode, watch=args.watch,
                           dry_run=args.dry_run),
                   "Создание задач Планировщика Windows:")


if __name__ == "__main__":
    sys.exit(main())
