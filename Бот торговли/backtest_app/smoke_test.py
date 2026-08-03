# -*- coding: utf-8 -*-
"""Смоук-тест живого сервера.

Одной командой проверяет, что все эндпоинты дашборда работают:
- главная страница;
- бэктест всех 4 стратегий (sma, chaos, donchian, reversal);
- портфельный бэктест (включая новый RSI-фильтр тренда);
- walk-forward (одиночный и портфельный);
- Monte Carlo (одиночный и портфельный).

Требует: запущенный сервер и доступ в интернет (данные свежие с Binance).

Запуск:
    python smoke_test.py                     # по умолчанию http://127.0.0.1:5050
    python smoke_test.py http://127.0.0.1:5000

Код возврата: 0 = всё работает, 1 = хотя бы одна проверка упала.
"""
import os
import sys

import requests

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5050"
TIMEOUT = 120
# Пароль дашборда (DASH_PASSWORD). Если задан — сначала логинимся, иначе
# считаем, что сервер запущен без авторизации (режим разработки).
DASH_PASSWORD = os.environ.get("DASH_PASSWORD", "")

SESSION = requests.Session()

CHECKS = []


def check(name, url, expect_keys=(), expect_status=200):
    """Регистрирует проверку: GET url, ожидаем статус и ключи в JSON."""
    CHECKS.append((name, url, expect_keys, expect_status))


# --- Главная страница -------------------------------------------------------
check("Главная страница", f"{BASE}/")

# --- Одиночные стратегии: HTTP 200 + наличие stats ---------------------------
for st in ("sma", "chaos", "donchian", "reversal"):
    check(f"Бэктест {st}",
          f"{BASE}/api/backtest?symbol=BTCUSDT&interval=1h&limit=500"
          f"&strategy={st}&balance=1000&fee=0.1&slip=0.05",
          expect_keys=("stats",))

# --- Портфель (включая RSI-фильтр тренда) ------------------------------------
check("Портфель reversal+trendrsi",
      f"{BASE}/api/portfolio?symbols=BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,DOGEUSDT"
      f"&interval=1h&limit=500&strategy=reversal&rsiperiod=14&oversold=30"
      f"&exitrsi=70&volfm=1.0&trendrsi=50&balance=1000&fee=0.1&slip=0.05",
      expect_keys=("stats",))

# --- Walk-forward: одиночный и портфельный (нужно train + 2*test баров) ------
check("Walk-forward sma (BTC 4h)",
      f"{BASE}/api/walkforward?symbol=BTCUSDT&interval=4h&limit=500"
      f"&train=200&test=80&strategy=sma&balance=1000",
      expect_keys=("summary",))

check("Портфельный walk-forward",
      f"{BASE}/api/portfolio_walkforward?symbols=BTCUSDT,ETHUSDT"
      f"&interval=1h&limit=500&train=200&test=80&strategy=reversal&balance=1000",
      expect_keys=("summary",))

# --- Monte Carlo: одиночный и портфельный ------------------------------------
# MC требует >= 5 сделок. Chaos на 1500 свечах даёт десятки сделок;
# портфельный MC на 5 парах — тоже достаточно.
check("Monte Carlo chaos (BTC 1h, 1500 св.)",
      f"{BASE}/api/montecarlo?symbol=BTCUSDT&interval=1h&limit=1500"
      f"&strategy=chaos&iterations=500&balance=1000",
      expect_keys=("median_final_balance",))

# --- Журнал бумажной торговли: состояние + CRUD-круговорот (добавить/
# состояние/удалить по id — без paper_clear, чтобы не стереть журнал).
check("Журнал: состояние (пустой)",
      f"{BASE}/api/paper_state?balance=1000&fee=0.1",
      expect_keys=("gates",))

check("Портфельный Monte Carlo (5 пар)",
      f"{BASE}/api/portfolio_montecarlo?symbols=BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,DOGEUSDT"
      f"&interval=1h&limit=500&strategy=reversal&rsiperiod=14&oversold=30"
      f"&exitrsi=70&volfm=1.0&trendrsi=50&iterations=500&balance=1000"
      f"&fee=0.1&slip=0.05",
      expect_keys=("median_final_balance",))


def check_paper_journal():
    """Проверяет эндпоинты журнала бумажной торговли:
    добавить сделку -> состояние -> удалить. /api/paper_clear не
    вызывается: он стирает весь журнал, включая реальные сделки
    пользователя. Удаление по id не оставляет следов."""
    try:
        # Считаем сделки ДО добавления тестовой, чтобы проверка работала
        # и на непустом журнале пользователя (сравниваем до/после).
        r0 = SESSION.get(f"{BASE}/api/paper_state?balance=1000&fee=0.1",
                          timeout=TIMEOUT)
        if r0.status_code != 200 or "metrics" not in r0.json():
            return False, "состояние журнала (до): HTTP %s" % r0.status_code
        before = r0.json()["metrics"]["total_trades"] if r0.json()["metrics"] else 0
        r = SESSION.post(f"{BASE}/api/paper_trade", timeout=TIMEOUT, json={
            "date": "2030-01-01", "symbol": "BTCUSDT",
            "entry": 100.0, "exit": 101.0, "signal": 100.0, "latency": 5})
        if r.status_code != 200 or not r.json().get("ok"):
            return False, "добавить сделку: HTTP %s" % r.status_code
        trade_id = r.json().get("id")
        r = SESSION.get(f"{BASE}/api/paper_state?balance=1000&fee=0.1",
                         timeout=TIMEOUT)
        if r.status_code != 200 or "metrics" not in r.json():
            return False, "состояние журнала (после): HTTP %s" % r.status_code
        if r.json()["metrics"]["total_trades"] != before + 1:
            return False, "после добавления сделок должно стать на 1 больше"
        r = SESSION.post(f"{BASE}/api/paper_delete", timeout=TIMEOUT,
                          json={"id": trade_id})
        if r.status_code != 200 or not r.json().get("ok"):
            return False, "удалить сделку: HTTP %s" % r.status_code
        return True, ""
    except requests.RequestException as e:
        return False, str(e)


def login():
    """Авторизуется в дашборде, если задан DASH_PASSWORD."""
    if not DASH_PASSWORD:
        return True
    try:
        r = SESSION.post(f"{BASE}/api/login", timeout=TIMEOUT,
                         json={"password": DASH_PASSWORD})
        if r.status_code != 200:
            print(f"[FAIL] Вход в дашборд: HTTP {r.status_code} {r.text[:120]}")
            return False
        return True
    except requests.RequestException as e:
        print(f"[FAIL] Вход в дашборд: {e}")
        return False


def run():
    failures = []
    print(f"Смоук-тест живого сервера: {BASE}")
    print("-" * 64)
    if not login():
        return 1
    if DASH_PASSWORD:
        print("[PASS] Авторизация дашборда")
    else:
        print("[NOTE] DASH_PASSWORD не задан. Если сервер требует авторизацию, проверки вернут 401. Запустите смоук с паролем сервера:")
        print("    set DASH_PASSWORD=ваш_пароль && python smoke_test.py")
    print("-" * 64)
    paper_ok, paper_err = check_paper_journal()
    if not paper_ok:
        failures.append(f"Журнал бумаги ({paper_err})")
    print(f"[{'PASS' if paper_ok else 'FAIL'}] Журнал бумаги"
          + (f": {paper_err}" if not paper_ok else " (добавить/состояние/удалить)"))
    for name, url, keys, status in CHECKS:
        try:
            r = SESSION.get(url, timeout=TIMEOUT)
            ok = r.status_code == status
            detail = f"HTTP {r.status_code}"
            if ok and keys:
                try:
                    data = r.json()
                    missing = [k for k in keys if k not in data]
                    ok = not missing
                    detail += ", поля OK" if ok else f", нет полей: {missing}"
                except ValueError:
                    ok = False
                    detail += ", ответ не JSON"
            tag = "PASS" if ok else "FAIL"
            print(f"[{tag}] {name}: {detail}")
            if not ok:
                if r.status_code == 401 and not DASH_PASSWORD:
                    detail += " (сервер требует авторизацию — задайте DASH_PASSWORD)"
                failures.append(name)
        except requests.RequestException as e:
            print(f"[FAIL] {name}: {e}")
            failures.append(name)
    print("-" * 64)
    if failures:
        print(f"ПРОВАЛЕНО {len(failures)}/{len(CHECKS)}: "
              f"{', '.join(failures)}")
        return 1
    print(f"ВСЁ ОК: {len(CHECKS)}/{len(CHECKS)} проверок прошло.")
    return 0


if __name__ == "__main__":
    sys.exit(run())
