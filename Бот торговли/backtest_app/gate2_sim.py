# -*- coding: utf-8 -*-
"""Симуляция Gate 2: «что показал бы Журнал бумаги, если бы мы торговали
рекомендованную конфигурацию (Reversal, 5 пар, 1h, trendrsi=50) последние
60 дней». Бэктест берётся с живого сервера, сделки конвертируются в формат
журнала и прогоняются через ТЕ ЖЕ функции, что и вкладка «Журнал бумаги»
(paper_metrics -> monte_carlo_corridor -> paper_gate_checklist).

Использование:
  python gate2_sim.py                          # сервер на 127.0.0.1:5050
  python gate2_sim.py http://127.0.0.1:5000    # другой адрес/порт
"""
import json
import sys
import urllib.request
import urllib.parse
from datetime import UTC, datetime

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

import app  # переиспользуем функции журнала

# Сервер по умолчанию: 127.0.0.1:5050 (как у smoke_test.py). Можно передать
# другой адрес/порт аргументом: python gate2_sim.py http://127.0.0.1:5000
DEFAULT_HOST = "http://127.0.0.1:5050"
HOST = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else DEFAULT_HOST
BASE = HOST + "/api/portfolio"
SYMBOLS = "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,DOGEUSDT"
PARAMS = dict(symbols=SYMBOLS, interval="1h", limit="1000", strategy="reversal",
              rsiperiod="14", oversold="30", exitrsi="70", volfilt="20",
              volfm="1.0", risk="2", stop="3", trendrsi="50",
              balance="1000", fee="0.1", slip="0.05",
              start="2026-06-02", end="2026-08-01")


def fetch():
    with urllib.request.urlopen(BASE + "?" + urllib.parse.urlencode(PARAMS),
                                timeout=280) as r:
        return json.loads(r.read().decode())


def to_journal_trades(trades):
    """Пары BUY->SELL по каждой паре -> сделки журнала (дата, вход, выход)."""
    by_sym = {}
    for t in trades:
        by_sym.setdefault(t["symbol"], []).append(t)
    journal = []
    for sym, lst in by_sym.items():
        buy = None
        for t in lst:
            if t["type"] == "BUY":
                buy = t
            elif buy is not None and t["type"].startswith("SELL"):
                date = datetime.fromtimestamp(t["time"] / 1000, UTC).strftime("%Y-%m-%d")
                journal.append({"date": date, "symbol": sym,
                                "entry": buy["price"], "exit": t["price"]})
                buy = None
    return sorted(journal, key=lambda x: x["date"])


def main():
    d = fetch()
    if "error" in d:
        print("API error:", d["error"]); return
    trades = d["trades"]
    journal = to_journal_trades(trades)
    print("Закрытых сделок в бэктесте: %d, в журнал попало: %d" %
          (len([t for t in trades if "pnl" in t]), len(journal)))

    balance = 1000.0
    fee = 0.1
    metrics = app.paper_metrics(journal, starting_balance=balance, fee_pct=fee)
    if "error" in metrics:
        print("metrics error:", metrics["error"]); return
    pnl = metrics["pnl_pcts"]
    corridor = app.monte_carlo_corridor(pnl, starting_balance=balance)
    p10_breach = False
    if corridor:
        eq = metrics["equity_curve"]
        for i, p10 in enumerate(corridor["10"]):
            if i + 1 < len(eq) and eq[i + 1] < p10:
                p10_breach = True
                break
    window_probs = []
    if len(pnl) >= 5:
        for start in range(0, len(pnl), 20):
            window = pnl[start:start + 20]
            if len(window) < 5:
                continue
            wmc = app.monte_carlo_trades([{"pnl_pct": p} for p in window],
                                         starting_balance=balance,
                                         iterations=1000)
            if "error" not in wmc:
                window_probs.append(wmc["prob_profit_pct"])
    gates = app.paper_gate_checklist(metrics, corridor, len(pnl), p10_breach,
                                     window_probs, False, False)

    print("\n=== МЕТРИКИ (как в журнале) ===")
    for k in ("total_return_pct", "final_balance", "total_trades", "wins",
              "win_rate_pct", "avg_trade_pct", "profit_factor",
              "max_drawdown_pct", "profitable_weeks", "total_weeks",
              "worst_week_pct"):
        print("  %-22s %s" % (k, metrics.get(k)))
    print("  p10_breach: %s" % p10_breach)
    print("")
    print("!!! ВАЖНО (методология): журнал считает P&L от ПОЛНОГО"
          " баланса на каждую сделку (цена входа/выхода), а бэктест —"
          " с риск-размером позиции (2% риска, стоп 3%). Поэтому"
          " доходность и просадка здесь ЗАВЫШЕНЫ против реальной"
          " бумаги: журнал +71,5% / -15,4%, риск-бэктест +5,26% /"
          " -3,35%. Вердикт Gate 2 от этого не меняется (32 < 40).")
    print("  window_probs: %s" % [round(p, 1) for p in window_probs])
    print("  final >= p25 MC: %.0f >= %.0f ? %s" %
          (metrics["final_balance"], corridor["25"][-1],
           metrics["final_balance"] >= corridor["25"][-1]))

    print("\n=== GATE 2 ===")
    for item in gates["gate2"]:
        mark = "PASS" if item["passed"] else "FAIL"
        print("  [%s] %-40s факт: %-14s порог: %s" %
              (mark, item["label"], item["value"], item["threshold"]))
    print("\nGate 2 пройден: %s" % gates["gate2_passed"])
    print("Вердикт: %s" % gates["verdict"])


if __name__ == "__main__":
    main()
