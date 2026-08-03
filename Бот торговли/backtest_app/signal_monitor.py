# -*- coding: utf-8 -*-
"""signal_monitor.py — живой монитор сигналов Reversal для бумажной торговли.

Каждый запуск (или каждые N минут в режиме --watch) тянет свежие свечи с
Binance по 5 парам, пересчитывает рекомендованную конфигурацию Reversal
(trendrsi=50, RSI 14/30/70, волатильность x1.0, стоп 3%) и печатает для
каждой пары, что делать:

  ОТКРЫТЬ    — свежий сигнал на последнем закрытом баре: вход по open
                следующего бара, цена-ориентир и стоп-лосс.
  ДЕРЖАТЬ    — стратегия уже в позиции: цена входа, текущая цена, P&L,
                уровень стоп-лосса.
  ЗАКРЫТО    — позиция была закрыта на последнем закрытом баре
                (сигнал / стоп-лосс / тейк-профит).
  НЕТ СИГНАЛА — позиций нет, сигнала нет — ждём.

Использование:
  python signal_monitor.py                         # разовый отчёт
  python signal_monitor.py --watch 15              # обновлять каждые 15 минут
  python signal_monitor.py --symbols BTCUSDT,ETHUSDT
  python signal_monitor.py --interval 15m --limit 500

Это НЕ торговый бот: ничего не покупает и не продаёт. Только сигналы для
ручной бумажной торговли — сделки вносите в «Журнал бумаги» дашборда.
Требуется доступ к Binance (данные свежие, кэшируются в klines_cache.db).
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import app  # noqa: E402  — переиспользуем проверенную логику дашборда

SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "DOGEUSDT"]
INTERVAL = "1h"
LIMIT = 300

# Рекомендованная конфигурация бумажной торговли (из плана 60 дней)
PARAMS = dict(
    rsi_period=14, oversold=30, exit_rsi=70,
    vol_filter_period=20, vol_filter_mult=1.0,
    trend_rsi_period=50, risk_pct=2.0,
    stop_mode="pct", stop_loss_pct=3.0,
    atr_period=14, atr_mult=3.0,
    take_profit_pct=0.0, trail_mult=0.0,
)

EXIT_REASON = {"stop": "стоп-лосс", "tp": "тейк-профит",
               "signal": "сигнал RSI", "end": "конец периода"}

def _entry_signal_at(closed, idx, params):
    """Есть ли сигнал входа на закрытом баре idx (копия логики Reversal).

    Сигнал: разворот RSI вверх через oversold + фильтр волатильности
    (ATR > множитель × средний ATR за период) + RSI-фильтр тренда (>= 40).
    """
    closes = [c["close"] for c in closed]
    rsi = app.compute_rsi(closes, params["rsi_period"])
    atr = app.compute_atr(closed, params["atr_period"])
    rsi_trend = (app.compute_rsi(closes, params["trend_rsi_period"])
                 if params["trend_rsi_period"] else None)
    if idx < 1 or rsi[idx] is None or rsi[idx - 1] is None:
        return False
    if not (rsi[idx - 1] < params["oversold"] and rsi[idx] >= params["oversold"]):
        return False
    if params["vol_filter_mult"] > 0:
        vf = params["vol_filter_period"]
        if idx < vf or any(v is None for v in atr[idx - vf:idx]):
            return False
        avg = sum(atr[idx - vf:idx]) / vf
        if atr[idx] <= params["vol_filter_mult"] * avg:
            return False
    if rsi_trend is not None:
        if rsi_trend[idx] is None or rsi_trend[idx] < 40:
            return False
    return True


def _stop_price(entry_price, atr_value, params):
    # Как в стратегии: если ATR недоступен, режим atr откатывается на %-стоп
    if params["stop_mode"] == "atr" and atr_value:
        return entry_price - params["atr_mult"] * atr_value
    return entry_price * (1 - params["stop_loss_pct"] / 100.0)


def decision_for_symbol(symbol, interval, limit, params, balance, fee, slip):
    """Структурированное решение по одной паре (для бота и монитора).

    Возвращает dict со state: OPEN / HOLD / CLOSED / NO_SIGNAL /
    ERROR / NO_DATA / LOW_BARS. Бот live_bot.py потребляет именно его.
    """
    try:
        candles = app.get_klines_cached(symbol, interval, limit=limit)
    except Exception as e:
        return {"symbol": symbol, "state": "ERROR", "message": str(e)}
    if not candles:
        return {"symbol": symbol, "state": "NO_DATA"}

    now_ms = int(time.time() * 1000)
    interval_ms = app.interval_to_ms(interval)
    # Последний бар Binance может быть ещё не закрыт — сигналы только по закрытым
    if candles[-1]["time"] + interval_ms > now_ms:
        closed, current = candles[:-1], candles[-1]["close"]
    else:
        closed, current = candles, candles[-1]["close"]
    if len(closed) < 60:
        return {"symbol": symbol, "state": "LOW_BARS", "bars": len(closed)}

    res = app.run_backtest_reversal(
        closed, starting_balance=balance,
        rsi_period=params["rsi_period"], oversold=params["oversold"],
        exit_rsi=params["exit_rsi"], risk_pct=params["risk_pct"],
        stop_loss_pct=params["stop_loss_pct"],
        take_profit_pct=params["take_profit_pct"],
        stop_mode=params["stop_mode"], atr_period=params["atr_period"],
        atr_mult=params["atr_mult"], trail_mult=params["trail_mult"],
        vol_filter_period=params["vol_filter_period"],
        vol_filter_mult=params["vol_filter_mult"],
        trend_ema_period=0, trend_rsi_period=params["trend_rsi_period"],
        fee_pct=fee, slippage_pct=slip, interval_ms=interval_ms)
    trades = res["trades"]
    last_idx = len(closed) - 1
    last_close = closed[-1]["close"]

    if trades and trades[-1]["type"].startswith("SELL"):
        last_sell = trades[-1]
        if last_sell.get("reason") == "end":
            # Симуляция держала позицию до конца периода -> стратегия в позиции
            buys = [t for t in trades if t["type"] == "BUY"]
            entry = buys[-1]["price"] if buys else last_close
            atr_now = app.compute_atr(closed, params["atr_period"])[last_idx]
            stop = _stop_price(entry, atr_now or 0, params)
            pnl_pct = (current / entry - 1) * 100 if entry else 0.0
            rsi14 = app.compute_rsi([c["close"] for c in closed],
                                    params["rsi_period"])[last_idx]
            return {"symbol": symbol, "state": "HOLD", "entry": entry,
                    "current": current, "stop": stop, "pnl_pct": pnl_pct,
                    "rsi14": rsi14, "bar_time": closed[-1]["time"]}
        if last_sell["time"] == closed[-1]["time"]:
            return {"symbol": symbol, "state": "CLOSED",
                    "reason": last_sell.get("reason"),
                    "price": last_sell["price"],
                    "pnl_pct": last_sell.get("pnl_pct", 0),
                    "bar_time": closed[-1]["time"]}
    if _entry_signal_at(closed, last_idx, params):
        atr_now = app.compute_atr(closed, params["atr_period"])[last_idx]
        stop = _stop_price(last_close, atr_now or 0, params)
        return {"symbol": symbol, "state": "OPEN", "entry_ref": last_close,
                "stop": stop, "bar_time": closed[-1]["time"]}
    return {"symbol": symbol, "state": "NO_SIGNAL", "bar_time": closed[-1]["time"]}


def analyze_symbol(symbol, interval, limit, params, balance, fee, slip):
    """Возвращает строку-отчёт по одной паре (для монитора)."""
    d = decision_for_symbol(symbol, interval, limit, params, balance, fee, slip)
    sym = d["symbol"]
    st = d["state"]
    if st == "ERROR":
        return "%-9s | ОШИБКА данных: %s" % (sym, d["message"])
    if st == "NO_DATA":
        return "%-9s | нет данных" % sym
    if st == "LOW_BARS":
        return "%-9s | мало закрытых баров (%d)" % (sym, d["bars"])
    if st == "HOLD":
        note = ""
        if d.get("rsi14") is not None and d["rsi14"] >= params["exit_rsi"]:
            note = " (RSI %.0f уже выше порога выхода — жди закрытия)" % d["rsi14"]
        elif d["stop"] and d["current"] <= d["stop"]:
            note = " (цена на уровне стоп-лосса!)"
        return ("%-9s | ДЕРЖАТЬ   | вход %.4g | тек. %.4g | P&L %+.2f%% | "
                "стоп %.4g%s" % (sym, d["entry"], d["current"], d["pnl_pct"],
                                 d["stop"], note))
    if st == "CLOSED":
        reason = EXIT_REASON.get(d["reason"], d.get("reason", "?"))
        return ("%-9s | ЗАКРЫТО   | выход на последнем баре по %s "
                "(%.4g, P&L %+.2f%%)" % (sym, reason, d["price"],
                                         d.get("pnl_pct", 0)))
    if st == "OPEN":
        return ("%-9s | ОТКРЫТЬ   | сигнал на баре %s | вход ~%.4g (open след. "
                "бара) | стоп %.4g" %
                (sym, time.strftime("%d.%m %H:%M",
                                    time.localtime(d["bar_time"] / 1000)),
                 d["entry_ref"], d["stop"]))
    return ("%-9s | НЕТ СИГНАЛА | RSI-разворота вверх через уровень 30 нет"
            % sym)


def report(symbols, interval, limit, params, balance, fee, slip):
    print("=" * 78)
    print("Сигналы Reversal (бумажная торговля) | %s | %s | %s" %
          (", ".join(symbols), interval,
           time.strftime("%d.%m.%Y %H:%M:%S")))
    print("Параметры: RSI 14/30/70, волатильность x1.0, trendrsi=%d, "
          "стоп %s %s%%" %
          (params["trend_rsi_period"], params["stop_mode"],
           params["stop_loss_pct"]))
    print("=" * 78)
    lines = []
    for sym in symbols:
        lines.append(analyze_symbol(sym, interval, limit, params,
                                    balance, fee, slip))
    for line in lines:
        print(line)
    opens = sum(1 for l in lines if "ОТКРЫТЬ" in l)
    holds = sum(1 for l in lines if "ДЕРЖАТЬ" in l)
    closed = sum(1 for l in lines if "ЗАКРЫТО" in l)
    print("-" * 78)
    print("Итого: открыть %d | держать %d | закрыто на последнем баре %d | "
          "нет сигнала %d" %
          (opens, holds, closed, len(lines) - opens - holds - closed))
    print("Это сигналы для ручной бумажной торговли. Не является "
          "финансовой рекомендацией.")


def main():
    # Корректный вывод кириллицы в консоли Windows (без chcp 65001)
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass
    ap = argparse.ArgumentParser(description="Монитор сигналов Reversal")
    ap.add_argument("--symbols", default=",".join(SYMBOLS))
    ap.add_argument("--interval", default=INTERVAL)
    ap.add_argument("--limit", type=int, default=LIMIT)
    ap.add_argument("--balance", type=float, default=1000.0)
    ap.add_argument("--fee", type=float, default=0.1)
    ap.add_argument("--slip", type=float, default=0.05)
    ap.add_argument("--watch", type=int, default=0,
                    help="повторять каждые N минут (0 = разовый запуск)")
    args = ap.parse_args()

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if not symbols:
        print("Не указаны пары")
        sys.exit(2)

    while True:
        report(symbols, args.interval, args.limit, PARAMS,
               args.balance, args.fee, args.slip)
        if not args.watch:
            break
        print("\nСледующее обновление через %d мин (Ctrl+C — выход)...\n"
              % args.watch)
        try:
            time.sleep(args.watch * 60)
        except KeyboardInterrupt:
            print("\nОстановлено.")
            break


if __name__ == "__main__":
    main()
