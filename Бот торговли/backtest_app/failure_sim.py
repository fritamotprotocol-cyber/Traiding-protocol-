# -*- coding: utf-8 -*-
"""failure_sim.py — симулятор отказов для live_bot (без сети).

Прогоняет сценарии отказа реальной торговли через БОЕВОЙ LiveBot с фейковым
клиентом биржи (FailureClient), у которого можно точечно ломать ответы:
обрыв сети, частичный филл, сработавший биржевой стоп, ошибка ордера.

Главный инвариант: бот переживает каждый отказ БЕЗ потери позиций и БЕЗ
дублирующих ордеров.

Сценарии:
  1. обрыв_сети_между_циклами  — бот «лежал», стоп исполнился на бирже:
     выход фиксируется по факту, повторный market_sell НЕ отправляется.
  2. частичный_филл_входа      — buy не исполнился: фантомная позиция
     НЕ записывается, защитный стоп НЕ ставится, ордер не дублируется.
  3. частичный_филл_выхода     — sell не исполнился: позиция НЕ удаляется
     из состояния (не «теряется»), алерт, следующий цикл повторит.
  4. стоп_исполнился_на_бирже  — get_order вернул FILLED: выход по факту
     стопа, БЕЗ повторной продажи, P&L по цене исполнения стопа.
  5. дублирующий_ордер         — ошибка buy (429): ордер отправляется
     РОВНО один раз, позиция не записывается.
  6. сетевая_ошибка_в_цикле    — сбой внутри run_cycle: run_cycle_safe
     ловит исключение, бот жив, следующая итерация работает.
  7. гонка_стоп_и_сигнал       — стоп уже исполнился, а бот по сигналу
     пытается закрыть: cancel/sell падают, позиция сохраняется, следующий
     цикл фиксирует выход по факту стопа (самолечение).

Алерты:
  При провале сценария симулятор шлёт алерт в webhook/Telegram через боевой
  live_bot._alert (каналы LIVE_BOT_WEBHOOK_URL и/или Telegram из дашборда) —
  чтобы о деградации бота узнавали сразу, даже если никто не смотрит на
  терминал. Для запуска из Планировщика подхватываются .env и сохранённые
  во вкладке «Telegram» настройки (как в live_bot.main). Ошибки отправки
  не роняют симулятор (best-effort). Тихий локальный прогон: --no-alert.

Запуск:
  python failure_sim.py          # все сценарии + алерты при провалах
  python failure_sim.py --no-alert   # без алертов (для ручной проверки)

Код возврата 0 — все сценарии пройдены (можно подключить к CI/Планировщику).
"""

import argparse
import os
import sys
import tempfile
import unittest.mock as mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import app  # noqa: E402
import live_bot  # noqa: E402
import signal_monitor  # noqa: E402


class FailureClient:
    """Фейковая биржа с точечной инъекцией отказов и журналом вызовов."""

    def __init__(self, balance=1000.0, price=100.0, step_size=0.000001,
                 min_notional=0.0, base_asset="BTC"):
        self.balance = balance
        self.price = price
        self.step_size = step_size
        self.min_notional = min_notional
        self.base_asset = base_asset
        self.buy_order = {"orderId": 1, "status": "FILLED",
                          "executedQty": "6.0", "cummulativeQuoteQty": "600.0"}
        self.sell_order = {"orderId": 2, "status": "FILLED",
                           "executedQty": "6.0", "cummulativeQuoteQty": "618.0"}
        self.stop_result = {"orderId": 77}
        self.stop_status = {"orderId": 77, "status": "NEW"}
        # Инъекции отказов (по умолчанию выключены)
        self.network_down = False        # все чтения падают (обрыв сети)
        self.buy_error = None            # market_buy бросает BinanceError
        self.sell_error = None           # market_sell бросает BinanceError
        self.cancel_error = None         # cancel_order бросает BinanceError
        self.calls = []                  # журнал всех обращений к бирже

    # --- примитивы чтения ---

    def _net(self):
        if self.network_down:
            raise live_bot.BinanceError("сетевая ошибка (обрыв сети)")

    def get_step_size(self, symbol):
        self._net()
        self.calls.append(("step", symbol))
        return self.step_size

    def get_min_notional(self, symbol):
        self._net()
        self.calls.append(("min_notional", symbol))
        return self.min_notional

    def get_base_asset(self, symbol):
        self._net()
        self.calls.append(("base_asset", symbol))
        return self.base_asset

    def get_balance(self, asset):
        self._net()
        self.calls.append(("balance", asset))
        return self.balance

    def get_price(self, symbol):
        self._net()
        self.calls.append(("price", symbol))
        return self.price

    # --- ордера ---

    def market_buy(self, symbol, quote_qty):
        self.calls.append(("buy", symbol))
        if self.buy_error:
            raise self.buy_error
        return self.buy_order

    def market_sell(self, symbol, quantity):
        self.calls.append(("sell", symbol))
        if self.sell_error:
            raise self.sell_error
        return self.sell_order

    def place_stop_loss_limit(self, symbol, quantity, stop_price, limit_price):
        self.calls.append(("stop", symbol))
        return self.stop_result

    def cancel_order(self, symbol, order_id):
        self.calls.append(("cancel", symbol))
        if self.cancel_error:
            raise self.cancel_error
        return {}

    def get_order(self, symbol, order_id):
        self.calls.append(("get_order", symbol))
        return self.stop_status


def fake_decisions(overrides=None, **kw):
    d = {"symbol": "BTCUSDT", "state": "NO_SIGNAL"}
    if overrides:
        d.update(overrides)
    d.update(kw)
    return d


def make_bot(client, tmp):
    """LiveBot в режиме testnet на фейковом клиенте, изолированный от БД."""
    return live_bot.LiveBot(
        mode="testnet", symbols=["BTCUSDT"], limit=80,
        balance=1000.0, risk_pct=2.0, stop_pct=3.0,
        max_positions=5, daily_loss_pct=5.0,
        state_file=os.path.join(tmp, "state.json"),
        kill_file=os.path.join(tmp, "kill"),
        heartbeat_file=os.path.join(tmp, "live_bot.heartbeat"),
        client=client)


def _pause_off():
    return mock.patch.object(live_bot.app, "global_pause_status",
                             return_value=False)


def _journal():
    return mock.patch("live_bot.app.paper_add_trade")


def _alerts():
    return mock.patch("live_bot._alert")


def _decision(state="HOLD", **kw):
    return mock.patch.object(live_bot.signal_monitor, "decision_for_symbol",
                             return_value=fake_decisions({"state": state}, **kw))


# ---------------------------------------------------------------------------
# Сценарии
# ---------------------------------------------------------------------------

def scenario_network_outage_between_cycles():
    """1) Бот «лежал» между циклами (обрыв сети/падение), стоп исполнился
    на бирже сам. При рестарте бот фиксирует выход по факту исполнения и
    НЕ отправляет повторный market_sell (монет на бирже уже нет — дубль
    был бы отклонён, а позиция «потеряна» из виду)."""
    client = FailureClient()
    with tempfile.TemporaryDirectory() as tmp:
        bot = make_bot(client, tmp)
        with _pause_off(), _alerts(), _journal():
            opened = bot.open_position("BTCUSDT", 100.0)
            if not opened:
                return False, "вход не открылся (базовое условие)"
            if bot.state.positions["BTCUSDT"].get("stop_order_id") != 77:
                return False, "биржевой стоп не поставлен при входе"
            # Бот «лёг». На бирже цена упала — стоп исполнился сам.
            client.stop_status = {"orderId": 77, "status": "FILLED",
                                  "executedQty": "6.0",
                                  "cummulativeQuoteQty": "582.0"}
            with _decision("HOLD"):
                bot.run_cycle()
        if "BTCUSDT" in bot.state.positions:
            return False, "позиция осталась после исполненного стопа"
        sells = [c for c in client.calls if c[0] == "sell"]
        if sells:
            return False, "повторный market_sell после исполненного стопа"
        # P&L по цене исполнения стопа: (582/6 - 100) * 6 = -18
        if abs(bot.state.day_pnl - (-18.0)) > 1e-6:
            return False, "P&L зафиксирован неверно: %.2f" % bot.state.day_pnl
        return True, "выход по факту стопа, без повторной продажи, P&L -18.0"


def scenario_partial_fill_buy():
    """2) Buy не исполнился целиком (частичный/нулевой филл): позиция НЕ
    записывается (нет «фантомной» позиции без монет на бирже), защитный
    стоп не ставится, ордер не дублируется."""
    client = FailureClient()
    client.buy_order = {"orderId": 1, "status": "PARTIALLY_FILLED",
                        "executedQty": "3.0", "cummulativeQuoteQty": "300.0"}
    with tempfile.TemporaryDirectory() as tmp:
        bot = make_bot(client, tmp)
        with _pause_off(), _alerts() as mock_alert, _journal():
            opened = bot.open_position("BTCUSDT", 100.0)
        if opened:
            return False, "частичный филл записан как открытая позиция"
        if "BTCUSDT" in bot.state.positions:
            return False, "фантомная позиция записана"
        stops = [c for c in client.calls if c[0] == "stop"]
        if stops:
            return False, "защитный стоп поставлен на несуществующую позицию"
        buys = [c for c in client.calls if c[0] == "buy"]
        if len(buys) != 1:
            return False, "buy отправлен %d раз (дубль ордера)" % len(buys)
        if not mock_alert.called:
            return False, "алерт о неисполнившемся входе не отправлен"
        return True, "фантом не создан, стоп не поставлен, buy один раз + алерт"


def scenario_partial_fill_sell():
    """3) Sell не исполнился (частичный филл/отказ): позиция НЕ удаляется
    из состояния — бот «не теряет» позицию, шлёт алерт, следующий цикл
    попробует снова (здесь: повторная попытка успешна)."""
    client = FailureClient()
    with tempfile.TemporaryDirectory() as tmp:
        bot = make_bot(client, tmp)
        bot.state.positions["BTCUSDT"] = {"qty": 6.0, "entry": 100.0,
                                          "stop": 97.0, "stop_order_id": 77}
        client.sell_order = {"orderId": 2, "status": "NEW",
                             "executedQty": "0", "cummulativeQuoteQty": "0"}
        with _pause_off(), _alerts() as mock_alert, _journal():
            bot.close_position("BTCUSDT", "signal")
            first = "BTCUSDT" in bot.state.positions
            # Восстанавливаем биржу и пробуем снова
            client.sell_order = {"orderId": 2, "status": "FILLED",
                                 "executedQty": "6.0",
                                 "cummulativeQuoteQty": "618.0"}
            bot.close_position("BTCUSDT", "signal")
        if not first:
            return False, "позиция удалена при неисполнившемся sell"
        if "BTCUSDT" in bot.state.positions:
            return False, "повторная попытка не закрыла позицию"
        sells = [c for c in client.calls if c[0] == "sell"]
        if len(sells) != 2:
            return False, "ожидалось 2 попытки sell, получено %d" % len(sells)
        if not mock_alert.called:
            return False, "алерт о неисполнившемся выходе не отправлен"
        return True, "позиция не потеряна, повторная попытка успешна"


def scenario_stop_filled_on_exchange():
    """4) Стоп-ордер ИСПОЛНИЛСЯ на бирже: _check_exchange_stops в начале
    цикла фиксирует выход по факту, сигналы стратегии ниже уже не трогают
    позицию (здесь даже CLOSED не закрывает дважды)."""
    client = FailureClient()
    client.stop_status = {"orderId": 77, "status": "FILLED",
                          "executedQty": "6.0",
                          "cummulativeQuoteQty": "582.0"}
    with tempfile.TemporaryDirectory() as tmp:
        bot = make_bot(client, tmp)
        bot.state.positions["BTCUSDT"] = {"qty": 6.0, "entry": 100.0,
                                          "stop": 97.0, "stop_order_id": 77}
        with _pause_off(), _alerts(), _journal() as mock_journal,                 _decision("CLOSED"):
            bot.run_cycle()
        if "BTCUSDT" in bot.state.positions:
            return False, "позиция не закрыта после исполненного стопа"
        sells = [c for c in client.calls if c[0] == "sell"]
        if sells:
            return False, "market_sell отправлен при уже исполненном стопе"
        if mock_journal.call_count != 1:
            return False, "выход записан %d раз (дубль в журнале)"                 % mock_journal.call_count
        return True, "выход по стопу один раз, market_sell не отправлен"


def scenario_duplicate_order():
    """5) Ошибка ордера на вход (429 / сбой): ордер отправляется РОВНО один
    раз (POST не ретраится — повтор мог бы создать дублирующий ордер),
    позиция не записывается, алерт о сбое отправлен."""
    client = FailureClient()
    client.buy_error = live_bot.BinanceError("429: Too many requests")
    with tempfile.TemporaryDirectory() as tmp:
        bot = make_bot(client, tmp)
        with _pause_off(), _alerts() as mock_alert, _journal():
            with _decision("OPEN", entry_ref=100.0, stop=97.0):
                bot.run_cycle()
        if "BTCUSDT" in bot.state.positions:
            return False, "позиция записана при отклонённом ордере"
        buys = [c for c in client.calls if c[0] == "buy"]
        if len(buys) != 1:
            return False, "buy отправлен %d раз — дублирующий ордер" % len(buys)
        if not mock_alert.called:
            return False, "алерт об ошибке входа не отправлен"
        return True, "buy один раз, позиция не записана, алерт отправлен"


def scenario_network_error_in_cycle():
    """6) Сбой внутри цикла (обрыв сети при чтении решений): run_cycle_safe
    ловит исключение и возвращает пустую сводку + счётчик сбоев, бот НЕ
    умирает; следующая итерация после восстановления сети работает."""
    client = FailureClient()
    with tempfile.TemporaryDirectory() as tmp:
        bot = make_bot(client, tmp)
        with _pause_off(), _alerts() as mock_alert, _journal():
            with mock.patch.object(live_bot.signal_monitor,
                                   "decision_for_symbol",
                                   side_effect=Exception("сеть недоступна")):
                lines, failures = live_bot.run_cycle_safe(bot, 0)
            if failures != 1:
                return False, "счётчик сбоев не увеличился"
            if lines != []:
                return False, "сбой вернул строки сводки (не должен)"
            if not mock_alert.called:
                return False, "алерт о сбое цикла не отправлен"
            # Сеть «восстановилась» — следующий цикл работает
            with _decision("HOLD"):
                bot.run_cycle()
        return True, "бот пережил сбой, алерт отправлен, цикл восстановился"


def scenario_stop_race_with_signal():
    """7) Гонка: стоп уже исполнился на бирже, а бот по сигналу пытается
    закрыть — cancel_order и market_sell падают (монет уже нет). Позиция
    НЕ теряется из состояния, следующий цикл фиксирует выход по факту
    стопа (самолечение)."""
    client = FailureClient()
    client.cancel_error = live_bot.BinanceError("-2011: ордер уже исполнен")
    client.sell_error = live_bot.BinanceError("-2010: недостаточно средств")
    with tempfile.TemporaryDirectory() as tmp:
        bot = make_bot(client, tmp)
        bot.state.positions["BTCUSDT"] = {"qty": 6.0, "entry": 100.0,
                                          "stop": 97.0, "stop_order_id": 77}
        with _pause_off(), _alerts() as mock_alert, _journal():
            # Сигнальный выход падает — позиция сохраняется
            try:
                bot.close_position("BTCUSDT", "signal")
            except live_bot.BinanceError:
                pass
            kept = "BTCUSDT" in bot.state.positions
            # Биржа подтверждает: стоп исполнился — самолечение
            client.cancel_error = None
            client.sell_error = None
            client.stop_status = {"orderId": 77, "status": "FILLED",
                                  "executedQty": "6.0",
                                  "cummulativeQuoteQty": "582.0"}
            with _decision("HOLD"):
                bot.run_cycle()
        if not kept:
            return False, "позиция потеряна при сбое закрытия"
        if "BTCUSDT" in bot.state.positions:
            return False, "позиция не закрыта после самолечения"
        if abs(bot.state.day_pnl - (-18.0)) > 1e-6:
            return False, "P&L после самолечения неверен"
        if not mock_alert.called:
            return False, "алерт о сбое выхода не отправлен"
        return True, "позиция сохранена при сбое, следующий цикл закрыл по стопу"


SCENARIOS = [
    ("обрыв сети между циклами",
     scenario_network_outage_between_cycles),
    ("частичный филл входа",
     scenario_partial_fill_buy),
    ("частичный филл выхода",
     scenario_partial_fill_sell),
    ("стоп исполнился на бирже",
     scenario_stop_filled_on_exchange),
    ("дублирующий ордер (ошибка buy)",
     scenario_duplicate_order),
    ("сетевая ошибка в цикле",
     scenario_network_error_in_cycle),
    ("гонка стопа и сигнала (самолечение)",
     scenario_stop_race_with_signal),
]


def run_all():
    """Прогоняет все сценарии. Возвращает [(имя, ok, сообщение), ...]."""
    results = []
    for name, fn in SCENARIOS:
        try:
            ok, message = fn()
        except Exception as e:  # noqa: BLE001 — симулятор должен пережить сбой
            ok, message = False, "ИСКЛЮЧЕНИЕ: %r" % (e,)
        results.append((name, ok, message))
    return results


def notify_failures(results):
    """Шлёт алерты о проваленных сценариях через live_bot._alert.

    Каналы — те же, что у бота: вебхук (LIVE_BOT_WEBHOOK_URL) и/или Telegram
    (LIVE_BOT_TELEGRAM_TOKEN + CHAT_ID из .env или вкладки «Telegram»). На
    каждый провал — отдельный алерт, плюс один итоговый со счётчиком, если
    провалов несколько. Best-effort, как run_cycle_safe: ошибки отправки не
    роняют симулятор, ненастроенные каналы молча пропускаются.

    Возвращает число отправленных алертов (0 — каналы не настроены или
    все сценарии пройдены).
    """
    failed = [(name, message) for name, ok, message in results if not ok]
    if not failed:
        return 0
    sent = 0
    for name, message in failed:
        try:
            live_bot._alert("❌ [failure_sim] ПРОВАЛ сценария «%s»: %s"
                            % (name, message))
            sent += 1
        except Exception:  # noqa: BLE001 — алерт не должен валить симулятор
            pass
    try:
        live_bot._alert("⚠️ [failure_sim] %d/%d сценариев ПРОВАЛЕНО — бот "
                        "может быть деградирован, см. live_bot.log"
                        % (len(failed), len(results)))
        sent += 1
    except Exception:  # noqa: BLE001
        pass
    return sent


def main(argv=None):
    ap = argparse.ArgumentParser(description="Симулятор отказов live_bot")
    ap.add_argument("--no-alert", action="store_true",
                    help="не слать алерты при провалах (для ручной проверки; "
                         "по умолчанию шлёт в webhook/Telegram)")
    args = ap.parse_args(argv)
    # Подхват .env и настроек Telegram из дашборда — как в live_bot.main():
    # при запуске из Планировщика окружение чистое, а ключи лежат в .env
    # или в БД дашборда (вкладка «Telegram»). Best-effort: сбой подхвата
    # не должен ронять симулятор (алерты просто не уйдут в этом прогоне).
    try:
        live_bot._load_dotenv()
    except Exception:
        pass
    try:
        live_bot.apply_saved_telegram_env()
    except Exception:
        pass

    results = run_all()
    ok_count = sum(1 for _, ok, _ in results if ok)
    print("СИМУЛЯТОР ОТКАЗОВ live_bot (без сети)")
    print("=" * 74)
    for name, ok, message in results:
        mark = "ПРОЙДЕН" if ok else "ПРОВАЛЕН"
        print("  [%s] %s" % (mark, name))
        print("        %s" % message)
    print("=" * 74)
    print("Итог: %d/%d сценариев пройдено" % (ok_count, len(results)))

    if not args.no_alert:
        sent = notify_failures(results)
        if sent:
            print("Алерты о провалах отправлены (%d)" % sent)
        else:
            print("Провалов нет — алерты не требуются")
    return 0 if ok_count == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
