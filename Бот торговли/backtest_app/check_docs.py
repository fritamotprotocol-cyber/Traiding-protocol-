#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""check_docs.py — сторож расхождений между документацией и кодом Skoll Trading.

Сверяет README.md и INSTRUCTIONS.md с реальным кодом:
  1) вкладки дашборда (id + подпись) из app.py;
  2) стратегии (ключи + подписи) из app.py (STRATEGIES / AGENT_STRATEGY_LABELS);
  3) env-переменные из всех *.py (os.environ.get, константы вида
     NAME = "VALUE", паттерн _get_env_key("..."));

а также обратную сверку: env-подобные токены в доках должны существовать в коде.

Запуск:
  python check_docs.py            # полный отчёт, код возврата 0/1
  python check_docs.py --quiet    # только предупреждения

Код возврата 0 — документация согласована с кодом; 1 — найдены расхождения.
Скрипт работает без сети и без установки пакетов.
"""

import argparse
import re
import sys
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass  # консоль без поддержки — выводим как получится

ROOT = Path(__file__).resolve().parent
APP_PY = ROOT / "app.py"
DOC_PATHS = [ROOT / "README.md", ROOT / "INSTRUCTIONS.md"]
# Файлы, где ищем env-переменные (тестовые файлы не включаем).
PY_FILES = sorted(p.name for p in ROOT.glob("*.py")
                  if not p.name.startswith("test_") and p.name != "check_docs.py")

# --- Паттерны извлечения ----------------------------------------------------

_ENV_DIRECT = re.compile(r'os\.environ\.get\(\s*"([A-Z][A-Z0-9_]*)"')
_ENV_CONST = re.compile(r'os\.environ\.get\(\s*([A-Z][A-Z0-9_]*)\s*,')
_CONST_ASSIGN = re.compile(r'^[ \t]*([A-Z][A-Z0-9_]*)\s*=\s*"([A-Z][A-Z0-9_]*)"')
_GET_ENV_KEY = re.compile(r'_get_env_key\(\s*"([A-Z][A-Z0-9_]*)"\s*\)')

_TAB_BUTTON = re.compile(
    r'id="tab-btn-([a-z0-9]+)"[^>]*>.*?nav-label">([^<]+)</span>', re.S)

_STRATEGIES_TUPLE = re.compile(r'STRATEGIES\s*=\s*\(([^)]*)\)')
_AGENT_LABELS = re.compile(r'AGENT_STRATEGY_LABELS\s*=\s*\{(.*?)\}', re.S)
_LABEL_ITEM = re.compile(r'"([a-z]+)"\s*:\s*"([^"]+)"')

# env-подобный токен для обратной сверки: ИМЯ_ЧТО_ТО (требуем подчёркивание,
# чтобы не ловить HTTPS/PWA/AI и т.п.)
_DOC_ENV_TOKEN = re.compile(r'(?<![A-Z0-9_])[A-Z][A-Z0-9_]*_[A-Z0-9_]+(?![A-Z0-9_])')


# --- Извлечение из кода -----------------------------------------------------

def extract_tabs(source):
    """Вкладки дашборда: список (id, подпись) из HTML кнопок tab-btn-*.

    Кнопка ПАУЗЫ (nav-label с id, без tab-btn-) намеренно не попадает.
    """
    return [(m.group(1), m.group(2)) for m in _TAB_BUTTON.finditer(source)]


def extract_strategies(source):
    """Стратегии: список (ключ, подпись) из STRATEGIES + AGENT_STRATEGY_LABELS."""
    keys = []
    m = _STRATEGIES_TUPLE.search(source)
    if m:
        keys = [k.strip().strip('"\'') for k in m.group(1).split(",") if k.strip()]
    labels = {}
    m = _AGENT_LABELS.search(source)
    if m:
        labels = {k: v for k, v in _LABEL_ITEM.findall(m.group(1))}
    return [(k, labels.get(k, k)) for k in keys]


def extract_env_vars(sources):
    """Все env-переменные из текстов исходников (список строк).

    Резолвит константы: os.environ.get(CONST, ...) при CONST = "VALUE",
    а также паттерн live_bot: _get_env_key("BINANCE_API_KEY").
    """
    consts = {}
    for src in sources:
        consts.update({m.group(1): m.group(2) for m in _CONST_ASSIGN.finditer(src)})
    names = set()
    for src in sources:
        names.update(m.group(1) for m in _ENV_DIRECT.finditer(src))
        names.update(m.group(1) for m in _GET_ENV_KEY.finditer(src))
        for m in _ENV_CONST.finditer(src):
            if m.group(1) in consts:
                names.add(consts[m.group(1)])
    return sorted(names)


# --- Сверка с документацией -------------------------------------------------

def check_doc(doc_name, text, tabs, strategies, env_vars):
    """Прямая сверка: всё, что есть в коде, должно упоминаться в доке."""
    low = text.lower()
    problems = []
    for tab_id, tab_label in tabs:
        if tab_label.lower() not in low and tab_id.lower() not in low:
            problems.append("%s: вкладка «%s» (%s) не упоминается"
                            % (doc_name, tab_label, tab_id))
    for key, label in strategies:
        if label.lower() not in low and key.lower() not in low:
            problems.append("%s: стратегия «%s» (%s) не упоминается"
                            % (doc_name, label, key))
    for env in env_vars:
        if env not in text:
            problems.append("%s: env-переменная %s не упоминается"
                            % (doc_name, env))
    return problems


def reverse_env_check(doc_name, text, env_vars):
    """Обратная сверка: env-подобные токены в доке должны быть в коде."""
    known = set(env_vars)
    problems = []
    for tok in _DOC_ENV_TOKEN.findall(text):
        if tok not in known:
            problems.append("%s: упомянута %s, но такой env-переменной нет в коде"
                            % (doc_name, tok))
    return problems


# --- CLI ---------------------------------------------------------------------

def main(argv=None):
    ap = argparse.ArgumentParser(
        description="Сверяет README/INSTRUCTIONS с кодом Skoll Trading")
    ap.add_argument("--quiet", action="store_true",
                    help="печатать только предупреждения")
    ap.add_argument("--docs", nargs="*", default=[p.name for p in DOC_PATHS],
                    help="файлы для проверки (по умолчанию README.md INSTRUCTIONS.md)")
    args = ap.parse_args(argv)

    app_src = APP_PY.read_text(encoding="utf-8")
    sources = [app_src]
    for name in PY_FILES:
        p = ROOT / name
        if p.exists() and name != "app.py":
            sources.append(p.read_text(encoding="utf-8"))

    tabs = extract_tabs(app_src)
    strategies = extract_strategies(app_src)
    env_vars = extract_env_vars(sources)

    if not args.quiet:
        print("Вкладки (%d): %s" % (len(tabs), ", ".join(l for _, l in tabs)))
        print("Стратегии (%d): %s" % (len(strategies),
                                      ", ".join(l for _, l in strategies)))
        print("Env-переменные: %s" % ", ".join(env_vars))

    problems = []
    for name in args.docs:
        p = ROOT / name
        if not p.exists():
            problems.append("%s: файл не найден" % name)
            continue
        text = p.read_text(encoding="utf-8")
        problems += check_doc(name, text, tabs, strategies, env_vars)
        problems += reverse_env_check(name, text, env_vars)

    if problems:
        print("\n[РАСХОЖДЕНИЯ]")
        for p in problems:
            print("  [WARN] %s" % p)
        return 1
    if not args.quiet:
        print("\nOK: документация согласована с кодом "
              "(вкладки, стратегии, env-переменные).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
