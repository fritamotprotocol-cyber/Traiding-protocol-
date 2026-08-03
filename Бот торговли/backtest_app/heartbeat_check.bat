@echo off
REM Обёртка для Планировщика заданий Windows.
REM Создайте задачу с триггером "повторять каждые 10 минут",
REM действие — запуск ЭТОГО файла.
cd /d "%~dp0"
python heartbeat_check.py --max-age 20 --quiet
