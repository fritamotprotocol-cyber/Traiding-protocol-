@echo off
REM Удаление задач live_bot.py и heartbeat-сторожа из Планировщика Windows.
cd /d "%~dp0"
python install_services.py --uninstall
pause
