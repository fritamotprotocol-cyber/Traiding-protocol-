@echo off
REM Состояние задач live_bot.py и heartbeat-сторожа в Планировщике Windows.
cd /d "%~dp0"
python install_services.py --status
pause
