@echo off
REM Установка live_bot.py + heartbeat_check.py как задач Планировщика Windows.
REM Запуск: install_services.bat [--mode paper|testnet|real] [--watch N]
REM         install_services.bat --status   -- состояние задач
REM         install_services.bat --uninstall -- удаление задач
cd /d "%~dp0"
python install_services.py %*
echo.
if errorlevel 1 (
  echo ВНИМАНИЕ: что-то пошло не так. Смотри вывод выше.
) else (
  echo Готово. Проверьте статус: install_services.bat --status
)
pause
