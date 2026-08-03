@echo off
cd /d "%~dp0"
python live_bot.py --mode testnet --watch 15 >> live_bot.log 2>&1
