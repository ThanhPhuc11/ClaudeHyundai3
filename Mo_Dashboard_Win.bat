@echo off
setlocal
cd /d "%~dp0"
set "URL=http://127.0.0.1:8088"

powershell -NoProfile -Command "try { Invoke-WebRequest -UseBasicParsing -TimeoutSec 1 '%URL%/api/status' | Out-Null; exit 0 } catch { exit 1 }"
if %errorlevel%==0 (
  echo Dashboard dang chay san tai %URL% - dang mo trinh duyet...
  start "" "%URL%"
  exit /b 0
)

if exist "%~dp0.venv\Scripts\relay-dashboard.exe" (
  echo Dang khoi dong Dashboard tai %URL% ...
  start "ESP32 Relay Dashboard" /min "%~dp0.venv\Scripts\relay-dashboard.exe"
) else if exist "%~dp0.venv\Scripts\python.exe" (
  echo Dang khoi dong Dashboard tai %URL% ...
  start "ESP32 Relay Dashboard" /min "%~dp0.venv\Scripts\python.exe" -m relay_bridge.dashboard
) else (
  echo Khong tim thay .venv trong %~dp0
  echo Hay chay: py -3 -m venv .venv ^&^& .venv\Scripts\pip install -e bridge
  pause
  exit /b 1
)

timeout /t 2 /nobreak >nul
start "" "%URL%"
endlocal
