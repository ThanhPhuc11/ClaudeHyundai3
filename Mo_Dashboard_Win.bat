@echo off
setlocal
cd /d "%~dp0"
set "URL=http://127.0.0.1:8088"

if not exist "%~dp0.venv\Scripts\python.exe" (
  echo Khong tim thay .venv trong %~dp0
  echo Hay chay: py -3 -m venv .venv ^&^& .venv\Scripts\pip install -e bridge
  pause
  exit /b 1
)

rem .venv cu (tao truoc khi them pillow) co the thieu thu vien: kiem tra va cai lai neu can.
"%~dp0.venv\Scripts\python.exe" -c "import relay_bridge, PIL, paho.mqtt" >nul 2>&1
if errorlevel 1 (
  echo Thieu thu vien relay_bridge / pillow / paho-mqtt. Dang cai: pip install -e bridge ...
  "%~dp0.venv\Scripts\python.exe" -m pip install -e "%~dp0bridge"
  if errorlevel 1 (
    echo Cai thu vien that bai. Kiem tra mang roi chay lai: .venv\Scripts\pip install -e bridge
    pause
    exit /b 1
  )
)

powershell -NoProfile -Command "try { Invoke-WebRequest -UseBasicParsing -TimeoutSec 1 '%URL%/api/status' | Out-Null; exit 0 } catch { exit 1 }"
if %errorlevel%==0 (
  echo Dashboard dang chay san tai %URL% - dang mo trinh duyet...
  start "" "%URL%"
  exit /b 0
)

echo Dang khoi dong Dashboard tai %URL% ...
if exist "%~dp0.venv\Scripts\relay-dashboard.exe" (
  start "ESP32 Relay Dashboard" /min "%~dp0.venv\Scripts\relay-dashboard.exe"
) else (
  start "ESP32 Relay Dashboard" /min "%~dp0.venv\Scripts\python.exe" -m relay_bridge.dashboard
)

timeout /t 2 /nobreak >nul
start "" "%URL%"
endlocal
