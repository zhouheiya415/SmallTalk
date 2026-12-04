@echo off
chcp 65001 >nul
cd /d "%~dp0"

where node >nul 2>nul
if errorlevel 1 (
  echo.
  echo 未检测到 Node.js，请先安装后重试：https://nodejs.org/
  echo.
  pause
  exit /b 1
)

if exist "%~dp0password.local" (
  set /p "CHAT_PASSWORD="<"%~dp0password.local"
)
node server.js --open
pause
