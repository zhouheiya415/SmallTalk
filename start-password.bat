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

set "PASS="
set /p "PASS=设置访问密码（至少 4 位，直接回车取消）: "
if not defined PASS (
  echo 已取消。
  pause
  exit /b 0
)
if "%PASS:~3,1%"=="" (
  echo 密码至少 4 位。
  pause
  exit /b 1
)

set "TEMP_MODE="
set /p "TEMP_MODE=使用临时模式（不保存记录）？[y/N]: "

set "CHAT_PASSWORD=%PASS%"
echo.
if /i "%TEMP_MODE%"=="y" (
  echo 正在以临时模式启动...
  node server.js --no-save --open
) else (
  echo 正在以普通模式启动...
  node server.js --open
)
pause
