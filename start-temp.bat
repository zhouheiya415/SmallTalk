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

echo.
echo 临时模式：消息和上传文件只保存在内存，停止服务后全部消失。
echo 不会读取或删除旧的 data 目录。
echo 启动前请先关掉普通模式的窗口；同一端口只能运行一个服务。
echo.
if exist "%~dp0password.local" (
  set /p "CHAT_PASSWORD="<"%~dp0password.local"
)
node server.js --no-save --open
pause
