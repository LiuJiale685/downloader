@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"

rem Use TG_PYTHON env var to pick an interpreter; default to python on PATH.
if defined TG_PYTHON (set "PY=%TG_PYTHON%") else (set "PY=python")

if "%~1"=="" (set "HOST=0.0.0.0") else (set "HOST=%~1")
if "%~2"=="" (set "PORT=8765") else (set "PORT=%~2")

netstat -ano | findstr ":%PORT%" | findstr "LISTENING" >nul
if %errorlevel%==0 (
    echo [SKIP] Service already listening on %PORT%.
    echo        Local:   http://127.0.0.1:%PORT%/download.html
    pause
    exit /b 0
)

if exist tdlib_db\td.binlog.new (
    echo [CLEAN] Removing leftover td.binlog.new from a hard-killed run...
    del /f /q tdlib_db\td.binlog.new
)
if exist tdlib_db\.engine.lock (
    echo [CLEAN] Removing stale engine lock...
    del /f /q tdlib_db\.engine.lock
)

echo [START] Telegram library service + watch listener
echo         Keep this window open. Ctrl+C to stop gracefully.
echo.
"%PY%" -u server.py --host %HOST% --port %PORT%
if errorlevel 1 (
    echo.
    echo [ERROR] Start failed. Check that Python is available: %PY%
    echo         If python is not on PATH, set TG_PYTHON to the interpreter path.
)
echo.
echo [EXIT] Service stopped.
pause
