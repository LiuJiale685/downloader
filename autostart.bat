@echo off
chcp 65001 >nul
rem ==========================================================================
rem  Downloader service - unattended startup (used by Windows Task Scheduler
rem  with the SYSTEM account, so it runs before/without any user logon).
rem  Keep this console-less: all output is redirected to autostart.log.
rem ==========================================================================
cd /d "%~dp0"
set "LOG=%~dp0autostart.log"

rem Interpreter with tdjson installed. Override via TG_PYTHON if needed.
if defined TG_PYTHON (set "PY=%TG_PYTHON%") else (set "PY=D:\ProgramData\miniconda3\envs\python310\python.exe")

rem Download target library (A库/文件落盘)；媒体库仍是 H:\ll，下载完成后用
rem media\sync_to_media.py ingest 回灌。可用同名环境变量覆盖。
if not defined TARGET_LIBRARY set "TARGET_LIBRARY=H:\tdlib_down"

echo. >> "%LOG%"
echo ===== %DATE% %TIME% START ===== >> "%LOG%"

rem Clean leftovers from an abnormal shutdown (no live instance at boot).
if exist tdlib_db\td.binlog.new del /f /q tdlib_db\td.binlog.new
if exist tdlib_db\.engine.lock   del /f /q tdlib_db\.engine.lock

"%PY%" -u server.py --host 0.0.0.0 --port 8765 --no-browser >> "%LOG%" 2>&1

echo ===== %DATE% %TIME% EXIT code=%ERRORLEVEL% ===== >> "%LOG%"
