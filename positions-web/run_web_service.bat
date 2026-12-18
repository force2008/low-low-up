@echo off
REM ================================================================
REM Positions Web service - unattended launcher (called by Task Scheduler)
REM Differences from start_web.bat:
REM   * no "pause" (pause would hang the process forever when unattended)
REM   * stdout/stderr appended to logs\web.log for troubleshooting
REM   * runs in foreground, meant to be started at machine startup
REM ================================================================
setlocal

REM 1) Switch to this script's own folder (Task Scheduler starts in system32)
cd /d "%~dp0"

REM 2) Pick interpreter: POSITIONS_PYTHON > python310 > python on PATH
set "PY=%POSITIONS_PYTHON%"
if not defined PY set "PY=C:\ProgramData\miniconda3\envs\python310\python.exe"
if not exist "%PY%" set "PY=python"

REM 3) Log folder
set "LOG_DIR=%~dp0logs"
if not exist "%LOG_DIR%" mkdir "%LOG_DIR%"
set "LOG_FILE=%LOG_DIR%\web.log"

echo ---------------------------------------------------------------- >> "%LOG_FILE%"
echo [%date% %time%] starting positions web, python=%PY% >> "%LOG_FILE%"

REM 4) Run in foreground, all output to log
"%PY%" app.py >> "%LOG_FILE%" 2>&1
set "EXITCODE=%errorlevel%"

echo [%date% %time%] web service exited, exitcode=%EXITCODE% >> "%LOG_FILE%"
exit /b %EXITCODE%
