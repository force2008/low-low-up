@echo off
REM ============================================================
REM Pipeline auto-restart wrapper (scheduled-task entry point)
REM
REM Why: the pipeline process sometimes dies silently during the
REM      pre-open CTP init/login phase, leaving the whole session
REM      unattended. This wrapper adds a retry loop on top.
REM
REM Decision rule (do NOT rely on the exit code alone -- an abnormal
REM death can also happen to return 0):
REM   - exit code 3 ("another instance is already running") -> stop,
REM     otherwise we would spin on a live instance;
REM   - completion marker present -> the run ended on a legitimate
REM     path (session close / non-trading day) -> stop;
REM   - otherwise (no marker: crash, watchdog kill, silent death) ->
REM     wait a few seconds and launch again.
REM
REM The marker is deleted right before every launch, so finding it
REM afterwards proves the just-finished run wrote it itself.
REM
REM Usage: run_pipeline_loop.bat [online|simu|7x24]   (default online)
REM   Args given here are forwarded to run_pipeline.py; PY_EXTRA_ARGS below
REM   is always appended (currently "--first-sync-delay 60").
REM
REM NOTE: keep this file ASCII-only -- cmd.exe runs it under the
REM       OEM code page and non-ASCII bytes here are risky.
REM ============================================================
setlocal

REM Switch to the script directory (should be the repo root, e.g. C:\projects\low-low-up)
cd /d "%~dp0"

REM Resolve the python interpreter: prefer common conda envs, fall back to PATH
set "PYTHON_EXE="
for %%P in (
    "C:\ProgramData\miniconda3\envs\python310\python.exe"
    "D:\Miniconda\envs\python310\python.exe"
    "%USERPROFILE%\miniconda3\envs\python310\python.exe"
    "%USERPROFILE%\Miniconda3\envs\python310\python.exe"
) do (
    if not defined PYTHON_EXE if exist %%P set "PYTHON_EXE=%%~P"
)
if not defined PYTHON_EXE set "PYTHON_EXE=python"

set "PIPELINE_SCRIPT=order-check\run_pipeline.py"
if not exist "%PIPELINE_SCRIPT%" (
    echo [%date% %time%] [ERROR] cannot find %PIPELINE_SCRIPT%, run me from the repo root.
    exit /b 2
)

REM Completion marker written by run_pipeline.py on a legitimate shutdown
set "DONE_MARKER=order-check\logs\.pipeline_done"

set "ENV_ARG=%*"
if "%ENV_ARG%"=="" set "ENV_ARG=online"

REM Extra startup arguments for run_pipeline.py (appended after the env arg).
REM --first-sync-delay 60: wait 60s after launch before the first sync, so the
REM CTP login / market-data subscription has time to finish before we diff.
set "PY_EXTRA_ARGS=--first-sync-delay 65"

echo [%date% %time%] launcher start: python="%PYTHON_EXE%" script="%PIPELINE_SCRIPT%" env="%ENV_ARG%" extra="%PY_EXTRA_ARGS%"

:loop
REM Clear the marker first: only a marker written by THIS run counts
del /q "%DONE_MARKER%" >nul 2>nul
echo [%date% %time%] starting pipeline ...
"%PYTHON_EXE%" "%PIPELINE_SCRIPT%" %ENV_ARG% %PY_EXTRA_ARGS%
set "RC=%ERRORLEVEL%"
echo [%date% %time%] pipeline exited, code=%RC%

if "%RC%"=="3" (
    echo [%date% %time%] another instance is already running, launcher stops.
    goto :end
)

if exist "%DONE_MARKER%" (
    echo [%date% %time%] completion marker found, normal shutdown, launcher stops.
    goto :end
)

echo [%date% %time%] no completion marker (crash/watchdog/silent death), restarting in 20s ...
REM Use ping for the delay: `timeout` can fail under a scheduled task
REM when stdin is redirected / there is no interactive console.
ping -n 21 127.0.0.1 >nul
goto :loop

:end
endlocal
