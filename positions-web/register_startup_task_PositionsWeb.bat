@echo off
REM =====================================================================
REM One-click register: run Positions Web service at machine startup
REM
REM HOW TO USE:
REM   1. Right-click this .bat -> "Run as Administrator" (schtasks /Create needs admin)
REM   2. Enter the Windows logon password when prompted (to run whether or not
REM      the user is logged on); press Enter to run only after logon
REM   3. On success, Task Scheduler shows: low-low-up_PositionsWeb_OnStartup
REM
REM NOTE: the task launches the service via wscript + run_web_service_hidden.vbs
REM       so NO cmd window pops up (nothing to close by accident).
REM
REM Useful commands:
REM   Query : schtasks /Query  /TN "low-low-up_PositionsWeb_OnStartup" /FO LIST /V
REM   Run   : schtasks /Run    /TN "low-low-up_PositionsWeb_OnStartup"
REM   Stop  : schtasks /End    /TN "low-low-up_PositionsWeb_OnStartup"
REM   Delete: schtasks /Delete /TN "low-low-up_PositionsWeb_OnStartup" /F
REM =====================================================================
setlocal

REM =================== CONFIG (safe to edit) ==========================
set "TASKNAME=low-low-up_PositionsWeb_OnStartup"
set "RUN_BAT=C:\projects\low-low-up\positions-web\run_web_service.bat"
set "RUN_VBS=C:\projects\low-low-up\positions-web\run_web_service_hidden.vbs"
set "WSCRIPT=%SystemRoot%\System32\wscript.exe"
set "RUNAS_USER=%USERDOMAIN%\%USERNAME%"
REM Delay after boot before starting (format mm:ss), 0001:00 = 1 minute
set "START_DELAY=0001:00"
REM =================== END CONFIG =====================================

if not exist "%RUN_BAT%" (
    echo [ERROR] Runner script not found: %RUN_BAT%
    pause
    exit /b 1
)

if not exist "%RUN_VBS%" (
    echo [ERROR] Hidden launcher not found: %RUN_VBS%
    pause
    exit /b 1
)

if not exist "%WSCRIPT%" (
    echo [ERROR] wscript.exe not found: %WSCRIPT%
    pause
    exit /b 1
)

echo [INFO] Cleaning old task (if any): %TASKNAME%
schtasks /Delete /TN "%TASKNAME%" /F >nul 2>&1

echo.
echo [INFO] Creating startup task:
echo        Task Name : %TASKNAME%
echo        Run As    : %RUNAS_USER%
echo        Trigger   : At system startup (delay %START_DELAY%)
echo        Execute   : "%WSCRIPT%" //B "%RUN_VBS%"   (hidden, no cmd window)
echo.

schtasks /Create ^
    /SC ONSTART ^
    /DELAY %START_DELAY% ^
    /TN "%TASKNAME%" ^
    /TR "\"%WSCRIPT%\" //B \"%RUN_VBS%\"" ^
    /RU "%RUNAS_USER%" ^
    /F

set "EC=%ERRORLEVEL%"

echo.
if %EC% EQU 0 (
    echo [OK] Task created successfully.
    echo.
    echo Verify now without reboot:
    echo   schtasks /Run /TN "%TASKNAME%"
    echo Then open http://127.0.0.1:8000 ; log: positions-web\logs\web.log
) else (
    echo [ERROR] schtasks /Create FAILED (exitcode=%EC%).
    echo Common causes:
    echo   1. This .bat was NOT launched "As Administrator".
    echo   2. Wrong account password.
    echo   3. Account lacks "Log on as a batch job" right (try SYSTEM account).
)

echo.
pause
endlocal
