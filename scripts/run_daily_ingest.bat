@echo off
setlocal enabledelayedexpansion
chcp 65001 >nul
set PYTHONIOENCODING=utf-8
cd /d "%~dp0\.."

if not exist "logs" mkdir "logs"
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd"') do set TODAY=%%i
set LOGFILE=logs\daily_ingest_%TODAY%.log

echo ============================================================ >> "%LOGFILE%"
echo [%DATE% %TIME%] Starting TWSE/TPEx/TAIFEX OpenAPI Ingest >> "%LOGFILE%"
echo ============================================================ >> "%LOGFILE%"

where py >nul 2>nul
if %ERRORLEVEL% EQU 0 (
    py -3.12 scripts\fetch_twse_tpex.py --sources twse,tpex,taifex >> "%LOGFILE%" 2>&1
) else (
    python scripts\fetch_twse_tpex.py --sources twse,tpex,taifex >> "%LOGFILE%" 2>&1
)

set EXIT_CODE=%ERRORLEVEL%
echo [%DATE% %TIME%] Finished with exit code %EXIT_CODE% >> "%LOGFILE%"
exit /b %EXIT_CODE%
