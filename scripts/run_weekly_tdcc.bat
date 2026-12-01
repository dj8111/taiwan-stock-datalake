@echo off
setlocal enabledelayedexpansion
chcp 65001 >nul
set PYTHONIOENCODING=utf-8
cd /d "%~dp0\.."

if not exist "logs" mkdir "logs"
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd"') do set TODAY=%%i
set LOGFILE=logs\weekly_tdcc_%TODAY%.log

echo ============================================================ >> "%LOGFILE%"
echo [%DATE% %TIME%] Starting TDCC Weekly Ingest >> "%LOGFILE%"
echo ============================================================ >> "%LOGFILE%"

where py >nul 2>nul
if %ERRORLEVEL% EQU 0 (
    py -3.12 scripts\fetch_tdcc.py >> "%LOGFILE%" 2>&1
    py -3.12 scripts\fetch_tdcc_issuance.py >> "%LOGFILE%" 2>&1
) else (
    python scripts\fetch_tdcc.py >> "%LOGFILE%" 2>&1
    python scripts\fetch_tdcc_issuance.py >> "%LOGFILE%" 2>&1
)

set EXIT_CODE=%ERRORLEVEL%
echo [%DATE% %TIME%] Finished with exit code %EXIT_CODE% >> "%LOGFILE%"
exit /b %EXIT_CODE%
