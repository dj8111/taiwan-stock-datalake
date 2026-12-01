@echo off
setlocal enabledelayedexpansion
chcp 65001 >nul
set PYTHONIOENCODING=utf-8
cd /d "%~dp0\.."

if not exist "logs" mkdir "logs"
if not exist "archives" mkdir "archives"

for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd"') do set TODAY=%%i
for /f %%i in ('powershell -NoProfile -Command "((Get-Date).Year - 1)"') do set PREV_YEAR=%%i
if not "%~1"=="" set PREV_YEAR=%~1

set LOGFILE=logs\archive_%TODAY%.log
echo ============================================================ >> "%LOGFILE%"
echo [%DATE% %TIME%] Starting Archive for Year %PREV_YEAR% >> "%LOGFILE%"
echo ============================================================ >> "%LOGFILE%"

where py >nul 2>nul
if %ERRORLEVEL% EQU 0 (
    py -3.12 scripts\archive_storage.py --year %PREV_YEAR% >> "%LOGFILE%" 2>&1
) else (
    python scripts\archive_storage.py --year %PREV_YEAR% >> "%LOGFILE%" 2>&1
)
set EXIT_CODE=%ERRORLEVEL%

if exist "taiwan_stock_%PREV_YEAR%.tar.gz" move /y "taiwan_stock_%PREV_YEAR%.tar.gz" "archives\" >nul
if exist "taiwan_stock_%PREV_YEAR%.tar.gz.sha256" move /y "taiwan_stock_%PREV_YEAR%.tar.gz.sha256" "archives\" >nul

echo [%DATE% %TIME%] Finished with exit code %EXIT_CODE% >> "%LOGFILE%"
exit /b %EXIT_CODE%
