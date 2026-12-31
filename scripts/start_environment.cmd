@echo off
REM Enterprise Open Data Lakehouse Platform - Environment Bootstrap
setlocal enabledelayedexpansion

set "SCRIPT_DIR=%~dp0"
set "PROJECT_ROOT=%SCRIPT_DIR%.."
cd /d "%PROJECT_ROOT%"

echo =======================================================
echo   Starting Enterprise Open Data Lakehouse Platform
echo =======================================================
echo.

REM 1. Verify WinUtils for Windows PySpark local operations
if not exist "conf\spark\winutils\hadoop-3.3.6\bin\winutils.exe" (
    echo [Setup] Windows Hadoop binaries (winutils.exe) not found.
    echo [Setup] Running automatic setup script...
    python scripts\setup_winutils.py
)

REM 2. Start Docker containers
echo.
echo [1/2] Starting Docker containers (Kafka KRaft, Spark, Nessie, SeaweedFS S3, Trino)...
docker compose up -d
if errorlevel 1 (
    echo [ERROR] Failed to start Docker containers. Make sure Docker Desktop is running.
    exit /b 1
)

REM 3. Wait for services initialization
echo.
echo [2/2] Waiting for distributed services to initialize (5s)...
timeout /t 5 /nobreak > nul

echo.
echo Lakehouse environment is ready.
echo Use .\scripts\run_iceberg_stream.cmd, .\scripts\run_iceberg_transform.cmd, or "make help" to run jobs.

endlocal
