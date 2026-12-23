@echo off
cd /d "%~dp0.."
rem Starts NiFi (and Kafka, which it needs), then opens it in the browser.
docker volume create openlibrary-nifi-conf-data >nul
docker compose up -d --wait nifi
if errorlevel 1 (echo NiFi did not start. Is Docker Desktop open? & pause & exit /b 1)
start "" https://localhost:8443/nifi
echo.
echo NiFi is ready. The login is in docker-compose.yml.
echo First time on this computer, and the canvas is empty? Run: python setup_flow.py
pause
