@echo off
cd /d "%~dp0.."
rem Starts Kafka UI (and Kafka, which it needs), then opens it in the browser.
docker compose -f docker-compose.yml -f docker-compose.kafka-ui.yml up -d --wait kafka-ui
if errorlevel 1 (echo Kafka UI did not start. Is Docker Desktop open? & pause & exit /b 1)
start "" http://localhost:8080
echo.
echo Kafka UI is ready.
pause
