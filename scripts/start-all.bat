@echo off
cd /d "%~dp0.."
rem Starts Kafka, NiFi and Kafka UI, then Spark in its own window.
docker volume create openlibrary-nifi-conf-data >nul
docker compose -f docker-compose.yml -f docker-compose.kafka-ui.yml up -d --wait
if errorlevel 1 (echo Something did not start. Is Docker Desktop open? & pause & exit /b 1)
docker exec openlibrary-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic openlibrary-changes --partitions 1 --replication-factor 1
start "" https://localhost:8443/nifi
start "" http://localhost:8080
start "Spark" "%~dp0spark-with-checkpoint.bat"
echo.
echo Everything is started. In NiFi, check that InvokeHTTP is running.
pause
