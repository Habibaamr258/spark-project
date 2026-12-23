@echo off
cd /d "%~dp0.."
rem Starts Kafka and creates the topic if it isn't there yet.
docker compose up -d --wait kafka
if errorlevel 1 (echo Kafka did not start. Is Docker Desktop open? & pause & exit /b 1)
docker exec openlibrary-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic openlibrary-changes --partitions 1 --replication-factor 1
echo.
echo Kafka is ready on localhost:9092.
pause
