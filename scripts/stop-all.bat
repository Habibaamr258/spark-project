@echo off
cd /d "%~dp0.."
rem Stops Spark, NiFi, Kafka UI and Kafka. Messages, the NiFi flow and the checkpoint are kept.
call "%~dp0stop-spark.bat" nopause
docker compose -f docker-compose.yml -f docker-compose.kafka-ui.yml stop
pause
