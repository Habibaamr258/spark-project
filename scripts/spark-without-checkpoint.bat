@echo off
cd /d "%~dp0.."
rem Counts everything in Kafka again from the first message. Ctrl+C stops it.
rem It uses a new temporary folder each time, so your saved checkpoint is not touched.
rem Change this line if your Spark is in another folder (path inside WSL).
set "SPARK=~/bigdata/spark-3.5.9-bin-hadoop3"
wsl -d Ubuntu -e bash -c "SPARK_ENV_LOADED=1 JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 PYTHONDONTWRITEBYTECODE=1 %SPARK%/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 spark/openlibrary_stream.py --output-mode complete --checkpoint $(mktemp -d /tmp/ol-fresh-XXXXXX) %*"
pause
