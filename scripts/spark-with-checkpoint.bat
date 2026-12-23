@echo off
cd /d "%~dp0.."
rem Continues where Spark stopped last time. Ctrl+C stops it.
rem Change this line if your Spark is in another folder (path inside WSL).
set "SPARK=~/bigdata/spark-3.5.9-bin-hadoop3"
wsl -d Ubuntu -e bash -c "pgrep -f '[o]penlibrary_stream.py.*ol-checkpoint' >/dev/null"
if not errorlevel 1 (echo Spark is already running with this checkpoint. Run stop-spark.bat first. & pause & exit /b 1)
wsl -d Ubuntu -e bash -c "SPARK_ENV_LOADED=1 JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 PYTHONDONTWRITEBYTECODE=1 %SPARK%/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 spark/openlibrary_stream.py --output-mode complete --checkpoint ~/ol-checkpoint %*"
pause
