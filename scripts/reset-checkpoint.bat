@echo off
cd /d "%~dp0.."
rem Needed after "docker compose down" (it deletes Kafka's messages) or after changing the Spark code.
rem The old checkpoint is renamed, not deleted.
wsl -d Ubuntu -e bash -c "if pgrep -f '[o]penlibrary_stream.py.*ol-checkpoint' >/dev/null; then echo Spark is using it. Run stop-spark.bat first.; elif [ -d ~/ol-checkpoint ]; then N=~/ol-checkpoint.old-$(date +%%Y%%m%%d-%%H%%M%%S); mv ~/ol-checkpoint $N && echo Done. Old one kept as $N; else echo There is no checkpoint to reset.; fi"
pause
