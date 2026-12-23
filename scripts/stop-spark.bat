@echo off
cd /d "%~dp0.."
rem Stops every running copy of the Spark job, the same way Ctrl+C does. The checkpoint is kept.
wsl -d Ubuntu -e bash -c "P=[o]penlibrary_stream.py; pkill -INT -f $P || { echo Spark was not running.; exit 0; }; for i in $(seq 20); do pgrep -f $P >/dev/null || { echo Spark stopped.; exit 0; }; sleep 1; done; echo Spark is still stopping. Close its window."
if not "%1"=="nopause" pause
