@echo off
cd /d "%~dp0.."
rem Asks what to send, then puts it in the Kafka topic. For testing only.
python scripts\send_messages.py %*
pause
