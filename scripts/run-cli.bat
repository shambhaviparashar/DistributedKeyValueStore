@echo off
REM Run the CLI client

echo === RAFT KV Store CLI ===

cd /d %~dp0..

call mvnw.cmd exec:java -pl client

pause
