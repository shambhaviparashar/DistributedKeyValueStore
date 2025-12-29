@echo off
REM Start a 3-node single-shard cluster for demo

echo === RAFT Distributed KV Store Demo ===
echo Starting 3-node cluster...

cd /d %~dp0..

REM Build the project first
call mvnw.cmd clean install -DskipTests

REM Run the demo
call mvnw.cmd exec:java -pl demo

pause
