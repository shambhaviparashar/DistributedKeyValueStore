@echo off
REM Start a 9-node 3-shard cluster

echo === RAFT Distributed KV Store - Multi-Shard Demo ===
echo Starting 9-node 3-shard cluster...

cd /d %~dp0..

REM Build the project first
call mvnw.cmd clean install -DskipTests

REM Run the multi-shard demo
call mvnw.cmd exec:java -pl demo -Dexec.args="multi-shard"

pause
