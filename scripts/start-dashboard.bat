@echo off
REM Start the RAFT KV Store Dashboard

echo === RAFT Distributed KV Store - Web Dashboard ===
echo.

cd /d %~dp0..

REM Build the project first
call mvnw.cmd clean install -DskipTests -q

echo.
echo Starting dashboard on http://localhost:8080
echo Press Ctrl+C to stop.
echo.

REM Run the dashboard demo
java -cp demo\target\demo-1.0.0-SNAPSHOT.jar com.kv.demo.DashboardDemo

