@echo off
REM ============================================================================
REM QUICK HDFS RESET - Cleans only HDFS data, keeps services running
REM ============================================================================
REM This is a faster reset that only cleans HDFS without restarting services
REM Use this when you just want to re-run the data pipeline
REM ============================================================================

echo.
echo ================================================================================
echo QUICK HDFS RESET
echo ================================================================================
echo.
echo This will DELETE all data in HDFS but keep services running.
echo.
set /p CONFIRM="Continue? (Type YES to confirm): "

if not "%CONFIRM%"=="YES" (
    echo.
    echo Reset cancelled.
    echo.
    pause
    exit /b 0
)

echo.
echo [1/4] Stopping any running Spark jobs...
docker exec spark-master pkill -f spark 2>nul
timeout /t 2 /nobreak >nul
echo      Done

echo [2/4] Removing all data from HDFS...
docker exec namenode hdfs dfs -rm -r /user/bda_project/* 2>nul
echo      Done

echo [3/4] Recreating HDFS directory structure...
call scripts\init-hdfs.bat
echo      Done

echo [4/4] Verifying HDFS directories...
docker exec namenode hdfs dfs -ls /user/bda_project/
echo      Done

echo.
echo ================================================================================
echo HDFS RESET COMPLETE!
echo ================================================================================
echo.
echo HDFS is now clean and ready for a fresh pipeline run.
echo.
pause
