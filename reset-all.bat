@echo off
REM ============================================================================
REM BIG DATA ANALYTICS PLATFORM - COMPLETE RESET SCRIPT
REM ============================================================================
REM This script resets the entire system to a clean slate for fresh demos
REM WARNING: This will DELETE all data in HDFS, Kafka topics, and stop services
REM ============================================================================

echo.
echo ================================================================================
echo BIG DATA ANALYTICS PLATFORM - COMPLETE RESET
echo ================================================================================
echo.
echo WARNING: This will DELETE:
echo   - All data in HDFS (raw data, preprocessed data, models, reports)
echo   - All Kafka topics and messages
echo   - All MLflow experiments and runs
echo   - All Airflow logs
echo.
echo This is IRREVERSIBLE!
echo.
set /p CONFIRM="Are you sure you want to continue? (Type YES to confirm): "

if not "%CONFIRM%"=="YES" (
    echo.
    echo Reset cancelled. No changes made.
    echo.
    pause
    exit /b 0
)

echo.
echo ================================================================================
echo PHASE 1: STOPPING ALL SERVICES
echo ================================================================================
echo.

echo [1/3] Stopping any running Spark jobs...
docker exec spark-master pkill -f spark 2>nul
timeout /t 2 /nobreak >nul
echo      Done

echo [2/3] Stopping Docker services...
docker-compose down
echo      Done

echo [3/3] Waiting for complete shutdown...
timeout /t 5 /nobreak >nul
echo      Done

echo.
echo ================================================================================
echo PHASE 2: RESTARTING INFRASTRUCTURE
echo ================================================================================
echo.

echo [1/3] Starting Docker services...
docker-compose up -d
echo      Done

echo [2/3] Waiting for services to initialize (90 seconds)...
timeout /t 90 /nobreak
echo      Done

echo [3/3] Verifying containers are running...
docker ps
echo      Done

echo.
echo ================================================================================
echo PHASE 2.5: INSTALLING SPARK CONTAINER DEPENDENCIES
echo ================================================================================
echo.
echo Installing all required Python packages into the Spark cluster...

echo [1/3] Installing Kaggle, Pandas, and MLflow...
docker exec spark-master pip install kaggle pandas mlflow --quiet
echo      Done

echo [2/3] Installing ML and Visualization (Scikit-Learn, Seaborn, etc.)...
docker exec spark-master pip install scikit-learn seaborn matplotlib numpy plotly --quiet
echo      Done

echo [3/3] Verifying Spark container installations...
docker exec spark-master pip list | findstr "kaggle pandas mlflow scikit-learn"
if %ERRORLEVEL% EQU 0 (
    echo      Spark dependencies successfully installed ✓
) else (
    echo      WARNING: Some Spark dependencies may have failed to install.
)
echo      Done

echo.
echo ================================================================================
echo PHASE 2.7: INITIALIZING HOST VIRTUAL ENVIRONMENT
echo ================================================================================
echo.

if not exist "venv" (
    echo [1/2] Creating local virtual environment...
    python -m venv venv
    echo      Done
) else (
    echo [1/2] Virtual environment already exists.
)

echo [2/2] Updating host dependencies from requirements.txt...
call "venv\Scripts\activate.bat"
pip install -r requirements.txt --quiet
echo      Done

echo.
echo ================================================================================
echo PHASE 3: CLEANING HDFS DATA
echo ================================================================================
echo.

echo [1/4] Removing all data from HDFS...
docker exec namenode hdfs dfs -rm -r /user/bda_project/* 2>nul
echo      Done

echo [2/4] Waiting for cleanup to complete...
timeout /t 3 /nobreak >nul
echo      Done

echo [3/4] Recreating HDFS directory structure...
call scripts\init-hdfs.bat
echo      Done

echo [4/4] Verifying HDFS directories...
docker exec namenode hdfs dfs -ls -R /user/bda_project/
echo      Done

echo.
echo ================================================================================
echo PHASE 4: CLEANING KAFKA TOPICS
echo ================================================================================
echo.

echo [1/3] Deleting Kafka topic: csv_raw_topic...
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic csv_raw_topic 2>nul
timeout /t 2 /nobreak >nul
echo      Done (topic will be recreated on first use)

echo [2/3] Deleting Kafka topic: prediction_input_topic...
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic prediction_input_topic 2>nul
timeout /t 2 /nobreak >nul
echo      Done (topic will be recreated on first use)

echo [3/3] Deleting Kafka topic: predictions_output_topic...
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic predictions_output_topic 2>nul
timeout /t 2 /nobreak >nul
echo      Done (topic will be recreated on first use)

echo.
echo ================================================================================
echo PHASE 5: CLEANING MLFLOW DATA
echo ================================================================================
echo.

echo [1/2] Removing MLflow experiment data...
docker exec mlflow-server rm -rf /mlflow/mlflow.db 2>nul
docker exec mlflow-server rm -rf /mlflow/mlruns 2>nul
echo      Done

echo [2/2] Restarting MLflow server...
docker-compose restart mlflow-server
timeout /t 5 /nobreak >nul
echo      Done

echo.
echo ================================================================================
echo PHASE 6: CLEANING AIRFLOW DATA (Optional)
echo ================================================================================
echo.

echo [1/2] Clearing Airflow logs...
docker exec airflow-webserver rm -rf /opt/airflow/logs/* 2>nul
echo      Done

echo [2/2] Clearing Airflow DAG run history...
docker exec airflow-webserver airflow db reset -y 2>nul
timeout /t 3 /nobreak >nul
echo      Done

echo.
echo ================================================================================
echo PHASE 7: FINAL VERIFICATION
echo ================================================================================
echo.

echo [1/5] Checking Docker containers status...
docker ps --format "table {{.Names}}\t{{.Status}}" | findstr /R "Up"
echo.

echo [2/5] Verifying HDFS is clean and initialized...
docker exec namenode hdfs dfs -ls /user/bda_project/
echo.

echo [3/5] Verifying Kafka topics are clean...
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
echo.

echo [4/5] Checking MLflow server...
curl -s http://localhost:5000/health >nul 2>&1
if %ERRORLEVEL% EQU 0 (
    echo      MLflow server is running
) else (
    echo      MLflow server is restarting... may take a few more seconds
)
echo.

echo [5/5] Verifying no local CSV files exist...
dir *.csv 2>nul
if %ERRORLEVEL% NEQ 0 (
    echo      No local CSV files found (correct!)
)
echo.

echo.
echo ================================================================================
echo PROJECT RESET & AUTO-SETUP COMPLETE!
echo ================================================================================
echo.
echo Your system is now in a 100% DEMO-READY state:
echo   ✓ HDFS directories recreated (empty)
echo   ✓ Kafka topics deleted (will auto-recreate)
echo   ✓ MLflow experiments cleared
echo   ✓ Airflow logs cleared
echo   ✓ All Docker services running
echo   ✓ ALL dependencies installed in Spark Master
echo   ✓ Local Virtual Environment (venv) updated
echo.
echo You can now proceed with NO manual setup:
echo   1. Start API: cd api ^&^& ..\venv\Scripts\python.exe -m uvicorn main:app --host 0.0.0.0 --port 8000
echo   2. Start UI:  cd ui  ^&^& ..\venv\Scripts\python.exe -m streamlit run app.py
echo.
echo Access Points:
echo   - HDFS Web UI: http://localhost:9870
echo   - MLflow UI:   http://localhost:5000
echo   - API Docs:    http://localhost:8000/docs
echo.
echo ================================================================================
echo.

pause
