@echo off
REM Startup script for Big Data Analytics ML Ops Platform
REM This script starts all services in the correct order

echo ================================================
echo Big Data Analytics - ML Ops Platform
echo Starting all services...
echo ================================================

echo.
echo [1/5] Checking Docker Desktop...
docker --version >nul 2>&1
if errorlevel 1 (
    echo ERROR: Docker is not running!
    echo Please start Docker Desktop and try again.
    pause
    exit /b 1
)
echo ✓ Docker is running

echo.
echo [2/5] Starting infrastructure services (Kafka, HDFS, Spark, Airflow, MLflow)...
docker-compose up -d
echo ✓ Docker services started
echo ⏳ Waiting 30 seconds for services to initialize...
timeout /t 30 /nobreak >nul

echo.
echo [3/5] Checking if Scala JAR exists...
if exist "spark\preprocessing\target\scala-2.12\bdapreprocessing_2.12-1.0.jar" (
    echo ✓ Scala JAR found
) else (
    echo ⚠ Scala JAR not found!
    echo Please run: cd spark\preprocessing ^&^& sbt package
    echo Continuing anyway...
)

echo.
echo [4/5] Starting FastAPI Backend...
start "BDA-API" cmd /k "cd api && pip install -r requirements.txt >nul 2>&1 && uvicorn main:app --reload --port 8000"
echo ✓ API starting on http://localhost:8000
timeout /t 5 /nobreak >nul

echo.
echo [5/5] Starting Streamlit UI...
start "BDA-UI" cmd /k "cd ui && pip install -r requirements.txt >nul 2>&1 && streamlit run app.py"
echo ✓ UI starting on http://localhost:8501

echo.
echo ================================================
echo 🎉 All services started successfully!
echo ================================================
echo.
echo Access points:
echo   • Streamlit UI:  http://localhost:8501
echo   • FastAPI:       http://localhost:8000
echo   • API Docs:      http://localhost:8000/docs
echo   • HDFS:          http://localhost:9870
echo   • Spark:         http://localhost:8080
echo   • Airflow:       http://localhost:8081
echo   • MLflow:        http://localhost:5000
echo.
echo ⏳ Please wait 1-2 minutes for UI to fully load...
echo.
echo Press any key to open the UI in your browser...
pause >nul

start http://localhost:8501

echo.
echo ================================================
echo To stop all services, run: stop-all.bat
echo ================================================
