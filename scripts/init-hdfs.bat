@echo off
REM HDFS Initialization Script for Windows
REM Creates the canonical directory structure per master spec

echo ==========================================
echo Initializing HDFS Directory Structure
echo ==========================================

REM Wait for HDFS to be ready
timeout /t 10 /nobreak

docker exec namenode hdfs dfs -mkdir -p /user/bda_project
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/data/raw
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/data/preprocessed
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/reports/validation
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/reports/visualization
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/models/experiments
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/models/best_model
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/models/preprocessing_pipeline
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/checkpoints
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/logs
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/mlflow/artifacts
docker exec namenode hdfs dfs -mkdir -p /user/bda_project/data/quarantine
docker exec namenode hdfs dfs -chmod -R 777 /user/bda_project

echo.
echo HDFS directory structure created successfully
echo.
echo Verifying structure:
docker exec namenode hdfs dfs -ls -R /user/bda_project

echo.
echo ==========================================
echo HDFS Initialization Complete
echo ==========================================
pause
