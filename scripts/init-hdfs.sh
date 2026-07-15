#!/bin/bash
# HDFS Initialization Script
# Creates the canonical directory structure per master spec

echo "=========================================="
echo "Initializing HDFS Directory Structure"
echo "=========================================="

# Wait for HDFS to be ready
sleep 10

# Create base directory
hdfs dfs -mkdir -p /user/bda_project

# Create data directories
hdfs dfs -mkdir -p /user/bda_project/data/raw
hdfs dfs -mkdir -p /user/bda_project/data/preprocessed

# Create reports directories
hdfs dfs -mkdir -p /user/bda_project/reports/validation
hdfs dfs -mkdir -p /user/bda_project/reports/visualization

# Create models directories
hdfs dfs -mkdir -p /user/bda_project/models/experiments
hdfs dfs -mkdir -p /user/bda_project/models/best_model
hdfs dfs -mkdir -p /user/bda_project/models/preprocessing_pipeline

# Create checkpoints directory
hdfs dfs -mkdir -p /user/bda_project/checkpoints

# Create logs directory
hdfs dfs -mkdir -p /user/bda_project/logs

# Create MLflow artifacts directory
hdfs dfs -mkdir -p /user/bda_project/mlflow/artifacts

# Create quarantine directory (for validation)
hdfs dfs -mkdir -p /user/bda_project/data/quarantine

# Set permissions (optional, for development)
hdfs dfs -chmod -R 777 /user/bda_project

echo ""
echo "✓ HDFS directory structure created successfully"
echo ""
echo "Verifying structure:"
hdfs dfs -ls -R /user/bda_project

echo ""
echo "=========================================="
echo "HDFS Initialization Complete"
echo "=========================================="
