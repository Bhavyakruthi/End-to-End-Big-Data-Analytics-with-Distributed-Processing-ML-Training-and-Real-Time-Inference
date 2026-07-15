# 🧪 Testing & Validation Guide

## **Complete Testing Strategy for Big Data Analytics Platform**

This guide provides comprehensive testing procedures to validate the platform before demo/viva.

---

## 📋 **Pre-Testing Checklist**

Before running any tests, ensure:

- [ ] Docker Desktop is running
- [ ] All services started: `docker-compose up -d`
- [ ] Waited 60+ seconds for Kafka initialization
- [ ] HDFS initialized: `.\scripts\init-hdfs.bat`
- [ ] Scala JAR built: `cd spark\preprocessing && sbt package`
- [ ] API server running: `cd api && uvicorn main:app --reload`
- [ ] Kaggle API credentials configured in `~/.kaggle/kaggle.json`

---

## 🔬 **Test Suite 1: Infrastructure Validation**

### **1.1 Docker Services Test**

```powershell
# Check all containers are running
docker ps

# Expected containers (9 total):
# - kafka
# - zookeeper
# - namenode
# - datanode
# - spark-master
# - spark-worker
# - airflow-webserver
# - airflow-scheduler
# - mlflow-server
```

**Expected Result:** All 9 containers in "Up" status

### **1.2 Service Accessibility Test**

```powershell
# Test API
curl http://localhost:8000/health

# Test HDFS Web UI
Start-Process "http://localhost:9870"

# Test Spark Master UI
Start-Process "http://localhost:8080"

# Test MLflow UI
Start-Process "http://localhost:5000"

# Test Airflow UI
Start-Process "http://localhost:8081"
```

**Expected Result:** All services respond with 200 OK or show UI

### **1.3 HDFS Structure Validation**

```powershell
docker exec namenode hdfs dfs -ls -R /user/bda_project/
```

**Expected Output:**
```
/user/bda_project/data/raw
/user/bda_project/data/preprocessed
/user/bda_project/data/quarantine
/user/bda_project/reports/validation
/user/bda_project/reports/visualization
/user/bda_project/models/best_model
/user/bda_project/models/preprocessing_pipeline
/user/bda_project/mlflow/artifacts
/user/bda_project/checkpoints
/user/bda_project/logs
```

---

## 🧬 **Test Suite 2: Data Ingestion**

### **2.1 Kaggle Dataset Ingestion Test**

```powershell
# Using API
curl -X POST "http://localhost:8000/ui/dataset/kaggle" `
  -H "Content-Type: application/json" `
  -d '{\"dataset_url\": \"https://www.kaggle.com/datasets/yasserh/titanic-dataset\"}'
```

**Expected Result:**
- ✅ `{"success": true}`
- ✅ Files streamed to Kafka
- ✅ No local files remain

**Validation:**
```powershell
# Check Kafka topic has messages
docker exec -it kafka kafka-console-consumer `
  --bootstrap-server localhost:9092 `
  --topic csv_raw_topic `
  --max-messages 5
```

### **2.2 Kafka to HDFS Test**

```powershell
# Start streaming consumer
docker exec -it spark-master spark-submit `
  /opt/spark/app/spark/ingestion/ingest_to_hdfs.py
```

**Expected Result:**
- ✅ Consumer starts without errors
- ✅ Data appears in HDFS

**Validation:**
```powershell
docker exec namenode hdfs dfs -ls /user/bda_project/data/raw/csv/
```

---

## ⚙️ **Test Suite 3: Preprocessing (Scala)**

### **3.1 Scala JAR Compilation Test**

```powershell
cd spark\preprocessing
sbt clean
sbt package
```

**Expected Output:**
```
[success] Total time: X s
```

**Validation:**
```powershell
# Check JAR exists
dir target\scala-2.12\bdapreprocessing_2.12-1.0.jar
```

### **3.2 Preprocessing Execution Test**

```powershell
docker exec -it spark-master spark-submit `
  --class Preprocessor `
  /opt/spark/app/spark/preprocessing/target/scala-2.12/bdapreprocessing_2.12-1.0.jar
```

**Expected Output:**
```
Preprocessing complete. Data written to hdfs://namenode:9000/user/bda_project/data/preprocessed/
Pipeline model saved to hdfs://namenode:9000/user/bda_project/models/preprocessing_pipeline
```

**Validation:**
```powershell
docker exec namenode hdfs dfs -ls /user/bda_project/data/preprocessed/
docker exec namenode hdfs dfs -ls /user/bda_project/models/preprocessing_pipeline/
```

---

## ✅ **Test Suite 4: Validation (PASS Scenario)**

### **4.1 Validation Execution Test**

```powershell
docker exec -it spark-master spark-submit `
  /opt/spark/app/spark/validation/validate_data.py
```

**Expected Output:**
```
DATA VALIDATION USING SPARK SQL (Enhanced)
============================================================
CHECK 1: SCHEMA VALIDATION - PASS
CHECK 2: DATA COMPLETENESS - PASS
CHECK 3: NULL VALUE ANALYSIS - PASS
CHECK 4: FEATURE VECTOR VALIDATION - PASS
CHECK 5: STATISTICAL ANALYSIS - PASS
CHECK 6: DATA DISTRIBUTION - PASS

VALIDATION SUMMARY
============================================================
Checks Passed: 6/6
Overall Status: PASS
✅ VALIDATION PASSED - Data is ready for training
```

**Exit Code Validation:**
```powershell
echo $LASTEXITCODE
# Expected: 0
```

**Report Validation:**
```powershell
docker exec namenode hdfs dfs -cat /user/bda_project/reports/validation/latest/*
```

---

## ❌ **Test Suite 5: Validation (FAIL Scenario)**

### **5.1 Prepare Corrupted Dataset**

**Manual step:** Create a CSV with >50% null values and ingest it.

### **5.2 Run Validation on Corrupted Data**

```powershell
docker exec -it spark-master spark-submit `
  /opt/spark/app/spark/validation/validate_data.py
```

**Expected Output:**
```
CHECK 3: NULL VALUE ANALYSIS - WARNING/FAIL
✗ FAIL: Too many null feature vectors (>10%)
❌ VALIDATION FAILED - Pipeline will not proceed
```

**Exit Code Validation:**
```powershell
echo $LASTEXITCODE
# Expected: 1
```

### **5.3 Verify Training is Blocked**

```powershell
# Try to run training (should not proceed if validation failed)
docker exec -it spark-master spark-submit `
  /opt/spark/app/spark/training/train_model.py
```

**Expected:** Training should require validation to pass first

---

## 🤖 **Test Suite 6: ML Training**

### **6.1 Training Execution Test**

```powershell
docker exec -it spark-master spark-submit `
  /opt/spark/app/spark/training/train_model.py
```

**Expected Output:**
```
ML MODEL TRAINING
============================================================
Training LogisticRegression...
  ✓ Training complete
  📈 Metrics:
    • accuracy: 0.XXXX
    • precision: 0.XXXX
    • recall: 0.XXXX
    • f1: 0.XXXX

Training RandomForest...
  ✓ Training complete
  📈 Metrics: ...

Training GradientBoostedTrees...
  ✓ Training complete
  📈 Metrics: ...

MODEL COMPARISON
============================================================
🏆 BEST MODEL: [ModelName] (F1: 0.XXXX)
✅ MODEL TRAINING COMPLETE
```

**Exit Code Validation:**
```powershell
echo $LASTEXITCODE
# Expected: 0
```

### **6.2 MLflow Tracking Validation**

```powershell
# Open MLflow UI
Start-Process "http://localhost:5000"
```

**Validation Checklist:**
- [ ] Experiment "BDA_Project_Experiment" exists
- [ ] All 3 models logged as separate runs
- [ ] Metrics visible (accuracy, precision, recall, F1, AUC)
- [ ] Best model run exists
- [ ] Artifacts stored (should point to HDFS)

### **6.3 Model Storage Validation**

```powershell
docker exec namenode hdfs dfs -ls -R /user/bda_project/models/best_model/
```

**Expected:** Model files (metadata, data folders)

---

## ⚡ **Test Suite 7: Real-Time Prediction**

### **7.1 Prediction Service Test**

```powershell
# Test single prediction via API
curl -X POST "http://localhost:8000/predict/json" `
  -H "Content-Type: application/json" `
  -d '{\"data\": {\"feature1\": 5.1, \"feature2\": 3.5, \"feature3\": 1.4, \"feature4\": 0.2}}'
```

**Expected Result:**
```json
{
  "status": "Prediction request queued",
  "data": {...}
}
```

### **7.2 Streaming Prediction Test**

```powershell
# Start streaming prediction service
docker exec -it spark-master spark-submit `
  /opt/spark/app/spark/streaming/predict.py
```

**Expected:** Service starts and waits for Kafka messages

**Send test prediction:**
```powershell
# In another terminal, send prediction via API
curl -X POST "http://localhost:8000/predict/json" `
  -H "Content-Type: application/json" `
  -d '{\"data\": {\"feature1\": 5.1, \"feature2\": 3.5, \"feature3\": 1.4, \"feature4\": 0.2}}'
```

**Validation:**
```powershell
# Consume predictions from output topic
docker exec -it kafka kafka-console-consumer `
  --bootstrap-server localhost:9092 `
  --topic predictions_output_topic `
  --max-messages 1
```

---

## 🔄 **Test Suite 8: Airflow Orchestration**

### **8.1 Airflow DAG Test**

```powershell
# Access Airflow UI
Start-Process "http://localhost:8081"
# Login: admin / admin
```

**Validation Checklist:**
- [ ] DAG `bda_batch_pipeline` exists
- [ ] DAG has 3 tasks: preprocess_scala, validate_data, train_model
- [ ] Task dependencies are correct (linear: preprocess → validate → train)

### **8.2 DAG Execution Test**

In Airflow UI:
1. Click on `bda_batch_pipeline`
2. Click "Trigger DAG"
3. Monitor execution

**Expected Flow:**
- ✅ preprocess_scala → Success
- ✅ validate_data → Success (if data is good)
- ✅ train_model → Success

**Failure Test:**
- ❌ validate_data → Failed (with corrupted data)
- ⏸️ train_model → Skipped (blocked by validation failure)

---

## 🧪 **Test Suite 9: Automated Test Script**

### **9.1 Run Complete Test Suite**

```powershell
cd tests
python test_platform.py
```

**Expected Output:**
```
BIG DATA ANALYTICS PLATFORM TEST SUITE
========================================
✅ Passed: XX
❌ Failed: 0
📊 Pass Rate: 100.0%

🎉 ALL TESTS PASSED! Platform is ready for demo/viva.
```

---

## 📊 **Test Results Documentation**

### **Create Test Report**

After completing all tests, document results:

```markdown
# Test Execution Report
Date: [YYYY-MM-DD]
Tester: [Your Name]

## Infrastructure Tests
- Docker Services: PASS
- HDFS Structure: PASS
- Service Accessibility: PASS

## Data Pipeline Tests
- Kaggle Ingestion: PASS
- Kafka Streaming: PASS
- Scala Preprocessing: PASS
- Validation PASS Scenario: PASS
- Validation FAIL Scenario: PASS

## ML Pipeline Tests
- Model Training (3 models): PASS
- MLflow Tracking: PASS
- Model Registry: PASS

## Integration Tests
- Real-time Prediction: PASS
- Airflow Orchestration: PASS

## Specification Compliance
- HDFS-only storage: PASS
- Scala preprocessing: PASS
- Spark SQL validation: PASS
- Validation gates: PASS

## Overall Status: ✅ READY FOR DEMO
```

---

## 🎯 **Viva/Demo Preparation**

### **Pre-Demo Checklist**

**1 Day Before:**
- [ ] Run full test suite
- [ ] Prepare clean datasets (Titanic for PASS, corrupted for FAIL)
- [ ] Practice demo flow (15-20 min)
- [ ] Review viva Q&A in README

**1 Hour Before:**
- [ ] Start all Docker services
- [ ] Initialize HDFS
- [ ] Start API and UI
- [ ] Pre-load a successful pipeline run
- [ ] Have MLflow UI ready with experiments

**During Demo:**
- [ ] Show architecture diagram
- [ ] Live Kaggle ingestion (Titanic)
- [ ] Show HDFS data flow
- [ ] Run validation (PASS scenario)
- [ ] Show validation report
- [ ] Demonstrate FAIL scenario  with corrupted data
- [ ] Show model comparison in MLflow
- [ ] Make real-time prediction

---

## 📞 **Troubleshooting Test Failures**

### **If Docker services fail:**
```powershell
docker-compose down
docker-compose up -d --build
timeout /t 60
```

### **If HDFS tests fail:**
```powershell
.\scripts\init-hdfs.bat
```

### **If Kafka tests fail:**
- Wait longer (Kafka takes 60+ seconds)
- Check logs: `docker logs kafka`

### **If validation always fails:**
- Check data quality
- Review `spark/validation/validation_config.json`
- Lower thresholds for testing

### **If training fails:**
- Ensure validation passed first
- Check preprocessing completed
- Verify features column exists

---

## ✅ **Success Criteria**

Your platform is **viva-ready** when:

✅ All infrastructure services accessible  
✅ HDFS directory structure complete  
✅ Kaggle dataset ingests successfully  
✅ Data streams through Kafka to HDFS  
✅ Scala preprocessing JAR builds and runs  
✅ Validation PASS scenario works  
✅ Validation FAIL scenario blocks training  
✅ All 3 models train successfully  
✅ MLflow shows logged experiments  
✅ Best model saved to HDFS  
✅ Real-time prediction works  
✅ Airflow DAG executes correctly  
✅ Automated test suite passes  

---

**🎉 When all tests pass, you're ready to demonstrate!**

For questions or issues, refer to the main [README.md](./README.md) troubleshooting section.
