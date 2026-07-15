# 🧠 Big Data Analytics Platform

## **End-to-End Big Data Analytics with Distributed Processing, Validation, ML Training, and Real-Time Inference**

[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-black?logo=apache-kafka)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apache-spark&logoColor=white)](https://spark.apache.org/)
[![Apache Hadoop](https://img.shields.io/badge/Apache%20Hadoop-66CCFF?logo=apache-hadoop&logoColor=black)](https://hadoop.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)
[![MLflow](https://img.shields.io/badge/MLflow-0194E2?logo=mlflow&logoColor=white)](https://mlflow.org/)

---

## 📋 **Table of Contents**

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Technology Stack](#technology-stack)
4. [Prerequisites](#prerequisites)
5. [Quick Start](#quick-start)
6. [Detailed Setup](#detailed-setup)
7. [Usage Guide](#usage-guide)
8. [Pipeline Flow](#pipeline-flow)
9. [Validation & Quality Gates](#validation--quality-gates)
10. [Model Training & Comparison](#model-training--comparison)
11. [Real-Time Prediction](#real-time-prediction)
12. [Troubleshooting](#troubleshooting)
13. [Viva/Demo Guide](#vivademo-guide)

---

## 🎯 **Overview**

This project implements a **production-grade Big Data Analytics platform** following strict architectural constraints:

### **Core Features**
✅ **Direct Kaggle → HDFS Ingestion** (Zero local storage, containerized)
✅ **Structured Parquet Architecture** (Standardized data lake format)
✅ **Scala Preprocessing** (Refactored to handle structured data & subdirectories)
✅ **Spark SQL Data Validation** with quality gates  
✅ **Multi-model ML training** (Logistic Regression, Random Forest, GBT)  
✅ **MLflow Model Registry** with HDFS backend  
✅ **Real-Time Inference** (Via Docker-Spark integration)
✅ **Universal Auto-Reset** (One-command system setup & dependency management)
✅ **Complete Streamlit UI**  

### **Hard Constraints (STRICT COMPLIANCE)**
❌ **NO local file storage** (No `/tmp`, no container FS writes during ingestion)  
✅ **HDFS is the ONLY persistent storage**  
✅ **Scala is used ONLY in preprocessing**  
✅ **Validation MUST be done using Spark SQL**  

---

## 🏗️ **Architecture**

```
┌─────────────────┐
│   Streamlit UI  │ (Control + Visualization)
└────────┬────────┘
         │
    ┌────▼────┐
    │ FastAPI │ (Backend Orchestration)
    └────┬────┘
         │
         ▼
┌────────────────┐      ┌─────────────┐
│   Kaggle API   │─────▶│ spark-master│ (Direct Ingestion)
└────────────────┘      └──────┬──────┘
                               │
                          ┌────▼────┐
                          │   HDFS  │ (/data/raw/csv/<dataset>/)
                          └────┬────┘
                               │
                    ┌──────────▼──────────┐
                    │ Spark Preprocessing │ (Scala Refactored)
                    └──────────┬──────────┘
                               │
                          ┌────▼────┐
                          │   HDFS  │ (/data/preprocessed/)
                          └────┬────┘
                               │
                    ┌──────────▼───────────┐
                    │ Spark SQL Validation │ (Quality Gates)
                    └──────────┬───────────┘
                               │ (PASS/FAIL)
                               ▼
                       ┌───────────────┐
                       │  ML Training  │ (Python: LR, RF, GBT)
                       └───────┬───────┘
                               │
                         ┌─────▼─────┐
                         │   MLflow  │ (Model Registry)
                         └─────┬─────┘
                               │
                          ┌────▼──────┐
                          │   HDFS    │ (/models/best_model/)
                          └─────────────────────────┘
```

---

## 🛠️ **Technology Stack**

| **Layer**               | **Tool**                       | **Language** | **Port** |
|-------------------------|--------------------------------|--------------|----------|
| UI                      | Streamlit                      | Python       | 8501     |
| Backend API             | FastAPI                        | Python       | 8000     |
| Dataset Ingestion       | Kaggle API (via Spark Master)  | Python/CLI   | —        |
| **Storage (ONLY)**      | **HDFS**                       | —            | 9870     |
| Preprocessing           | Apache Spark                   | **Scala**    | —        |
| Validation              | Spark SQL                      | Python       | —        |
| ML Training / Tracking  | Spark MLlib + MLflow           | Python       | 5000     |
| Orchestration           | Apache Airflow                 | Python       | 8081     |
| Maintenance             | Universal Reset Script         | Batch        | —        |

---

## 💻 **System Requirements**
This project requires a robust environment to run 8+ concurrent Docker services.
*   **RAM:** 12GB Minimum (16GB Recommended)
*   **CPU:** 4-8 Cores
*   **Storage:** 10GB+ Free
*   **Detailed Specs:** [SYSTEM_REQUIREMENTS.md](./SYSTEM_REQUIREMENTS.md)

---

## 🚀 **Quick Start (Automated)**

The system is now fully automated via a universal reset and setup script.

```powershell
# 1. Start / Reset all services and install ALL dependencies
.\reset-all.bat
# (Type YES when prompted. This handles Docker, HDFS, Pip packages, and Venv)

# 2. Start API server
cd api
..\venv\Scripts\python.exe -m uvicorn main:app --host 0.0.0.0 --port 8000

# 3. Start UI (new terminal)
cd ui
..\venv\Scripts\python.exe -m streamlit run app.py
```
# 7. Access the application
# UI: http://localhost:8501
# API: http://localhost:8000/docs
# Airflow: http://localhost:8081 (user: admin, pass: admin)
# MLflow: http://localhost:5000
# HDFS: http://localhost:9870
```

---

## 📖 **Detailed Setup**

### **Step 1: Clone & Navigate**
```powershell
cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project"
```

### **Step 2: Start Docker Services**
```powershell
docker-compose up -d
```

**Services started:**
- Zookeeper (Kafka coordination)
- Kafka (Message streaming)
- HDFS NameNode & DataNode
- Spark Master & Worker
- Airflow Webserver & Scheduler
- MLflow Tracking Server

### **Step 3: Initialize HDFS**
```powershell
.\scripts\init-hdfs.bat
```

**Verifies creation of:**
```
/user/bda_project/
├── data/raw/
├── data/preprocessed/
├── data/quarantine/
├── reports/validation/
├── reports/visualization/
├── models/best_model/
├── models/preprocessing_pipeline/
├── mlflow/artifacts/
└── logs/
```

### **Step 4: Build Scala Preprocessing Module**
```powershell
cd spark\preprocessing
sbt package
```

**Output:** `target/scala-2.12/bdapreprocessing_2.12-1.0.jar`

### **Step 5: Start API Server**
```powershell
cd ..\..\api
pip install -r requirements.txt
uvicorn main:app --reload --host 0.0.0.0 --port 8000
```

### **Step 6: Start Streamlit UI**
```powershell
# New terminal
cd ui
pip install -r requirements.txt
streamlit run app.py
```

---

## 📱 **Usage Guide**

### **Access Points**

| **Service**      | **URL**                     | **Credentials**        |
|------------------|-----------------------------|------------------------|
| **Streamlit UI** | http://localhost:8501       | —                      |
| **API Docs**     | http://localhost:8000/docs  | —                      |
| **Airflow**      | http://localhost:8081       | admin / admin          |
| **MLflow**       | http://localhost:5000       | —                      |
| **HDFS Web UI**  | http://localhost:9870       | —                      |
| **Spark Master** | http://localhost:8080       | —                      |

### **End-to-End Workflow via UI**

#### **1. Dataset Ingestion**
1. Navigate to **Dataset Source** tab
2. Paste Kaggle dataset URL (e.g., `https://www.kaggle.com/datasets/yasserh/titanic-dataset`)
3. Click **Download & Ingest**
4. Monitor streaming progress

#### **2. Preprocessing**
1. View raw data statistics
2. Select preprocessing options:
   - Missing value strategy
   - Encoding method (OneHot/Label)
   - Scaling method (Standard/MinMax)
3. Click **Run Preprocessing**
4. Wait for Scala job completion

#### **3. Validation**
- Automatically runs after preprocessing
- View validation report
- **If FAIL:** Pipeline stops, review quarantined data
- **If PASS:** Proceed to training

#### **4. Training**
1. Select models to train (can select all 3)
2. Click **Train Models**
3. View real-time metrics
4. Compare model performance table

#### **5. Prediction**
- **Single Prediction:** Enter feature values manually
- **Batch Prediction:** Upload CSV file
- View predictions in real-time

---

## 🔄 **Pipeline Flow**

### **Canonical Data Flow**

```
UI Input
   ↓
FastAPI /ui/dataset/kaggle
   ↓
KaggleIngestor (Python) → Kafka (csv_raw_topic)
   ↓
Spark Streaming Consumer → HDFS (/data/raw/)
   ↓
Airflow DAG Trigger
   ↓
Task 1: Preprocessor.scala → HDFS (/data/preprocessed/)
   ↓
Task 2: validate_data.py (Spark SQL)
   ├─ PASS → Continue
   └─ FAIL → sys.exit(1) → STOP PIPELINE
   ↓
Task 3: train_model.py (LR, RF, GBT)
   ↓
MLflow Registry + HDFS (/models/best_model/)
   ↓
Spark Streaming Predict (Kafka → Predictions)
```

---

## ✅ **Validation & Quality Gates**

### **Validation Checks (Spark SQL)**

1. **Schema Validation**
   - Verify 'features' column exists
   - Check data types

2. **Dataset Completeness**
   - Row count > 0
   - Minimum rows threshold

3. **Null Analysis**
   - Per-column null percentage < 50%
   - Flag high-null columns

4. **Feature Vector Validation**
   - Null feature vectors < 10%
   - Quarantine invalid rows to HDFS

5. **Statistical Summary**
   - Min, Max, Mean, StdDev for numeric columns

6. **Label Distribution**
   - Class balance analysis

### **Validation Reports**

**Location:** `hdfs://namenode:9000/user/bda_project/reports/validation/`

**Output:** JSON with:
- Status: PASS/FAIL
- Checks passed/failed
- Quarantine summary
- Statistical metrics

**Failure Behavior:**
```python
if validation_status == "FAIL":
    sys.exit(1)  # Pipeline stops, Airflow marks task failed
```

---

## 🤖 **Model Training & Comparison**

### **Models Trained**

1. **Logistic Regression** (baseline)
2. **Random Forest Classifier** (ensemble)
3. **Gradient Boosted Trees** (advanced ensemble)

### **Metrics Evaluated**

- **Accuracy**
- **Weighted Precision**
- **Weighted Recall**
- **F1 Score** (used for best model selection)
- **AUC** (if binary classification)

### **Best Model Selection**

- Ranked by **F1 Score**
- Registered to MLflow
- Saved to HDFS at `/user/bda_project/models/best_model/`
- Comparison report saved to `/user/bda_project/reports/model_comparison/`

---

## ⚡ **Real-Time Prediction**

### **Start Streaming Prediction Service**

```powershell
docker exec -it spark-master spark-submit /opt/spark/app/spark/streaming/predict.py
```

### **Send Prediction Request via API**

```powershell
curl -X POST "http://localhost:8000/predict/json" `
  -H "Content-Type: application/json" `
  -d '{"data": {"feature1": 5.1, "feature2": 3.5, "feature3": 1.4, "feature4": 0.2}}'
```

### **Flow**

```
Client → FastAPI → Kafka (prediction_input_topic)
   ↓
Spark Streaming Consumer
   ↓
Load Best Model + Preprocessing Pipeline
   ↓
Transform & Predict
   ↓
Kafka (predictions_output_topic) → FastAPI → Client
```

---

## 🐛 **Troubleshooting**

### **Issue: Docker containers not starting**

```powershell
docker-compose down
docker-compose up -d --build
```

### **Issue: HDFS directories not created**

```powershell
docker exec namenode hdfs dfs -mkdir -p /user/bda_project
.\scripts\init-hdfs.bat
```

### **Issue: Kafka connection refused**

- Wait 30-60 seconds after `docker-compose up`
- Check Kafka container: `docker logs kafka`

### **Issue: Scala preprocessing jar not found**

```powershell
cd spark\preprocessing
sbt clean
sbt package
```

### **Issue: Validation always fails**

- Check validation config: `spark/validation/validation_config.json`
- Review quarantined data: HDFS `/user/bda_project/data/quarantine/`

### **Issue: MLflow not tracking models**

- Verify MLflow server running: http://localhost:5000
- Check training script MLflow URI: `http://mlflow-server:5000`

---

## 🎓 **Viva/Demo Guide**

### **Recommended Demo Flow (15-20 minutes)**

#### **1. Architecture Explanation (3 mins)**
- Show architecture diagram
- Explain HDFS-only storage constraint
- Highlight Scala preprocessing requirement

#### **2. Live Dataset Ingestion (3 mins)**
- Use Titanic dataset: `https://www.kaggle.com/datasets/yasserh/titanic-dataset`
- Show Streamlit UI ingestion
- Monitor Kafka topic: `docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic csv_raw_topic --max-messages 5`

#### **3. Preprocessing Demo (2 mins)**
- Trigger Scala preprocessing
- Show HDFS before/after: `docker exec namenode hdfs dfs -ls -R /user/bda_project/data/`

#### **4. Validation PASS Scenario (2 mins)**
- Run validation
- Show validation report

#### **5. Validation FAIL Scenario (3 mins)**
**Prepare beforehand:** Corrupt dataset with 60% nulls
- Run validation
- Show exit code 1
- Show Airflow DAG stopping

#### **6. Model Training & Comparison (4 mins)**
- Train all 3 models
- Show MLflow UI with logged experiments
- Display comparison table

#### **7. Real-Time Prediction (3 mins)**
- Start streaming service
- Send test prediction
- Show result

### **Sample Kaggle Datasets for Demo**

| **Dataset** | **URL** | **Use Case** |
|-------------|---------|--------------|
| Titanic | https://www.kaggle.com/datasets/yasserh/titanic-dataset | Binary classification |
| Iris | https://www.kaggle.com/datasets/arshid/iris-flower-dataset | Multi-class |
| Heart Disease | https://www.kaggle.com/datasets/johnsmith88/heart-disease-dataset | Binary classification |

### **Viva Questions & Answers**

**Q: Why HDFS only? Why not local storage?**  
**A:** Big data systems require distributed storage. HDFS provides fault tolerance, replication, and scalability. Local storage breaks in multi-node deployments.

**Q: Why use Scala for preprocessing only?**  
**A:** Demonstrates language separation in big data pipelines. Scala is native to Spark, providing better performance for transformations.

**Q: What happens if validation fails?**  
**A:** The pipeline stops immediately with exit code 1. Airflow marks the task as failed, preventing downstream tasks (training) from running.

**Q: How do you handle real-time predictions?**  
**A:** Spark Structured Streaming consumes from Kafka, applies preprocessing pipeline and model, streams predictions back to Kafka.

**Q: Why use Kafka?**  
**A:** Decouples ingestion from processing. Provides buffering, replay capability, and supports both batch and streaming paradigms.

---

## 📄 **License**

This project is for educational purposes (Big Data Analytics Course Project, Semester 6).

---

## 👥 **Contributors**

- [Your Name]
- [Team Member Names]

---

## 📞 **Support**

For issues or questions:
1. Check [Troubleshooting](#troubleshooting) section
2. Review logs: `docker-compose logs [service-name]`
3. Contact team members

---

**Built with ❤️ for Big Data Analytics Project**
