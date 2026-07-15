# 🚀 Big Data Analytics Platform - Quick Start Guide

## ⚡ **30-Minute Setup & Demo**

This guide gets you from zero to a working Big Data pipeline in 30 minutes.

---

## 📋 **Prerequisites Checklist**

Before starting, ensure you have:

- [ ] **Docker Desktop** installed and running (8GB+ RAM allocated)
- [ ] **Python 3.9+** installed
- [ ] **Java 8 or 11** installed
- [ ] **sbt (Scala Build Tool)** installed
- [ ] **Kaggle API credentials** configured (see below)

### **Quick Kaggle API Setup**

```powershell
# 1. Get your Kaggle API key from https://www.kaggle.com/settings
# 2. Download kaggle.json

# 3. Windows: Create .kaggle directory and copy
mkdir C:\Users\%USERNAME%\.kaggle
copy Downloads\kaggle.json C:\Users\%USERNAME%\.kaggle\
```

---

## 🎬 **Step-by-Step Quick Start**

### **Step 1: Start Infrastructure (5 minutes)**

```powershell
# Navigate to project directory
cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project"

# Start all Docker services
docker-compose up -d

# Wait for services to initialize
timeout /t 60
```

**✅ Verify services are running:**
```powershell
docker ps
```
You should see: `kafka`, `zookeeper`, `namenode`, `datanode`, `spark-master`, `spark-worker`, `airflow-webserver`, `airflow-scheduler`, `mlflow-server`

### **Step 2: Initialize HDFS (2 minutes)**

```powershell
.\scripts\init-hdfs.bat
```

**✅ Verify HDFS structure:**
```powershell
docker exec namenode hdfs dfs -ls -R /user/bda_project/
```

### **Step 3: Build Scala Preprocessing (3 minutes)**

```powershell
cd spark\preprocessing
sbt package
cd ..\..
```

**✅ Verify JAR created:**
- Check that `spark\preprocessing\target\scala-2.12\bdapreprocessing_2.12-1.0.jar` exists

### **Step 4: Start Backend API (2 minutes)**

Open a **new terminal**:

```powershell
cd api
pip install -r requirements.txt
uvicorn main:app --reload --host 0.0.0.0 --port 8000
```

**✅ Verify API:**
- Open http://localhost:8000/docs in browser
- You should see FastAPI Swagger documentation

### **Step 5: Start Streamlit UI (2 minutes)**

Open **another new terminal**:

```powershell
cd ui
pip install -r requirements.txt
streamlit run app.py
```

**✅ Verify UI:**
- Browser should automatically open to http://localhost:8501
- You should see the Big Data Analytics Platform UI

---

## 🎯 **First Pipeline Run (15 minutes)**

### **Option A: Using the Streamlit UI (Recommended)**

#### **1. Ingest Dataset (3 min)**

1. In the UI, go to **"Dataset Source"** tab
2. Paste this Kaggle URL:
   ```
   https://www.kaggle.com/datasets/yasserh/titanic-dataset
   ```
3. Click **"Download & Ingest"**
4. Wait for streaming to complete (~1-2 minutes)

#### **2. Run Preprocessing (3 min)**

1. Go to **"Preprocessing"** tab
2. Select options:
   - Missing values: `Mean/Mode`
   - Encoding: `OneHot`
   - Scaling: `Standard`
3. Click **"Run Preprocessing"**
4. Wait for Scala job to complete

#### **3. View Validation (2 min)**

1. Go to **"Validation"** tab
2. Check validation status
3. View validation report

#### **4. Train Models (5 min)**

1. Go to **"Training"** tab
2. Select all 3 models:
   - ☑ Logistic Regression
   - ☑ Random Forest
   - ☑ Gradient Boosted Trees
3. Click **"Train Models"**
4. Wait for training (~3-4 minutes)
5. View model comparison table

#### **5. Make Predictions (2 min)**

1. Go to **"Prediction"** tab
2. Enter sample values or click "Use Sample Data"
3. Click **"Predict"**
4. View prediction result

---

### **Option B: Using Manual Commands**

#### **1. Ingest Dataset**

```powershell
# Use API endpoint
curl -X POST "http://localhost:8000/ui/dataset/kaggle" `
  -H "Content-Type: application/json" `
  -d '{"dataset_url": "https://www.kaggle.com/datasets/yasserh/titanic-dataset"}'
```

#### **2. Run Spark Ingestion (Kafka → HDFS)**

```powershell
docker exec -it spark-master spark-submit /opt/spark/app/spark/ingestion/ingest_to_hdfs.py
```

#### **3. Run Preprocessing (Scala)**

```powershell
docker exec -it spark-master spark-submit `
  --class Preprocessor `
  /opt/spark/app/spark/preprocessing/target/scala-2.12/bdapreprocessing_2.12-1.0.jar
```

#### **4. Run Validation (Spark SQL)**

```powershell
docker exec -it spark-master spark-submit `
  /opt/spark/app/spark/validation/validate_data.py
```

**Check exit code:**
- `0` = PASS, continue
- `1` = FAIL, pipeline stops

#### **5. Run Training**

```powershell
docker exec -it spark-master spark-submit `
  /opt/spark/app/spark/training/train_model.py
```

#### **6. View Results in MLflow**

- Open http://localhost:5000
- Click on "BDA_Project_Experiment"
- View all logged runs and metrics

---

## 🔍 **Quick Verification Checklist**

After completing the pipeline:

### **HDFS Verification**

```powershell
# Check raw data
docker exec namenode hdfs dfs -ls /user/bda_project/data/raw/csv/

# Check preprocessed data
docker exec namenode hdfs dfs -ls /user/bda_project/data/preprocessed/

# Check validation reports
docker exec namenode hdfs dfs -ls /user/bda_project/reports/validation/

# Check saved models
docker exec namenode hdfs dfs -ls /user/bda_project/models/best_model/
```

### **Service Health Check**

| **Service** | **URL** | **Status Check** |
|------------|---------|------------------|
| HDFS | http://localhost:9870 | Browse to `/user/bda_project/` |
| Spark | http://localhost:8080 | Check running applications |
| MLflow | http://localhost:5000 | View experiment runs |
| Airflow | http://localhost:8081 | Check DAGs (user: admin, pass: admin) |
| API | http://localhost:8000/health | Should return `{"api": "healthy"}` |

---

## 🐛 **Quick Troubleshooting**

### **"Docker containers not starting"**
```powershell
docker-compose down
docker-compose up -d --build
```

### **"HDFS directories not created"**
```powershell
.\scripts\init-hdfs.bat
```

### **"Kafka connection refused"**
- Wait 60 seconds after `docker-compose up`
- Kafka takes longer to initialize

### **"Validation always fails"**
- Check data quality in HDFS
- Review validation config: `spark\validation\validation_config.json`
- Lower thresholds for testing

### **"Scala JAR not found"**
```powershell
cd spark\preprocessing
sbt clean
sbt package
```

---

## 🎓 **Next Steps**

### **For Development:**
1. Modify preprocessing logic in `spark\preprocessing\src\main\scala\Preprocessor.scala`
2. Adjust validation thresholds in `spark\validation\validation_config.json`
3. Add custom models in `spark\training\train_model.py`
4. Enhance UI in `ui\app.py`

### **For Demo/Viva:**
1. Prepare validation FAIL scenario (corrupt dataset)
2. Practice explaining architecture
3. Review viva Q&A in main README
4. Test with different datasets

### **For Production:**
1. Set up proper Airflow authentication
2. Configure MLflow with secure backend
3. Implement authentication for API
4. Add monitoring and alerting

---

## 📚 **Reference URLs**

- **Main README**: [README.md](./README.md)
- **API Documentation**: http://localhost:8000/docs
- **HDFS Web UI**: http://localhost:9870
- **Spark Master UI**: http://localhost:8080
- **MLflow UI**: http://localhost:5000
- **Airflow UI**: http://localhost:8081

---

## 💡 **Tips for Success**

1. **Always start with `docker-compose up -d`** - Infrastructure must be running
2. **Wait for Kafka** - It takes ~60 seconds to fully initialize
3. **Build Scala JAR first** - Preprocessing won't work without it
4. **Check HDFS structure** - Verify directories exist before running jobs
5. **Monitor logs** - Use `docker logs <container>` for debugging

---

## ✅ **Success Criteria**

You've successfully set up the platform when you can:

- ✅ Load a Kaggle dataset via UI
- ✅ See preprocessed data in HDFS
- ✅ Get a PASS validation report
- ✅ Train all 3 models successfully
- ✅ View model comparison in MLflow
- ✅ Make a prediction via UI

---

**🎉 Congratulations! Your Big Data Analytics Platform is running!**

For detailed documentation, see the main [README.md](./README.md).
