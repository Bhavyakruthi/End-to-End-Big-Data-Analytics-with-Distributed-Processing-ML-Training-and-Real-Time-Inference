# Big Data Analytics Project - Complete Setup Guide

## 🎯 Project Overview

This is a **complete ML Ops platform** with:
- **Backend:** FastAPI + Kafka + Spark + HDFS + Airflow + MLflow
- **Frontend:** Streamlit UI for control and monitoring
- **Features:** Dataset ingestion, preprocessing, training, predictions

---

## 📋 Prerequisites

### Required Software
1. **Docker Desktop** (for infrastructure)
2. **Python 3.8+**
3. **Java 8/11** (for Scala/sbt)
4. **sbt** (Scala Build Tool)

### Optional
- **Kaggle API credentials** (for dataset download)

---

## 🚀 Complete Setup (Step-by-Step)

### Step 1: Start Infrastructure Services

```bash
# Navigate to project root
cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project"

# Start all Docker services
docker-compose up -d

# Wait 2-3 minutes for services to initialize

# Verify services are running
docker-compose ps
```

**Expected Services:**
- ✅ Kafka (port 9092)
- ✅ HDFS Namenode (port 9870)  
- ✅ Spark Master (port 8080)
- ✅ Airflow (port 8081)
- ✅ MLflow (port 5000)

---

### Step 2: Build Scala Preprocessing JAR

```bash
# Navigate to preprocessing directory
cd spark/preprocessing

# Build JAR
sbt package

# Verify JAR was created
ls target/scala-2.12/
# Should see: bdapreprocessing_2.12-1.0.jar
```

---

### Step 3: Start FastAPI Backend

```bash
# Open NEW terminal
# Navigate to API directory
cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project\api"

# Install dependencies (if not already done)
pip install -r requirements.txt

# Start API server
uvicorn main:app --reload --port 8000
```

**Verify:** Open http://localhost:8000/docs
- You should see Swagger API documentation

---

### Step 4: Start Streamlit UI

```bash
# Open ANOTHER NEW terminal
# Navigate to UI directory
cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project\ui"

# Install dependencies (if not already done)
pip install -r requirements.txt

# Start Streamlit
streamlit run app.py
```

**Verify:** Browser should open to http://localhost:8501
- You should see the ML Ops dashboard

---

## 🌐 Access Points

Once everything is running:

| Service | URL | Purpose |
|---------|-----|---------|
| **Streamlit UI** | http://localhost:8501 | Main control panel |
| **FastAPI** | http://localhost:8000 | Backend API |
| **API Docs** | http://localhost:8000/docs | Swagger documentation |
| **HDFS** | http://localhost:9870 | Browse HDFS files |
| **Spark** | http://localhost:8080 | Spark cluster status |
| **Airflow** | http://localhost:8081 | DAG management |
| **MLflow** | http://localhost:5000 | Model registry |

---

## 📊 Complete Workflow (End-to-End)

### 1. Dataset Ingestion (Screen 1)

1. Open Streamlit UI: http://localhost:8501
2. Click **"📥 Dataset Source"** in sidebar
3. Enter Kaggle dataset:
   ```
   mlg-ulb/creditcardfraud
   ```
4. Click **"Download to HDFS"**
5. Wait for completion

### 2. Data Exploration (Screen 2)

1. Navigate to **"🔍 Raw Visualization"**
2. View:
   - Column statistics
   - Sample data
   - Missing values
   - Distributions

### 3. Preprocessing Configuration (Screen 3)

1. Navigate to **"⚙️ Preprocessing"**
2. Select options:
   - **Missing Values:** Mean
   - **Scaling:** Standard
   - **Encoding:** OneHot
3. Click **"Save Configuration"**
4. Click **"Trigger Preprocessing"**

### 4. Validation (Automatic)

- Preprocessing → Validation → Training pipeline runs via Airflow
- Check **Airflow UI** (http://localhost:8081) for DAG status

### 5. Model Training (Screen 5-6)

1. Navigate to **"🤖 Model Selection"**
2. Select models:
   - ☑ Logistic Regression
   - ☑ Random Forest
   - ☑ GBT
3. Click **"Start Training"**
4. Navigate to **"📊 Training Progress"** to monitor

### 6. Model Comparison (Screen 7)

1. Navigate to **"🏆 Model Results"**
2. Compare metrics
3. Download best model

### 7. Predictions (Screen 8)

1. Navigate to **"🎯 Prediction"**
2. Enter feature values
3. Click **"Predict"**
4. View results

---

## 🐛 Troubleshooting

### Problem: Docker services won't start

**Solution:**
```bash
# Stop all containers
docker-compose down

# Remove volumes (warning: deletes data)
docker-compose down -v

# Start fresh
docker-compose up -d
```

### Problem: Streamlit shows "Connection Error"

**Solution:**
1. Check FastAPI is running (http://localhost:8000)
2. Check `ui/config.py` has correct `API_BASE_URL`
3. Restart Streamlit

### Problem: sbt package fails

**Solution:**
```bash
# Check Java version
java -version

# Should be Java 8 or 11

# Clean and rebuild
sbt clean
sbt package
```

### Problem: No data in HDFS

**Solution:**
```bash
# Check HDFS is accessible
curl http://localhost:9870

# Browse directories
http://localhost:9870/explorer.html#/user/bda_project
```

---

## 🔧 Configuration

### Kaggle API (Optional)

To download datasets from Kaggle:

1. Go to https://www.kaggle.com/settings
2. Click "Create New API Token"
3. Download `kaggle.json`
4. Move to:
   - Windows: `C:\Users\<YourUser>\.kaggle\kaggle.json`
   - Linux/Mac: `~/.kaggle/kaggle.json`

### Environment Variables

Create `.env` file in `ui/` directory:

```env
API_BASE_URL=http://localhost:8000
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
HDFS_NAMENODE=http://localhost:9870
AIRFLOW_BASE_URL=http://localhost:8081
MLFLOW_TRACKING_URI=http://localhost:5000
KAGGLE_USERNAME=your-username
KAGGLE_KEY=your-api-key
```

---

## 📦 Project Structure

```
Project/
├── api/                    # FastAPI Backend
│   ├── main.py            # Extended API with UI endpoints
│   └── requirements.txt
├── ui/                    # Streamlit Frontend
│   ├── app.py            # Main dashboard  
│   ├── config.py         # Configuration
│   ├── pages/            # 8 screens
│   │   ├── 1_📥_Dataset_Source.py
│   │   ├── 2_🔍_Raw_Visualization.py
│   │   └── ... (6 more)
│   └── services/
│       └── api_client.py # Backend communication
├── spark/
│   ├── preprocessing/    # Scala preprocessing
│   ├── validation/       # Data validation
│   ├── training/         # Model training
│   ├── streaming/        # Real-time prediction
│   └── ingestion/        # Data ingestion
├── airflow/
│   └── dags/
│       └── bda_pipeline_dag.py
├── docker-compose.yml    # Infrastructure
└── README.md
```

---

## 🎓 For Viva/Demo

### Demo Flow (10 minutes)

1. **Show Architecture** (1 min)
   - Explain separation of UI/Backend/Processing

2. **Live Demo** (7 min)
   - Download dataset from Kaggle
   - Show raw data visualization
   - Configure preprocessing
   - Trigger training (show Airflow DAG)
   - Compare models
   - Make prediction

3. **Technical Deep Dive** (2 min)
   - Show validation reports
   - Explain quarantine mechanism
   - Show HDFS/MLflow directly

### Key Points to Emphasize

✅ **Scalability:** UI triggers distributed Spark jobs
✅ **Real-time:** Kafka streaming for predictions  
✅ **Reliability:** Validation with quarantine
✅ **Monitoring:** Complete observability (Airflow, MLflow)
✅ **Production-Ready:** Config-driven, versioned, monitored

---

## 🚢 Deployment (Production)

### Docker Deployment

```bash
# Build API container
docker build -t bda-api ./api

# Build UI container  
docker build -t bda-ui ./ui

# Run with docker-compose
docker-compose -f docker-compose.prod.yml up -d
```

### Cloud Deployment

For AWS/Azure/GCP:
1. Deploy infrastructure (Kafka, HDFS, Spark) on EMR/HDInsight/Dataproc
2. Deploy API on ECS/App Service/Cloud Run
3. Deploy UI on S3+CloudFront/Azure Static Web Apps/Cloud Storage

---

## 📈 Monitoring

### Logs

```bash
# API logs
tail -f api/logs/app.log

# Streamlit logs
streamlit run app.py --logger.level=debug

# Docker logs
docker-compose logs -f kafka
docker-compose logs -f spark-master
```

### Metrics

- **Airflow:** DAG run success rate
- **MLflow:** Model performance over time
- **HDFS:** Storage usage
- **Kafka:** Message throughput

---

## 🎉 Success Checklist

Before demo/submission:

- [ ] All Docker services running
- [ ] FastAPI accessible (http://localhost:8000/docs)
- [ ] Streamlit UI loads (http://localhost:8501)
- [ ] Scala JAR built (`target/scala-2.12/*.jar`)
- [ ] Can download dataset from UI
- [ ] Can view raw data statistics
- [ ] Can trigger preprocessing
- [ ] Airflow DAG runs successfully
- [ ] Models appear in MLflow
- [ ] Predictions work

---

## 💡 Tips

1. **Start services in order:** Docker → API → UI
2. **Give Docker time:** Wait 2-3 minutes after `docker-compose up`
3. **Check ports:** Ensure nothing else uses 8000, 8501, 9092, etc.
4. **Use localhost:** Not 127.0.0.1 (can cause issues on Windows)
5. **Restart if stuck:** Most issues fixed by restarting services

---

## 📚 Additional Resources

- **FastAPI Docs:** https://fastapi.tiangolo.com
- **Streamlit Docs:** https://docs.streamlit.io
- **Kafka Docs:** https://kafka.apache.org/documentation/
- **Spark Docs:** https://spark.apache.org/docs/latest/
- **Airflow Docs:** https://airflow.apache.org/docs/
- **MLflow Docs:** https://mlflow.org/docs/latest/

---

## 🆘 Support

If you encounter issues:
1. Check this guide's troubleshooting section
2. Verify all services are running (`docker-compose ps`)
3. Check logs (`docker-compose logs [service]`)
4. Restart services in correct order

---

**🎓 Good luck with your presentation!**
