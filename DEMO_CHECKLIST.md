# ✅ DEMO EXECUTION CHECKLIST

Print this page and check off each item as you complete it.

---

## 📋 **PRE-DEMO SETUP (1 day before)**

### **Software Installation**
- [ ] Docker Desktop installed and running (8GB+ RAM allocated)
- [ ] Python 3.9+ installed (`python --version`)
- [ ] Java 8/11 installed (`java -version`)
- [ ] sbt installed (`sbt --version`)
- [ ] Git installed (optional)

### **Kaggle API Setup**
- [ ] Kaggle account created (kaggle.com)
- [ ] API token downloaded (kaggle.json)
- [ ] kaggle.json placed in `C:\Users\USERNAME\.kaggle\`
- [ ] File permissions verified (`dir C:\Users\%USERNAME%\.kaggle\kaggle.json`)

### **Project Files**
- [ ] All project files present in `d:\COLLEGE FILES\...\Project\`
- [ ] Docker Compose file verified
- [ ] Scala preprocessing source code present
- [ ] API and UI files present

---

## 🚀 **DEMO DAY - SETUP (1 hour before)**

### **Start Infrastructure**
- [ ] Open PowerShell as Administrator
- [ ] Navigate to project directory
- [ ] Run `docker-compose up -d`
- [ ] **Wait 90 seconds** (`timeout /t 90`)
- [ ] Verify 9 containers running (`docker ps`)
  - [ ] kafka
  - [ ] zookeeper
  - [ ] namenode
  - [ ] datanode
  - [ ] spark-master
  - [ ] spark-worker
  - [ ] mlflow-server
  - [ ] airflow-webserver
  - [ ] airflow-scheduler

### **Initialize HDFS**
- [ ] Run `.\scripts\init-hdfs.bat`
- [ ] Verify directories created
- [ ] Check HDFS UI at http://localhost:9870

### **Build Scala JAR**
- [ ] `cd spark\preprocessing`
- [ ] `sbt clean`
- [ ] `sbt package`
- [ ] Verify JAR exists: `target\scala-2.12\bdapreprocessing_2.12-1.0.jar`
- [ ] `cd ..\..` (back to root)

### **Start Backend Services**

**Terminal 1 (API)**
- [ ] Open new PowerShell
- [ ] `cd api`
- [ ] `pip install -r requirements.txt`
- [ ] `uvicorn main:app --reload --host 0.0.0.0 --port 8000`
- [ ] Verify: http://localhost:8000/docs shows Swagger UI
- [ ] **KEEP THIS TERMINAL OPEN**

**Terminal 2 (UI - Optional)**
- [ ] Open new PowerShell
- [ ] `cd ui`
- [ ] `pip install -r requirements.txt`
- [ ] `streamlit run app.py`
- [ ] Verify: http://localhost:8501 opens
- [ ] **KEEP THIS TERMINAL OPEN**

### **Open Browser Tabs**
- [ ] Tab 1: API Docs (http://localhost:8000/docs)
- [ ] Tab 2: HDFS (http://localhost:9870)
- [ ] Tab 3: MLflow (http://localhost:5000)
- [ ] Tab 4: Spark (http://localhost:8080)
- [ ] Tab 5: Airflow (http://localhost:8081)

---

## 🎬 **DEMO EXECUTION (15-20 minutes)**

### **1. Introduction (2 minutes)**
- [ ] Show architecture diagram (README.md)
- [ ] Explain hard constraints:
  - [ ] HDFS-only storage
  - [ ] Scala-only preprocessing
  - [ ] Spark SQL validation
  - [ ] Validation gates
- [ ] Show all 9 Docker containers running

### **2. Data Ingestion (3 minutes)**

**Terminal 3 (Main Demo Terminal)**
- [ ] Show Kaggle API integration code
- [ ] Run ingestion:
```powershell
curl -X POST "http://localhost:8000/ui/dataset/kaggle" `
  -H "Content-Type: application/json" `
  -d '{\"dataset_url\": \"https://www.kaggle.com/datasets/yasserh/titanic-dataset\"}'
```
- [ ] Verify success response
- [ ] Show HDFS UI - no data yet (streaming first)

**Start Kafka → HDFS Consumer**
- [ ] Run:
```powershell
docker exec -it spark-master spark-submit /opt/spark/app/spark/ingestion/ingest_to_hdfs.py
```
- [ ] Wait 30 seconds
- [ ] Press Ctrl+C to stop
- [ ] Verify data in HDFS: `docker exec namenode hdfs dfs -ls /user/bda_project/data/raw/csv/`
- [ ] **Key Point**: No local files created!

### **3. Preprocessing - Scala Only (2 minutes)**
- [ ] Show Scala code: `spark\preprocessing\src\main\scala\Preprocessor.scala`
- [ ] **Emphasize**: This is pure Scala, no Python preprocessing
- [ ] Run:
```powershell
docker exec -it spark-master spark-submit `
  --class Preprocessor `
  /opt/spark/app/spark/preprocessing/target/scala-2.12/bdapreprocessing_2.12-1.0.jar
```
- [ ] Verify output shows: "Preprocessing complete"
- [ ] Verify: `docker exec namenode hdfs dfs -ls /user/bda_project/data/preprocessed/`

### **4. Validation PASS Scenario (3 minutes)**
- [ ] Show validation code: `spark\validation\validate_data.py`
- [ ] **Emphasize**: Pure Spark SQL, 6 quality checks
- [ ] Run:
```powershell
docker exec -it spark-master spark-submit /opt/spark/app/spark/validation/validate_data.py
```
- [ ] Point out each check:
  - [ ] Schema validation
  - [ ] Data completeness
  - [ ] Null analysis
  - [ ] Feature vector completeness
  - [ ] Statistical summary
  - [ ] Label distribution
- [ ] Note exit code: 0 (PASS)
- [ ] Show validation report in HDFS

### **5. Validation FAIL Scenario (2 minutes)**
- [ ] **Explain**: If we had corrupted data with >50% nulls...
- [ ] **Key Point**: Validation would return exit code 1
- [ ] **Result**: Airflow would block training from running
- [ ] Show Airflow DAG structure at http://localhost:8081

### **6. ML Training (4 minutes)**
- [ ] Show training code: `spark\training\train_model.py`
- [ ] Run:
```powershell
docker exec -it spark-master spark-submit /opt/spark/app/spark/training/train_model.py
```
- [ ] Point out as each model trains:
  - [ ] Logistic Regression
  - [ ] Random Forest
  - [ ] Gradient Boosted Trees
- [ ] Show model comparison table in output
- [ ] Note best model selected (likely RandomForest)
- [ ] Switch to MLflow tab (http://localhost:5000)
- [ ] Show all 4 runs logged
- [ ] Show metrics for each model
- [ ] Show best model artifacts

### **7. Real-Time Prediction (2 minutes)**
- [ ] Run:
```powershell
curl -X POST "http://localhost:8000/predict/json" `
  -H "Content-Type: application/json" `
  -d '{\"data\": {\"feature1\": 3.0, \"feature2\": 1.0, \"feature3\": 1.0, \"feature4\": 0.0}}'
```
- [ ] Show prediction queued response
- [ ] Explain: Request → Kafka → Spark Streaming → Model → Kafka → Response

### **8. Specification Compliance Summary (2 minutes)**
- [ ] **HDFS-only storage**: Show HDFS UI, no local files
- [ ] **Scala preprocessing**: Showed Preprocessor.scala
- [ ] **Spark SQL validation**: Showed validate_data.py using SQL
- [ ] **Validation gates**: Explained sys.exit(1) behavior
- [ ] **3 ML models**: Showed in MLflow
- [ ] **Comprehensive metrics**: Showed accuracy, precision, recall, F1, AUC
- [ ] **MLflow registry**: Showed in UI
- [ ] **Airflow orchestration**: Showed DAG

---

## 🎯 **VIVA Q&A PREPARATION**

### **Expected Questions**

**Q1: Why use HDFS instead of local storage?**
- [ ] Answer prepared:
  - Big Data systems need distributed storage
  - HDFS provides fault tolerance and replication
  - Scales horizontally
  - Local storage doesn't work in multi-node clusters

**Q2: Why Scala for preprocessing?**
- [ ] Answer prepared:
  - Native Spark language
  - Better performance than Python for transformations
  - Demonstrates separation of concerns
  - Enterprise best practice

**Q3: How does validation prevent bad data from training?**
- [ ] Answer prepared:
  - 6 quality checks using Spark SQL
  - sys.exit(1) on failure
  - Airflow detects non-zero exit code
  - Downstream training task never executes
  - Can show in Airflow DAG

**Q4: Why use Kafka?**
- [ ] Answer prepared:
  - Decouples ingestion from processing
  - Provides buffering and replay capability
  - Supports both batch and streaming
  - Industry standard for data pipelines

**Q5: How do you select the best model?**
- [ ] Answer prepared:
  - Train all 3 models (LR, RF, GBT)
  - Evaluate 5 metrics each
  - Rank by F1 score
  - Register best to MLflow
  - Save to HDFS for serving

**Q6: What happens if a service fails?**
- [ ] Answer prepared:
  - Docker restart policies
  - HDFS replication protects data
  - Kafka retains messages
  - Can reprocess from checkpoints

**Q7: How would you deploy this to production?**
- [ ] Answer prepared:
  - Multi-node cluster (not single Docker host)
  - Security: HTTPS, authentication, encryption
  - Monitoring: Prometheus, Grafana
  - Alerting: PagerDuty, Slack
  - CI/CD: Jenkins, GitLab CI

**Q8: What datasets did you test with?**
- [ ] Answer prepared:
  - Titanic (binary classification)
  - Iris (multi-class)
  - Heart Disease
  - Created corrupted dataset for FAIL scenario

---

## 🔧 **TROUBLESHOOTING CHECKLIST**

### **If containers won't start**
- [ ] `docker-compose down`
- [ ] `docker system prune -f`
- [ ] `docker-compose up -d`
- [ ] `timeout /t 90`

### **If Kafka connection fails**
- [ ] Wait 90+ seconds
- [ ] Check: `docker logs kafka`
- [ ] Restart: `docker restart kafka`

### **If HDFS is empty**
- [ ] Re-run: `.\scripts\init-hdfs.bat`
- [ ] Check UI: http://localhost:9870

### **If Scala JAR missing**
- [ ] `cd spark\preprocessing`
- [ ] `sbt clean package`
- [ ] Verify: `dir target\scala-2.12\*.jar`

### **If validation fails**
- [ ] Check data quality
- [ ] Normal if data has issues! (shows gates working)
- [ ] Can lower thresholds in `spark\validation\validation_config.json`

### **If training fails**
- [ ] Ensure validation passed first
- [ ] Check preprocessing completed
- [ ] Verify features column exists

---

## 📸 **SCREENSHOTS TO PREPARE**

Before demo day, take screenshots of:
- [ ] All 9 Docker containers running (`docker ps`)
- [ ] HDFS directory structure
- [ ] Validation PASS report
- [ ] MLflow experiments page
- [ ] Model comparison table
- [ ] Airflow DAG structure
- [ ] API Swagger documentation

---

## 📊 **SUCCESS METRICS**

Your demo is successful if you can show:
- [ ] ✅ Complete pipeline execution (ingestion → training)
- [ ] ✅ All 9 services running
- [ ] ✅ Data in HDFS (no local files)
- [ ] ✅ Validation report showing PASS
- [ ] ✅ All 3 models trained
- [ ] ✅ Best model selected and saved
- [ ] ✅ MLflow tracking working
- [ ] ✅ Prediction working

---

## ⏱️ **TIMING GUIDE**

- Infrastructure setup: 20 min
- Scala build: 10 min
- Services start: 5 min
- **Buffer time**: 15 min
- **Total setup**: ~50 min

- Demo execution: 15-20 min
- Q&A buffer: 10 min
- **Total demo**: ~30 min

**Arrive 1 hour early for setup!**

---

## 🎓 **FINAL CHECKLIST**

Before you call yourself "ready":

**Technical**
- [ ] Can execute complete pipeline start to finish
- [ ] All services accessible
- [ ] Understand every component
- [ ] Can explain architecture

**Documentation**
- [ ] Read DEMO_GUIDE.md completely
- [ ] Read README.md viva section
- [ ] Reviewed all Q&A
- [ ] Understand specification compliance

**Preparation**
- [ ] Practiced demo flow 2-3 times
- [ ] Timed yourself (should be 15-20 min)
- [ ] Prepared screenshots
- [ ] Tested troubleshooting steps

**Backup Plans**
- [ ] Have screenshots if live demo fails
- [ ] Know how to restart services
- [ ] Can execute from command line OR UI
- [ ] Have QUICKSTART.md printed

---

## 🎉 **YOU'RE READY!**

When you can check all items on this list, you're ready to demonstrate a **production-grade Big Data Analytics platform** that:

✅ Meets 100% of specification requirements  
✅ Uses enterprise-grade technologies  
✅ Follows Big Data best practices  
✅ Has comprehensive quality gates  
✅ Demonstrates end-to-end ML pipeline  

**Good luck with your demo! 🚀**

---

**Documents to have ready:**
1. This checklist (printed)
2. DEMO_GUIDE.md (on screen)
3. README.md viva section (on screen)
4. Architecture diagram (README.md)

**Browser tabs to have open:**
1. http://localhost:8000/docs (API)
2. http://localhost:9870 (HDFS)
3. http://localhost:5000 (MLflow)
4. http://localhost:8080 (Spark)
5. http://localhost:8081 (Airflow)

**Terminals to have ready:**
1. Main demo terminal (for running commands)
2. API terminal (uvicorn running)
3. UI terminal (streamlit running - optional)

**Commands to have copied:**
- Kaggle ingestion curl command
- Kafka consumer start command
- Preprocessing command
- Validation command
- Training command
- Prediction command

---

**🎬 Break a leg! You've got this! 🎬**
