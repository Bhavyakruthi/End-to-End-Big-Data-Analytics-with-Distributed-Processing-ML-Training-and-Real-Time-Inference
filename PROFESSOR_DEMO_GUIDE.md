# 🎓 Big Data Analytics Platform - Professor Demo Guide

This guide provides the exact procedure to run the platform from a fresh restart.

---

## 💥 Clean Slate Protocol - BEFORE DEMO
**IMPORTANT: Run this 10-15 minutes BEFORE your professor demonstration!**

### **Automated Reset (RECOMMENDED)**

```powershell
# Navigate to project directory
cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project"

# Run complete reset script
.\reset-all.bat
```

Type `YES` when prompted. The script will:
- ✅ Stop and restart all Docker services
- ✅ Clean all HDFS data  
- ✅ Delete Kafka topics
- ✅ Clear MLflow experiments
- ✅ Recreate HDFS directories
- ✅ Verify clean state

**Duration:** 2-3 minutes

### **Quick Reset (Services Running)**

If you just want to clean data without restarting services:

```powershell
.\reset-hdfs-only.bat
```

**Duration:** 30 seconds

### **After Reset - Setup Steps:**

1. **Verify Clean State:**
   ```powershell
   docker ps  # Should show 9 containers "Up"
   docker exec namenode hdfs dfs -ls /user/bda_project/  # Should show empty dirs
   dir *.csv  # Should show "File Not Found"
   ```

2. **Start API Server:**
   ```powershell
   cd api
   uvicorn main:app --host 0.0.0.0 --port 8000
   ```
   (Keep this terminal running)

3. **Start UI (Optional):**
   ```powershell
   # In new terminal
   cd ui
   streamlit run app.py
   ```
   (Keep this terminal running)

4. **Open Browser Tabs:**
   - HDFS: http://localhost:9870
   - MLflow: http://localhost:5000
   - API Docs: http://localhost:8000/docs

**✅ You're ready for the demo!**

---

### **Manual Reset (If Script Fails)**

1. Stop services:
   ```powershell
   docker-compose down
   docker-compose up -d
   timeout /t 90
   ```

2. Clean HDFS:
   ```powershell
   docker exec namenode hdfs dfs -rm -r /user/bda_project/*
   .\scripts\init-hdfs.bat
   ```

3. Start API & UI in separate terminals

4. **CRITICAL:** Install Kaggle module in Spark container:
   ```powershell
   docker exec spark-master pip install kaggle
   ```
   (Takes ~30 seconds, must be done after any container restart)

---

## ⚠️ IMPORTANT: Kaggle Module Installation

**Before running Phase 2 ingestion**, ensure Kaggle is installed:

```powershell
# Check if installed
docker exec spark-master pip list | findstr kaggle

# If not found, install it
docker exec spark-master pip install kaggle
```

**Why needed:** The Spark container downloads Kaggle datasets, so it needs the `kaggle` Python package.

**When needed:** After every `docker-compose restart spark-master` or initial setup.

---

## 🚀 Phase 0: Zero to Hero (Terminal Setup)
Follow these steps exactly in **four separate terminal windows**.

### Terminal 1: Infrastructure (Docker)
1. Open Terminal/PowerShell.
2. `cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project"`
3. `docker-compose up -d`
4. `.\scripts\init-hdfs.bat` (Wait for it to finish)

### Terminal 2: API Backend
1. Open a new Terminal.
2. `cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project"`
3. `.\venv\Scripts\Activate.ps1`
4. `cd api`
5. `uvicorn main:app --host 0.0.0.0 --port 8000 --reload`

### Terminal 3: Frontend UI
1. Open a new Terminal.
2. `cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project"`
3. `.\venv\Scripts\Activate.ps1`
4. `cd ui`
5. `streamlit run app.py`

### Terminal 4: Pipeline Execution
1. Open a new Terminal.
2. `cd "d:\COLLEGE FILES\ALL SUBJECTS\SEMESTER 6\Big Data Analytics\Project"`
3. **Keep this terminal ready** - You'll run demo commands here in order

**Commands to run (copy these for reference):**

```powershell
# Phase 2 - Show clean state
dir *.csv

# Phase 2 - Trigger ingestion
curl.exe -X POST "http://localhost:8000/ui/dataset/kaggle" -H "Content-Type: application/json" -d '{\"dataset_url\": \"yasserh/titanic-dataset\"}'

# Phase 2 - Verify still clean
dir *.csv

# Phase 2 - Show in HDFS
docker exec namenode hdfs dfs -ls /user/bda_project/data/raw/csv/
docker exec namenode hdfs dfs -ls /user/bda_project/data/raw/csv/Titanic-Dataset/

# Phase 3 - Scala Preprocessing
docker exec spark-master /opt/spark/bin/spark-submit --class Preprocessor --master spark://spark-master:7077 /opt/spark/app/spark/preprocessing/target/scala-2.12/bdapreprocessing_2.12-1.0.jar label

# Phase 4 - Validation  
docker exec spark-master /opt/spark/bin/spark-submit --master local[*] /opt/spark/app/spark/validation/validate_data.py

# Phase 5 - Training
docker exec spark-master /opt/spark/bin/spark-submit --master local[*] /opt/spark/app/spark/training/train_model.py
```

> **Tip:** Copy these to a separate file for easy paste during demo

---

## 🛠️ Phase 1: Preparation (The "Infrastructure" Story)
**Goal:** Show your professor that you've built a robust, containerized distributed system.

1.  **Check Docker Services**:
    Show that all 9 components (HDFS, Kafka, Spark, Airflow, MLflow, etc.) are running.
    ```powershell
    docker-compose ps
    ```
    > **Talk Track:** *"Professor, the platform is built on a distributed microservices architecture using Docker. We have HDFS for storage, Kafka for streaming, Spark for computation, and MLflow for experiment tracking."*

2.  **Open the ML Ops Dashboard**:
    Navigate to [http://localhost:8501](http://localhost:8501) in your browser.

---

---

## 📥 Phase 2: Direct Kaggle to HDFS Ingestion
**Goal:** Demonstrate zero-local-storage ingestion with Docker isolation.

**Architecture:** Kaggle → Docker Container → HDFS (No Kafka for raw data)

### **Step 1: Show Clean State** (Before Ingestion)

In **Terminal 4**, run:

```powershell
dir *.csv
```

**Expected Output:** `File Not Found`

> **Talk Track:** *"Before we begin, notice my local machine has zero CSV files. Let's keep it that way."*

---

### **Step 2: Trigger Direct HDFS Ingestion**

In **Terminal 4**, run:

```powershell
curl.exe -X POST "http://localhost:8000/ui/dataset/kaggle" `
  -H "Content-Type: application/json" `
  -d '{\"dataset_url\": \"yasserh/titanic-dataset\"}'
```

**Expected Output:**
```json
{
  "success": true,
  "dataset_id": "yasserh/titanic-dataset",
  "files_processed": 1,
  "total_rows": "Unknown",
  "location": "/user/bda_project/data/raw/csv/",
  "method": "Direct Docker→HDFS (Zero local storage)",
  "message": "Dataset ingested to HDFS successfully"
}
```

> **Talk Track:** *"This API call triggers a Spark job inside our Docker container. The Kaggle dataset is downloaded at `/tmp/kaggle_*` inside the container—not on my machine—processed, and written directly to HDFS as Parquet files."*

**Wait:** 30-60 seconds for completion

---

### **Step 3: Verify Local Machine STILL Clean**

In **Terminal 4**, run:

```powershell
dir *.csv
```

**Expected Output:** `File Not Found`

> **Talk Track:** *"Still zero files on my machine. The download happened entirely inside the Docker container, which then wrote directly to HDFS."*

---

### **Step 4: Verify Data in HDFS** (Final Storage)

In **Terminal 4**, run:

```powershell
docker exec namenode hdfs dfs -ls /user/bda_project/data/raw/csv/
```

**Expected Output:**
```
Found 2 items
drwxr-xr-x   - root supergroup          0 /user/bda_project/data/raw/csv/_spark_metadata
drwxr-xr-x   - root supergroup          0 /user/bda_project/data/raw/csv/Titanic-Dataset
```

> **Talk Track:** *"Here's the Titanic dataset in our distributed HDFS cluster. Notice the '_spark_metadata' directory—that's Spark's checkpoint system."*

---

### **Step 5: Show Parquet Files**

In **Terminal 4**, run:

```powershell
docker exec namenode hdfs dfs -ls /user/bda_project/data/raw/csv/Titanic-Dataset/
```

**Expected Output:**
```
Found 2 items
-rw-r--r--   3 root supergroup          0 /user/bda_project/data/raw/csv/Titanic-Dataset/_SUCCESS
-rw-r--r--   3 root supergroup      45632 /user/bda_project/data/raw/csv/Titanic-Dataset/part-00000-xxx.snappy.parquet
```

> **Talk Track:** *"The data has been converted to Parquet format—the industry standard for big data analytics. This columnar format allows Spark to read only the columns it needs, making queries 10-100x faster than CSV."*

---

### **Step 6: Show in HDFS Web UI** (Visual Confirmation)

Open in browser: **http://localhost:9870/explorer.html#/user/bda_project/data/raw/csv**

> **Talk Track:** *"We can also visualize this through HDFS's web interface. You can see the directory structure and even download individual Parquet files if needed."*

---

### **🎯 Key Achievements Demonstrated:**

✅ **Zero Local Storage:** No CSV files created on host machine  
✅ **Docker Isolation:** Download happened in ephemeral container storage  
✅ **Direct HDFS:** Data went straight to distributed filesystem  
✅ **Parquet Conversion:** Optimized columnar format for analytics  
✅ **One Command:** Simplified architecture vs complex streaming pipeline

> **Summary Talk Track:** *"In one API call, we downloaded the Kaggle dataset inside a Docker container, converted it to Parquet, wrote it to HDFS with 3x replication, and cleaned up the container. My machine never touched the data. This is how modern cloud-native data platforms work."*



---

## 🔍 Phase 3: Data Exploration (HDFS Visualization)
**Goal:** Show that HDFS data is accessible and has been structured.

1.  **Verify HDFS**:
    Show the raw files in the browser via the HDFS UI: [http://localhost:9870/explorer.html#/user/bda_project/data/raw/csv](http://localhost:9870/explorer.html#/user/bda_project/data/raw/csv).
2.  **UI Exploration**:
    Open the **Data Exploration** page in Streamlit.
    *   Show the **Schema Overview** (Inferred by Spark).
    *   Show the **Raw Data Sample** retrieved directly from the HDFS cluster.

---

## ⚙️ Phase 4: Distributed Preprocessing (Scala Spark)
**Goal:** Show High-Performance computing using Scala.

1.  **Trigger Preprocessing**:
    Go to the **Preprocessing** page.
    *   Set **Target Column** to `diagnosis`.
    *   Click **Trigger Preprocessing**.
    > **Talk Track:** *"We use Scala-based Spark jobs for preprocessing because of its performance benefits. This job dynamically identifies numeric variables, applies mean imputation, and one-hot encodes categorical text, saving the resulting pipeline model back to HDFS."*

---

## 🤖 Phase 5: Machine Learning (MLflow & Metrics)
**Goal:** Show model comparison and experiment tracking.

1.  **Trigger Training**:
    Go to the **Training** page.
    *   Select **Random Forest** and **Logistic Regression**.
    *   Click **Start Training**.
2.  **Show MLflow UI**:
    Open [http://localhost:5000](http://localhost:5000).
    *   Navigate to the Experiment. Show the **Parameters** and **Metrics** (Precision, Recall, F1) logged for each run.
    > **Talk Track:** *"We evaluate multiple models in parallel. MLflow tracks every experiment, ensuring reproducibility. The system automatically registers the best-performing model based on the F1-score."*

---

## 🎯 Phase 6: Real-time Prediction (Full Loop)
**Goal:** Show the model serving live predictions via Kafka.

1.  **Start Inference Service**:
    ```powershell
    docker exec -d spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 /opt/spark/app/spark/streaming/predict.py
    ```
2.  **Send Test Data**:
    Go to the **Prediction** page.
    *   Input a sample JSON (like a row from the Breast Cancer dataset).
    *   Watch the **Predicted Class** appear as the result flows back through Kafka.

---

### ✅ Pre-Demo Checklist (15 min before):
- [ ] **RESET COMPLETE**: Run `.\reset-all.bat` and wait for completion
- [ ] **Docker containers running**: `docker ps` shows 9 containers "Up"
- [ ] **⚠️ KAGGLE MODULE INSTALLED**: `docker exec spark-master pip install kaggle` (CRITICAL!)
- [ ] **HDFS clean & initialized**: `docker exec namenode hdfs dfs -ls /user/bda_project/` shows empty directories
- [ ] **No local files**: `dir *.csv` shows "File Not Found"
- [ ] **API running**: Started in Terminal 2, accessible at http://localhost:8000/docs
- [ ] **UI running** (optional): Started in Terminal 3, accessible at http://localhost:8501
- [ ] **Browser tabs open**: HDFS (9870), MLflow (5000), API docs (8000)
- [ ] **Kaggle credentials verified**: Already in docker-compose.yml (lines 83-84)
- [ ] **Demo scripts ready**: DEMO_QUICK_REFERENCE.txt for commands
- [ ] **Scala JAR compiled**: Check `spark\preprocessing\target\scala-2.12\*.jar` exists

---

### 📝 Viva Questions & Answers

**Q: "Why don't you use Kafka for raw data ingestion?"**  
A: "We use the right tool for each job. For batch dataset ingestion, direct Docker→HDFS is simpler. Kafka is used in Phase 6 for real-time predictions where streaming excels."

**Q: "Isn't downloading in Docker just moving the problem?"**  
A: "No. Docker provides ephemeral, isolated storage. Temp files exist only during processing. Container can be destroyed without affecting HDFS data—a key cloud-native principle."

**Q: "Why does Kaggle module need reinstallation?"**  
A: "Containers are stateless. In production, we'd build a custom image with kaggle pre-installed or use entrypoint auto-install. This demonstrates container lifecycle understanding."
