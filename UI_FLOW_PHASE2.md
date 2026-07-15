
## 🖥️ Phase 2 (ALTERNATIVE): UI-Based Ingestion Flow

**Choose this option for a more visual demonstration.** The backend architecture is identical.

### **Prerequisites:**
- Terminal 3 running: `cd ui && streamlit run app.py`
- UI accessible at: http://localhost:8501

---

### **Step 1: Open Dataset Source Page**

Navigate to: **http://localhost:8501**

Click **"📥 Dataset Source"** in the left sidebar

> **Talk Track:** *"This is our ML Operations dashboard—a production-grade web interface. Let me demonstrate the data ingestion workflow."*

---

### **Step 2: Enter Dataset Identifier**

1. Locate the **"Kaggle Dataset URL or Identifier"** text box
2. Type: `yasserh/titanic-dataset`
3. Click **"🚀 Download to HDFS"** button

**UI Shows Progress:**
- 🔄 Initializing Kaggle API... (20%)
- ⬇️ Downloading from Kaggle... (40%)
- ☁️ Uploading to HDFS... (70%)
- ✅ Complete! (100%)

---

### **Step 3: View Success Message**

**UI Displays:**
```
✅ Dataset downloaded successfully!

- Dataset: yasserh/titanic-dataset
- Location: /user/bda_project/data/raw/csv/
- Files Processed: 1
- Total Rows: Unknown  
- Method: Direct Docker→HDFS (Zero local storage)

ℹ️ Downloaded inside Docker container, written directly to HDFS.
💻 Your local machine remains clean!
```

> **Talk Track:** *"The UI triggered our Spark job in the Docker container. Same backend, user-friendly interface. This is what end-users interact with in production."*

---

### **Step 4: Verify Zero Local Files (Optional)**

Switch to terminal and run:
```powershell
dir *.csv  # Still shows: File Not Found
```

> **Talk Track:** *"As you can see, despite using a UI, the data never touched my local machine. The architecture guarantees this."*

---

### **Step 5: Explore Data in UI**

Click **"2 🔍 Data Exploration"** in sidebar

**UI Automatically Shows:**
- Dataset detection notification
- Sample rows from HDFS
- Basic statistics
- Column information

> **Talk Track:** *"The platform seamlessly transitions to exploration. All data read directly from HDFS—no local caching."*

---

### **🎯 Why Both Terminal & UI?**

**Terminal (CLI):**
- ✅ Developer/DevOps workflow
- ✅ Automation-friendly
- ✅ Shows exact API calls
- ✅ Better for debugging

**UI (Streamlit):**
- ✅ End-user friendly
- ✅ Data scientist workflow
- ✅ Visual feedback
- ✅ Production demonstration

> **Key Point:** *"Both interfaces use the SAME backend API. This separation of concerns—presentation layer vs business logic—is fundamental to microservices architecture."*

---

