# 📊 Presentation Content: Big Data Analytics Platform

This document contains the structured content for your project presentation slides.

---

## **Slide 4: User & API Layer / Direct Ingestion Layer**
**Title: Zero-Local Storage Ingestion Flow**

*   **Process:** Direct "Kaggle-to-HDFS" streaming within Docker isolation.
*   **Trigger:** UI (Streamlit) sends a request to the FastAPI backend.
*   **Execution:** The API triggers a Spark job (`kaggle_to_hdfs_direct.py`) inside the `spark-master` container.
*   **Streaming Mechanism:**
    *   Dataset is fetched using the Kaggle CLI directly into the Spark Context.
    *   Data is written **immediately** to HDFS without touching the local host machine's disk.
*   **Storage Path:** `/user/bda_project/data/raw/csv/<Dataset_Name>/`
*   **Format:** Saved as **Parquet** (optimized columnar storage) for high-speed Big Data processing.

---

## **Slide 5: Processing Layer (Scala Spark)**
**Title: High-Performance Functional Preprocessing**

*   **Language:** Native **Scala** (Object `Preprocessor`) for maximum performance on JVM.
*   **How it's done:**
    1.  **Dynamic Discovery:** Recursively fetches Parquet files from HDFS using glob patterns (`*/*.parquet`).
    2.  **Format Detection:** Automatically detects if the data is "Raw String" or "Structured Columnar".
*   **Pipeline Stages:**
    *   `Imputer`: Fills missing numeric values (strategy: mean).
    *   `StringIndexer` & `OneHotEncoder`: Converts categorical labels into numerical vectors.
    *   `VectorAssembler`: Merges all features into a single feature vector.
    *   `StandardScaler`: Normalizes features for ML optimization.
*   **Pipeline Connection:** Built using `org.apache.spark.ml.Pipeline` for reproducibility.
*   **Data Loop:** 
    *   **Fetch:** From `/data/raw/` in HDFS.
    *   **Result:** Stored back to `/data/preprocessed/` with the transformation model saved for real-time inference.

---

## **Slide 6: Storage Layer & System Isolation**
**Title: Containerized Microservices Stack**

*   **Isolation:** Each service runs in its own lightweight Docker container.
*   **The Container List:**
    *   **namenode / datanode:** Distributed HDFS Storage.
    *   **zookeeper / kafka:** Real-time event streaming & coordination.
    *   **spark-master / spark-worker:** Distributed Compute Cluster.
    *   **airflow-webserver / scheduler:** Automated pipeline orchestration.
    *   **mlflow-server:** Experiment tracking and Model Registry.
*   **Network:** All containers communicate over a dedicated bridge network (`bda-net`).

---

## **Slide 7: Apache Spark Cluster Configuration**
**Title: The Compute Engine**

*   **Why Spark?** Distributed "In-Memory" computation (100x faster than MapReduce).
*   **Cluster Setup:**
    1.  **1 x Spark Master:** Coordinates task scheduling and resource allocation.
    2.  **1 x Spark Worker:** Dedicated compute node.
*   **Node Specs (Project Design):**
    *   **Memory:** 2GB RAM allocated per worker.
    *   **Cores:** 2 CPU Cores per worker.
*   **Customization:**
    *   Python libraries (`kaggle`, `pandas`, `mlflow`) are pre-installed **inside** the Spark containers.
    *   This makes the Spark Master an "All-in-One" environment for both CLI and distributed compute.

---

---

## **Slide 7.5: Apache Spark vs. Hadoop MapReduce**
**Title: Why we chose Spark over MapReduce**

| Feature | Hadoop MapReduce | Apache Spark (Our Project) |
| :--- | :--- | :--- |
| **Speed** | Slow (Disk-based writing) | **Fast (In-Memory processing)** |
| **Iteration** | Multi-pass requires disk I/O | **Direct Acyclic Graph (DAG)** |
| **Ease of Use**| Complex (Java Verbose) | **Simple (Scala/Python APIs)** |
| **Processing** | Batch Only | **Batch + Streaming + ML** |
| **Caching** | No native caching | **Persist/Cache in RAM** |

---

## **Slide 7.7: Technical Deep Dive - Functional Programming**
**Title: Scala Implementation Details**

*   **Tail Recursion Check:**
    *   **Finding:** The current `Preprocessor.scala` implementation **does not use tail recursion**.
    *   **Reasoning:** Since we are using the **Spark DataFrame API**, the operations are distributed and lazy.
    *   **Advantage:** We use high-level abstractions like `Pipeline` and `PipelineStage`. This allows Spark's **Catalyst Optimizer** to handle memory management and execution plans, which is more efficient for tabular Big Data than manual recursion.
*   **Concepts Used:** Immutability, Higher-order functions, and Strongly typed transformations.

---

## **Slide 8: Auxiliary Services (Why & How)**
**Title: The Big Data Ecosystem**

*   **HDFS (Storage):** 
    *   *Role:* The "Single Source of Truth". 
    *   *Why:* Ensures fault tolerance; even if a container restarts, data is persistent.
*   **Kafka (Streaming Buffer):** 
    *   *Role:* Prevents platform "choke" during high-volume ingestion.
    *   *Why:* Decouples data producers from consumers.
*   **Airflow (Orchestration):** 
    *   *Role:* The Platform "DJ". 
    *   *Why:* Automates the periodic execution of the pipeline without manual intervention.
*   **MLflow (Experiment Tracking):** 
    *   *Role:* Version Control for Data Science. 
    *   *Why:* Logs every training run, accuracy metric, and saves the best model for production.

---

## **Slide 9: ML Ops Layer (MLlib & MLflow)**
**Title: Built-in Methods & Logical Implementation**

| Method | Spark Library | Purpose / Use Case |
| :--- | :--- | :--- |
| **`SparkSession`** | `sql` | The entry point for Spark SQL; manages distributed context. |
| **`read.parquet`** | `sql` | High-speed columnar data loading from HDFS subdirectories. |
| **`Imputer`** | `ml.feature` | **Missing Data Handling:** Fills `null` values in numeric columns using the Mean or Median. |
| **`StringIndexer`** | `ml.feature` | **Categorical Encoding:** Converts text categories (e.g., "Male"/"Female") into integer indices (0, 1). |
| **`OneHotEncoder`** | `ml.feature` | **Vectorization:** Converts indices into binary vectors to prevent "ordinal bias" (where 2 is seen as > 1). |
| **`VectorAssembler`**| `ml.feature` | **Feature Merging:** Combines multiple feature columns into a single `Vector` for the ML model. |
| **`StandardScaler`** | `ml.feature` | **Normalization:** Scales values to have a Mean of 0 and StdDev of 1 (standardizes feature variance). |
| **`Pipeline`** | `ml` | **Orchestration:** Chaining all transformations into a single atomic workflow. |

### **Logical Flow Execution:**
1.  **Dynamic Input:** Uses `patterns` to scan recursive HDFS paths.
2.  **Schema Inference:** Automatically separates `numeric` and `categorical` columns to apply specialized stages.
3.  **HDFS Persistence:** Writes the **Transformed Data** for training and the **Pipeline Model** for real-time inference.

---

## **Slide 10: Row-based (CSV) vs Columbar (Parquet) Storage**
**Title: Why Parquet is the Industry Standard for Big Data**

### **1. Normal Storing (Row-Based - e.g., CSV)**
*   **Structure:** Data is stored as `Row 1, Row 2, Row 3...`
*   **The Problem:** If you only want to calculate the "Average Salary" of 1 million people, the computer must read **every single piece of data** (Name, Address, Phone, Age) just to find the Salary column.
*   **Waste:** High I/O overhead and slow query speeds for large datasets.

### **2. Parquet Storing (Column-Based)**
*   **Structure:** Data is stored as `Column A (All Names), Column B (All Salaries)...`
*   **How it works (The Magic):**
    *   **Column Projection:** If you ask for "Average Salary," Spark only reads the **Salary Column** from HDFS. It ignores everything else.
    *   **Compression:** Since all data in a column is the same type (e.g., all Integers), Parquet can compress the data much more efficiently than a CSV.
    *   **Predicate Pushdown:** If you filter `Salary > 50000`, Parquet can skip entire blocks of data without even reading them if it knows the "Max Salary" in that block is only 40000.

### **3. Comparison Summary**
| Feature | CSV (Normal) | Parquet (Columnar) |
| :--- | :--- | :--- |
| **Storage Space** | Large (No compression) | **Tiny (High compression)** |
| **Read Speed** | Slow (Reads entire row) | **Ultra-Fast (Reads only needed cols)** |
| **Metadata** | None | **Stores Min/Max/Schema per block** |
| **Use Case** | Data exchange (Excel) | **Production Data Lakes (HDFS)** |

---

**Built with ❤️ for Big Data Analytics Final Demo**
