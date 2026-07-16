# ⚡ Apache Spark: Comprehensive Guide & Q&A

This guide provides an overview of Spark architecture, deployment modes, configurations, and a tailored Q&A section based on the current project setup.

---

## 🏗️ 1. Spark Architecture & Components

Apache Spark follows a **Master-Slave (Driver-Executor)** architecture.

1.  **Driver Program**: The heart of the Spark application. It runs the `main()` function, creates the `SparkContext` or `SparkSession`, and converts the user code into tasks.
2.  **Cluster Manager**: The service that allocates resources across the cluster (e.g., Standalone, YARN, Mesos, Kubernetes).
3.  **Executors**: Worker nodes that run the tasks assigned by the Driver. They store data in memory (cache) and report results back.
4.  **Tasks**: The smallest unit of work (e.g., a map operation on one partition of data).

---

## 🚀 2. Spark Deployment Modes

Spark can be run in various modes depending on the environment and resource manager.

| Mode | Description | Components | When to Use |
| :--- | :--- | :--- | :--- |
| **Local** | Everything in one JVM | Driver & Executor are same | Development / Testing |
| **Standalone** | Spark's simple manager | Master + Workers | Simple production clusters |
| **YARN** | Hadoop's manager | Resource Manager + Node Managers | Enterprise environments |
| **Kubernetes** | Native K8s pods | K8s Master + Worker pods | Modern cloud apps |

### 🛰️ Deployment Modes (Client vs. Cluster)

When you run a job on a cluster (like ours), you must choose where the **Driver** runs:

| Feature | **Client Mode** | **Cluster Mode** |
| :--- | :--- | :--- |
| **Driver Location** | Runs on the machine that submits the job | Runs on a random worker node |
| **Best For** | Interactive shells / Development | Production jobs (Auto-restart) |
| **Logs** | Visible in the terminal immediately | Hidden in terminal (View in Spark UI) |
| **Network** | Fast connection to submitter | Driver is close to executors |

> [!TIP]
> **In this Project:**
> 1.  **Cluster Manager**: We are using **Standalone**.
> 2.  **Deployment Mode**: We are using **Client Mode**. When you run `docker exec spark-master spark-submit`, the driver runs inside the `spark-master` container, allowing you to see logs and errors directly in your terminal.

---

## ⚙️ 3. Key Configurations

These parameters determine how Spark uses CPU and Memory resources.

### 🧠 Memory Configuration
- `spark.executor.memory`: Amount of memory to use per executor process (e.g., `2G`).
- `spark.driver.memory`: Amount of memory to use for the driver process.
- `spark.memory.fraction`: Fraction of heap memory used for execution and storage (default `0.6`).

### 🔢 Parallelism & Cores
- `spark.executor.cores`: Number of cores to use on each executor.
- `spark.cores.max`: Total number of cores to use for the entire application (Standalone mode).
- `spark.default.parallelism`: Default number of partitions for RDDs (usually set to total cores).
- `spark.sql.shuffle.partitions`: Number of partitions to use when shuffling data for joins/aggregations (default `200`).

---

## ❓ 4. Frequently Asked Questions (Q&A)

### Q1: What is the difference between RDD, DataFrame, and Dataset?
*   **RDD (Resilient Distributed Dataset)**: The low-level API. It provides strong typing but lacks optimization (no Catalyst optimizer).
*   **DataFrame**: A distributed collection of data organized into named columns (like a table). Optimized by the Catalyst optimizer.
*   **Dataset**: Type-safe version of DataFrame. Available in Scala/Java, but not Python (Python uses DataFrames).

### Q2: What are Transformations and Actions?
*   **Transformations**: Operations that create a new dataset from an existing one (e.g., `map`, `filter`, `groupBy`). They are **Lazy** (don't execute until an action is called).
*   **Actions**: Operations that return a value to the Driver or write data to storage (e.g., `count`, `collect`, `saveAsParquet`). They trigger the execution of transformations.

### Q3: What is "Shuffling" in Spark?
Shuffling is the process of redistributing data across the cluster so that it is grouped differently across partitions. It happens during operations like `reduceByKey`, `groupByKey`, or `join`. 
> [!WARNING]
> Shuffling is expensive as it involves disk I/O and network transfer.

### Q4: How do we handle Missing Data in this project?
In our `Preprocessor.scala`, we use the `Imputer` from Spark MLlib:
```scala
val imputer = new Imputer()
  .setInputCols(numericCols)
  .setOutputCols(numericCols.map(c => s"${c}_imputed"))
  .setStrategy("mean") // Replaces nulls with the Column Mean
```

### Q5: What storage system is Spark using in our platform?
We use **Hadoop Distributed File System (HDFS)**. Spark reads raw data from HDFS and writes preprocessed Parquet files back to HDFS.
- Raw Path: `hdfs://namenode:9000/user/bda_project/data/raw/`
- Processed Path: `hdfs://namenode:9000/user/bda_project/data/preprocessed/`

### Q6: How is Spark integrated with our ML Workflow?
1.  **Preprocessing**: Scala Spark job cleans and encodes data.
2.  **Training**: PySpark (Python) script loads preprocessed data, trains models (Logistic Regression, Random Forest, GBT), and evaluates them using MLflow.
3.  **Real-time**: Spark Structured Streaming is used to consume logs from Kafka and apply the trained model for real-time predictions.

---

## 🛠️ 5. Project-Specific Commands

**To compile the Scala Preprocessor:**
```powershell
cd spark\preprocessing
sbt package
```

**To run a Spark Submit (Example):**
```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --class Preprocessor \
  --master spark://spark-master:7077 \
  /opt/spark/app/spark/preprocessing/target/scala-2.12/bdapreprocessing_2.12-1.0.jar
```
