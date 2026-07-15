# 💻 System Architecture & Minimum Requirements Report

This report details the hardware and software resources required to successfully execute the **End-to-End Big Data Analytics Platform**.

---

## 🏗️ Project Architecture Overview
The system is built on a **Microservices Architecture** using Docker containers, Python backends, and a Streamlit frontend. It requires simultaneous execution of multiple high-performance distributed systems.

### **Active Components:**
1.  **Distributed Storage:** HDFS (Namenode & Datanode)
2.  **Streaming Engine:** Apache Kafka & Zookeeper
3.  **Compute Cluster:** Apache Spark (Master & Worker)
4.  **Orchestration:** Apache Airflow (Scheduler & Webserver)
5.  **ML Ops:** MLflow Tracking Server
6.  **Application Layer:** FastAPI Backend & Streamlit UI

---

## 🖥️ Minimum Hardware Requirements

| Component | Minimum Requirement | Recommended |
| :--- | :--- | :--- |
| **RAM (Memory)** | **12 GB** | **16 GB+** |
| **CPU** | **4 Cores** (Quad-core) | **8 Cores** (i7/Ryzen 7+) |
| **Storage** | **10 GB** Free Space | **20 GB** (SSD Highly Recommended) |
| **OS** | **Windows 10/11** (with WSL2) | Linux (Ubuntu 20.04+) or MacOS |

### **Why 12GB+ RAM?**
Docker Desktop and the internal services have the following estimated footprint:
*   **Infrastructure (HDFS, Kafka, Zookeeper):** ~3.5 GB
*   **Compute (Spark Master/Worker):** ~3.0 GB (Spark Worker alone is allocated 2GB)
*   **DevOps (Airflow, MLflow):** ~1.5 GB
*   **App Layer (API, UI, Python venv):** ~1.0 GB
*   **OS & Docker Overhead:** ~2.0 GB

---

## 🛠️ Software Prerequisites
To run the platform, ensuring the following are installed:
1.  **Docker Desktop:** Configured to use at least 8GB of memory in settings.
2.  **Python 3.9+:** Installed on the host machine.
3.  **Git:** For version control and dependency management.
4.  **Terminal Emulator:** Windows Terminal or PowerShell 7.

---

## 📺 Multi-Terminal Execution Flow
The system requires **4 active terminal windows** for a complete demonstration:

| Terminal | Purpose | Command |
| :--- | :--- | :--- |
| **T1: Infra** | Docker Services | `docker-compose up -d` |
| **T2: API** | Backend Service | `uvicorn main:app --host 0.0.0.0 --port 8000` |
| **T3: UI** | Frontend Service | `streamlit run app.py` |
| **T4: Ops** | Manual Pipeline | `docker exec`, `curl`, `hdfs dfs` calls |

---

## 📊 Performance Tuning (Optional)
If running on a lower-end system (< 12GB RAM):
1.  **Limit Spark Memory:** In `docker-compose.yml`, reduce spark-worker memory to `--memory 1G`.
2.  **Disable Airflow:** If only doing Ingestion/Training, comment out Airflow services.
3.  **Clean State:** Always run `reset-all.bat` before a demo to clear RAM and HDFS cache.

---

**Report Generated:** January 18, 2026
**Project Status:** Stable Execution 🚀
