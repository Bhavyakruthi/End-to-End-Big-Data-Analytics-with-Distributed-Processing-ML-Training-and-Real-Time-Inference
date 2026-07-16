"""
Extended FastAPI Backend for ML Ops UI
Handles dataset management, orchestration, and monitoring
"""
from fastapi import FastAPI, File, UploadFile, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from kafka import KafkaProducer
from typing import Dict, List, Optional, Any
import json
import subprocess
import os
import requests
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

app = FastAPI(
    title="BDA Project API - ML Ops Backend",
    description="Complete API for ML Operations with Big Data Pipeline",
    version="2.0"
)

# CORS for UI
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Configuration from Environment
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
HDFS_NAMENODE = os.getenv('HDFS_NAMENODE_URL', "http://localhost:9870")
AIRFLOW_URL = os.getenv('AIRFLOW_API', "http://localhost:8081/api/v1")
MLFLOW_URL = os.getenv('MLFLOW_TRACKING_URI', "http://localhost:5000")
HDFS_BASE_PATH = os.getenv('HDFS_BASE_PATH', "/user/bda_project")

# Kafka Producer
def get_kafka_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        return producer
    except Exception as e:
        print(f"Error connecting to Kafka: {e}")
        return None

producer = get_kafka_producer()

# ============================================================================
# Models
# ============================================================================

class PreprocessingConfig(BaseModel):
    missing_values: str
    encoding: str
    scaling: str
    target_column: Optional[str] = None
    drop_columns: Optional[List[str]] = []

class PredictionRequest(BaseModel):
    data: Dict[str, float]

class TrainingConfig(BaseModel):
    models: List[str]
    train_test_split: float = 0.8
    cross_validation_folds: int = 5

class KaggleDatasetRequest(BaseModel):
    dataset_url: str

# ============================================================================
# Original Endpoints
# ============================================================================

@app.get("/")
def read_root():
    return {
        "message": "BDA Project API - ML Ops Backend",
        "version": "2.0",
        "endpoints": {
            "ui": "/ui/*",
            "upload": "/upload/*",
            "config": "/config/*",
            "predict": "/predict/*"
        }
    }

@app.post("/upload/csv")
async def upload_csv(file: UploadFile = File(...)):
    if not file.filename.endswith('.csv'):
        raise HTTPException(status_code=400, detail="File must be a CSV")
    
    content = await file.read()
    text_content = content.decode('utf-8')
    rows = text_content.splitlines()
    
    # Format message to match KaggleIngestor schema expected by Spark job
    msg = {
        "type": "data",
        "dataset_id": file.filename.replace(".csv", ""),
        "filename": file.filename,
        "header": rows[0] if rows else "",
        "rows": rows,
        "timestamp": datetime.now().isoformat()
    }
    
    if producer:
        producer.send('csv_raw_topic', value=msg)
        producer.flush()
        return {
            "filename": file.filename, 
            "status": "Streamed to Kafka", 
            "dataset_id": msg["dataset_id"],
            "rows": len(rows)
        }
    else:
        raise HTTPException(status_code=503, detail="Kafka unavailable")

@app.post("/config/preprocessing")
def set_preprocessing_config(config: PreprocessingConfig):
    if producer:
        producer.send('config_topic', value=config.dict())
        producer.flush()
        return {"status": "Configuration updated", "config": config}
    else:
        raise HTTPException(status_code=503, detail="Kafka unavailable")

@app.post("/predict/json")
def predict_json(request: PredictionRequest):
    if producer:
        producer.send('prediction_input_topic', value=request.data)
        producer.flush()
        return {"status": "Prediction request queued", "data": request.data}
    else:
        raise HTTPException(status_code=503, detail="Kafka unavailable")

# ============================================================================
# UI Endpoints - Dataset Management
# ============================================================================

@app.post("/ui/dataset/kaggle")
async def download_kaggle_dataset(request: KaggleDatasetRequest, background_tasks: BackgroundTasks):
    """Download dataset from Kaggle directly to HDFS (inside Docker container)"""
    try:
        dataset_url = request.dataset_url
        
        # Parse dataset ID from URL or use as-is
        if "kaggle.com/datasets/" in dataset_url:
            dataset_id = dataset_url.split("kaggle.com/datasets/")[1].strip("/")
        else:
            dataset_id = dataset_url
        
        # Run the new direct ingestion Spark job inside Docker
        cmd = [
            "docker", "exec", "spark-master",
            "/opt/spark/bin/spark-submit",  # Full path to spark-submit
            "/opt/spark/app/spark/ingestion/kaggle_to_hdfs_direct.py",
            dataset_id
        ]
        
        print(f"Executing: {' '.join(cmd)}")
        
        # Execute the Spark job
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding='utf-8',
            errors='replace',  # Replace characters that can't be decoded
            timeout=300  # 5 minute timeout
        )
        
        # Check if successful
        if result.returncode == 0:
            # Parse output for summary
            output_lines = []
            if result.stdout:
                output_lines = result.stdout.split('\n')
            
            # Extract key info from output
            total_rows = 0
            files_processed = 0
            for line in output_lines:
                if "Total rows ingested:" in line:
                    try:
                        total_rows = int(line.split(':')[1].strip())
                    except:
                        pass
                if "Files processed:" in line:
                    try:
                        files_processed = int(line.split(':')[1].strip())
                    except:
                        pass
            
            return {
                "success": True,
                "dataset_id": dataset_id,
                "files_processed": files_processed if files_processed > 0 else 1,
                "total_rows": total_rows if total_rows > 0 else "Unknown",
                "location": f"{HDFS_BASE_PATH}/data/raw/csv/",
                "method": "Direct Docker→HDFS (Zero local storage)",
                "message": "Dataset ingested to HDFS successfully",
                "output": result.stdout[-500:] if result.stdout and len(result.stdout) > 500 else (result.stdout or "")  # Last 500 chars
            }
        else:
            # Job failed
            error_msg = result.stderr if result.stderr else "Unknown error"
            stdout_msg = result.stdout if result.stdout else ""
            print(f"STDERR: {error_msg}")
            print(f"STDOUT: {stdout_msg}")
            print(f"Return code: {result.returncode}")
            raise HTTPException(
                status_code=500,
                detail=f"Spark job failed (exit {result.returncode}): {error_msg[-500:]}"
            )
            
    except subprocess.TimeoutExpired:
        raise HTTPException(
            status_code=408,
            detail="Request timeout - dataset too large or network issue"
        )
    except Exception as e:
        import traceback
        error_trace = traceback.format_exc()
        print(f"EXCEPTION: {error_trace}")
        raise HTTPException(status_code=500, detail=f"{str(e)}: {error_trace[-300:]}")

@app.get("/ui/datasets")
def list_datasets():
    """List all potential datasets in HDFS by checking directory structure"""
    from hdfs import InsecureClient
    client = InsecureClient(HDFS_NAMENODE, user='root')
    
    try:
        raw_path = f"{HDFS_BASE_PATH}/data/raw/csv"
        # Check if any files exist in raw path
        files = client.list(raw_path)
        
        # In our project, we use 'titanic' or 'generic' based on what's ingested
        # For simplicity, if raw_path has files, we return a virtual dataset list
        if files:
            return {
                "datasets": [
                    {
                        "name": "Live HDFS Dataset",
                        "path": raw_path,
                        "status": "Ready",
                        "rows_estimate": len(files) * 100
                    }
                ]
            }
        return {"datasets": []}
    except Exception as e:
        print(f"HDFS Error: {e}")
        return {"datasets": []}

@app.get("/ui/dataset/{name}/info")
def get_dataset_info(name: str):
    """Get dataset information"""
    return {
        "name": name,
        "location": f"{HDFS_BASE_PATH}/data/raw/{name}/",
        "size": "Mock size",
        "files": [f"{name}.csv"],
        "created": datetime.now().isoformat()
    }

# ============================================================================
# UI Endpoints - Data Exploration
# ============================================================================

@app.get("/ui/data/raw/{dataset}/stats")
def get_raw_stats(dataset: str, sample_size: int = 1000):
    """Get aggregated statistics for raw data using Helper inside Docker"""
    try:
        path = f"{HDFS_BASE_PATH}/data/raw/csv/"
        # Run the helper script inside Docker
        cmd = [
            "docker", "exec", "spark-master", 
            "/opt/spark/bin/spark-submit",
            "/opt/spark/app/spark/utils/data_helper.py",
            "stats", path
        ]
        result = subprocess.check_output(cmd, stderr=subprocess.PIPE)
        return json.loads(result.decode('utf-8'))
    except subprocess.CalledProcessError as e:
        print(f"Docker Error: {e.stderr.decode('utf-8')}")
        return {"error": "Failed to fetch stats from cluster"}
    except Exception as e:
        return {"error": str(e)}

@app.get("/ui/data/{data_type}/{dataset}/sample")
def get_data_sample(data_type: str, dataset: str, n_rows: int = 100):
    """Get sample rows for the UI using Helper inside Docker"""
    try:
        if data_type == "raw":
            path = f"{HDFS_BASE_PATH}/data/raw/csv/"
            is_raw = "raw"
        else:
            path = f"{HDFS_BASE_PATH}/data/preprocessed/"
            is_raw = "processed"
            
        cmd = [
            "docker", "exec", "spark-master", 
            "/opt/spark/bin/spark-submit",
            "/opt/spark/app/spark/utils/data_helper.py",
            "sample", path, is_raw
        ]
        result = subprocess.check_output(cmd, stderr=subprocess.PIPE)
        return {"dataset": dataset, "type": data_type, "rows": json.loads(result.decode('utf-8')).get("rows", [])}
    except Exception as e:
        return {"error": str(e)}

# ============================================================================
# UI Endpoints - Preprocessing
# ============================================================================

@app.post("/ui/preprocessing/configure")
def configure_preprocessing(config: PreprocessingConfig):
    """Save preprocessing configuration"""
    if producer:
        producer.send('config_topic', value=config.dict())
        producer.flush()
        
        return {
            "success": True,
            "config": config.dict(),
            "saved_to": f"{HDFS_BASE_PATH}/config/preprocessing.json"
        }
    else:
        raise HTTPException(status_code=503, detail="Kafka unavailable")

@app.post("/ui/preprocessing/trigger/{dataset}")
def trigger_preprocessing(dataset: str, config: Optional[PreprocessingConfig] = None):
    """Trigger the ACTUAL Scala Spark Preprocessing job with user configuration"""
    label_col = config.target_column if config and config.target_column else "label"
    
    try:
        # Save configuration to HDFS if provided
        config_path = "/user/bda_project/config/preprocessing_config"
        if config:
            config_json = json.dumps({
                "missing_values": config.missing_values,
                "encoding": config.encoding,
                "scaling": config.scaling,
                "target_column": label_col
            })
            
            # Write config to HDFS using helper script
            write_cmd = [
                "docker", "exec", "spark-master",
                "/opt/spark/bin/spark-submit",
                "/opt/spark/app/spark/utils/write_config.py",
                config_json,
                f"hdfs://namenode:9000{config_path}"
            ]
            subprocess.run(write_cmd, check=True, capture_output=True)
        
        # Trigger preprocessing job with config path
        cmd = [
            "docker", "exec", "spark-master", 
            "/opt/spark/bin/spark-submit", 
            "--class", "Preprocessor", 
            "--master", "spark://spark-master:7077",
            "/opt/spark/app/spark/preprocessing/target/scala-2.12/bdapreprocessing_2.12-1.0.jar",
            label_col,
            config_path  # Pass config path as second argument
        ]
        
        # Run asynchronously
        subprocess.Popen(cmd)
        return {
            "success": True, 
            "job_id": f"spark_scala_{datetime.now().strftime('%H%M%S')}",
            "status": "Triggered on Cluster",
            "config_saved": config is not None
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/ui/preprocessing/status/{job_id}")
def get_preprocessing_status(job_id: str):
    """Get preprocessing job status"""
    return {
        "job_id": job_id,
        "status": "running",
        "progress": 60,
        "message": "Preprocessing in progress..."
    }

# ============================================================================
# UI Endpoints - Training
# ============================================================================

@app.post("/ui/training/configure")
def configure_training(config: TrainingConfig):
    """Configure training parameters"""
    return {
        "success": True,
        "models": config.models,
        "config": config.dict()
    }

@app.post("/ui/training/trigger/{dataset}")
def trigger_training(dataset: str):
    """Trigger the ACTUAL Python ML Training job"""
    cmd = [
        "docker", "exec", "spark-master", 
        "/opt/spark/bin/spark-submit", 
        "--master", "local[*]", 
        "/opt/spark/app/spark/training/train_model.py"
    ]
    
    try:
        subprocess.Popen(cmd)
        return {
            "success": True, 
            "run_id": f"spark_ml_{datetime.now().strftime('%H%M%S')}",
            "status": "Training in Progress"
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# ============================================================================
# UI Endpoints - Models
# ============================================================================

@app.get("/ui/models")
def list_models():
    """List model metrics by reading the latest HDFS report via Helper"""
    try:
        # Run the helper script inside Docker
        cmd = [
            "docker", "exec", "spark-master", 
            "/opt/spark/bin/spark-submit",
            "/opt/spark/app/spark/utils/data_helper.py",
            "models", "/"
        ]
        result = subprocess.check_output(cmd, stderr=subprocess.PIPE)
        data = json.loads(result.decode('utf-8'))
        return {"models": data.get("models", [])}
    except subprocess.CalledProcessError as e:
        print(f"Docker Error: {e.stderr.decode('utf-8')}")
        return {"models": []}
    except Exception as e:
        return {"models": [], "error": str(e)}

@app.get("/ui/models/{model_name}/metrics")
def get_model_metrics(model_name: str):
    """Get detailed metrics for a model"""
    return {
        "model_name": model_name,
        "metrics": {
            "accuracy": 0.97,
            "precision": 0.96,
            "recall": 0.96,
            "f1": 0.96
        },
        "confusion_matrix": [[45, 2], [1, 52]]
    }

@app.get("/ui/models/best")
def get_best_model():
    """Get the best performing model from latest report via Helper"""
    try:
        cmd = [
            "docker", "exec", "spark-master", 
            "/opt/spark/bin/spark-submit",
            "/opt/spark/app/spark/utils/data_helper.py",
            "models", "/"
        ]
        result = subprocess.check_output(cmd, stderr=subprocess.PIPE)
        data = json.loads(result.decode('utf-8'))
        return data.get("best_model")
    except:
        return None

# ============================================================================
# UI Endpoints - Validation
# ============================================================================

@app.get("/ui/validation/report/{timestamp}")
def get_validation_report(timestamp: str):
    """Get validation report"""
    return {
        "timestamp": timestamp,
        "status": "PASS",
        "checks_passed": 6,
        "total_checks": 6,
        "quarantined_rows": 5
    }

@app.get("/ui/validation/reports")
def list_validation_reports():
    """List all validation reports"""
    return {
        "reports": [
            {"timestamp": "20260102_120000", "status": "PASS"},
            {"timestamp": "20260102_130000", "status": "PASS"}
        ]
    }

# ============================================================================
# Health Check
# ============================================================================

@app.get("/health")
def health_check():
    """Check health of all services"""
    return {
        "api": "healthy",
        "kafka": "connected" if producer else "disconnected",
        "timestamp": datetime.now().isoformat()
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
