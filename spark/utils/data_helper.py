import sys
import json
import pyspark
from pyspark.sql import SparkSession
import pandas as pd
import numpy as np

def get_spark():
    return SparkSession.builder \
        .appName("DataHelper") \
        .getOrCreate()

def get_stats(path, sample_size=1000):
    try:
        spark = get_spark()
        # path is like /user/bda_project/data/raw/csv/
        # Add hdfs://namenode:9000 prefix if not present, but usually Spark on Docker resolves /user/...
        # Let's use full URI to be safe
        # Use glob pattern to ignore _spark_metadata which might be corrupted after reset
        # With new structure, data is in subdirectories: /csv/Dataset-Name/
        patterns = [
            f"hdfs://namenode:9000{path.rstrip('/')}/*/*.parquet",  # Subdirectories
            f"hdfs://namenode:9000{path.rstrip('/')}/*.parquet"     # Direct files
        ]
        
        df = None
        for full_path in patterns:
            try:
                df = spark.read.parquet(full_path)
                break
            except:
                continue
        
        if df is None:
            return {"error": "No parquet files found"}
        
        count = df.count()
        
        # Check if the data is "raw" (single 'data' column) or already structured
        if "data" in df.columns:
            # Raw string data (old approach)
            sample_rows = df.select("data").limit(sample_size).collect()
            sample_data = [r['data'] for r in sample_rows]
            
            if not sample_data:
                return {"error": "No data content found"}

            from io import StringIO
            pdf = pd.read_csv(StringIO("\n".join(sample_data)))
            
            cols = []
            for col in pdf.columns:
                cols.append({
                    "name": col,
                    "type": str(pdf[col].dtype),
                    "nulls": int(pdf[col].isnull().sum())
                })
        else:
            # Already structured (new approach)
            cols = []
            for field in df.schema:
                cols.append({
                    "name": field.name,
                    "type": field.dataType.simpleString(),
                    "nulls": 0  # Estimation or omit
                })
            
        return {
            "total_rows": count,
            "columns": cols,
            "label_distribution": {}
        }
    except Exception as e:
        return {"error": str(e)}

def get_sample(path, n_rows=100, is_raw=True):
    try:
        spark = get_spark()
        # Try subdirectories first, then direct files
        patterns = [
            f"hdfs://namenode:9000{path.rstrip('/')}/*/*.parquet",
            f"hdfs://namenode:9000{path.rstrip('/')}/*.parquet"
        ]
        
        df = None
        for full_path in patterns:
            try:
                df = spark.read.parquet(full_path).limit(n_rows)
                break
            except:
                continue
        
        if df is None:
            return {"error": "No parquet files found"}
        
        # Check for 'data' column
        if "data" in df.columns and is_raw:
            sample_rows = df.select("data").collect()
            sample_data = [r['data'] for r in sample_rows]
             # Parse as CSV
            from io import StringIO
            if not sample_data:
                return {"rows": []}
            pdf = pd.read_csv(StringIO("\n".join(sample_data)))
            # Replace NaN/Infinity with None for valid JSON serialization
            pdf = pdf.replace([np.inf, -np.inf, np.nan], None)
            return {"rows": pdf.to_dict(orient="records")}
        else:
            # Preprocessed or structured data
            # Helper to convert Vectors to lists
            def sanitize_row(row):
                d = row.asDict()
                for k, v in d.items():
                    # Check for Spark ML Vectors (have .toArray method)
                    if hasattr(v, 'toArray'):
                        d[k] = v.toArray().tolist()
                    elif isinstance(v, (np.float32, np.float64)):
                        if np.isnan(v) or np.isinf(v):
                            d[k] = None
                        else:
                            d[k] = float(v)
                return d
                
            rows = [sanitize_row(row) for row in df.collect()]
            return {"rows": rows}
            
    except Exception as e:
        return {"error": str(e)}

def get_models(base_path="/user/bda_project"):
    """Read specific JSON report from HDFS"""
    try:
        report_path = f"{base_path}/reports/model_comparison/latest/"
        spark = get_spark()
        
        # Function to read text file from HDFS using SparkContext
        # Read the directory directly (Spark handles part-files inside)
        rdd = spark.sparkContext.textFile(f"hdfs://namenode:9000{report_path}")
        json_str = rdd.collect()
        
        if not json_str:
            return {"models": []}
            
        # Join in case of multiline (though usually it's one line for simple json)
        full_json = "".join(json_str)
        data = json.loads(full_json)
        
        # Format for UI same as API did
        formatted = []
        for m in data.get("all_models", []):
            formatted.append({
                "name": m["name"],
                "accuracy": m["metrics"]["accuracy"],
                "precision": m["metrics"]["precision"],
                "recall": m["metrics"]["recall"],
                "f1": m["metrics"]["f1"],
                "timestamp": m.get("timestamp")
            })
            
        return {
            "models": formatted, 
            "best_model": {
                "name": data.get("best_model"),
                "accuracy": data.get("best_f1"),
                "location": f"{base_path}/models/best_model"
            }
        }
    except Exception as e:
        return {"error": str(e), "models": []}

if __name__ == "__main__":
    # Usage: python data_helper.py <command> <path> [args]
    cmd = sys.argv[1]
    path = sys.argv[2]
    
    result = {}
    if cmd == "stats":
        result = get_stats(path)
    elif cmd == "sample":
        is_raw = (sys.argv[3] == "raw")
        result = get_sample(path, is_raw=is_raw)
    elif cmd == "models":
        result = get_models()
        
    print(json.dumps(result))
