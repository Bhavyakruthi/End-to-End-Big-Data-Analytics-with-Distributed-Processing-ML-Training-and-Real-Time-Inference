#!/usr/bin/env python3
"""
Helper script to write preprocessing configuration to HDFS.
Usage: write_config.py <json_string> <hdfs_path>
"""
import sys
import json
from pyspark.sql import SparkSession

def write_config(json_str, hdfs_path):
    """Write JSON configuration to HDFS"""
    try:
        # Validate JSON
        config = json.loads(json_str)
        
        # Create Spark session
        spark = SparkSession.builder \
            .appName("WriteConfig") \
            .getOrCreate()
        
        # Write to HDFS using Spark
        # Create a DataFrame with single row containing JSON
        df = spark.createDataFrame([(json_str,)], ["config"])
        
        # Write as text file
        df.coalesce(1).write.mode("overwrite").text(hdfs_path)
        
        spark.stop()
        
        return {"success": True, "path": hdfs_path}
    except Exception as e:
        return {"success": False, "error": str(e)}

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print(json.dumps({"success": False, "error": "Usage: write_config.py <json_string> <hdfs_path>"}))
        sys.exit(1)
    
    json_str = sys.argv[1]
    hdfs_path = sys.argv[2]
    
    result = write_config(json_str, hdfs_path)
    print(json.dumps(result))
