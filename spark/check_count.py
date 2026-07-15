from pyspark.sql import SparkSession
import os

spark = SparkSession.builder \
    .appName("CheckDataCount") \
    .getOrCreate()

path = "hdfs://namenode:9000/user/bda_project/data/raw/csv/"
try:
    df = spark.read.parquet(path)
    count = df.count()
    print(f"✅ ROW COUNT IN HDFS: {count}")
    print("📋 SCHEMA:")
    df.printSchema()
    
    # Try to parse the data column as CSV to see what Spark thinks
    print("📋 PARSED CSV SCHEMA:")
    dataContent = df.select("data").rdd.map(lambda r: r[0])
    csv_df = spark.read.option("header", "true").option("inferSchema", "true").csv(dataContent)
    csv_df.printSchema()
    csv_df.show(5)
except Exception as e:
    print(f"✗ Error reading HDFS: {e}")

spark.stop()
