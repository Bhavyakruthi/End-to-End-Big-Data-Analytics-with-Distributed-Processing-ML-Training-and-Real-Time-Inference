"""
Kafka to HDFS Streaming Consumer
Consumes from csv_raw_topic and writes to HDFS
Handles both metadata and data messages from KaggleIngestor
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, explode, lit
from pyspark.sql.types import StructType, StructField, StringType, ArrayType
import sys

def ingest_data():
    """
    Spark Structured Streaming job to consume from Kafka and write to HDFS
    Handles messages from KaggleIngestor with format:
    - Metadata: {"type": "metadata", "dataset_id": "...", "filename": "...", "header": "..."}
    - Data: {"type": "data", "dataset_id": "...", "filename": "...", "rows": ["row1", "row2", ...]}
    """
    spark = SparkSession.builder \
        .appName("KafkaToHDFS_Ingestion") \
        .config("spark.sql.streaming.checkpointLocation.root", "hdfs://namenode:9000/user/bda_project/checkpoints/") \
        .getOrCreate()
    
    print("="*80)
    print("KAFKA → HDFS STREAMING INGESTION")
    print("="*80)
    print("\n📡 Starting Kafka consumer...")
    print(f"  Topic: csv_raw_topic")
    print(f"  Output: hdfs://namenode:9000/user/bda_project/data/raw/csv/")
    
    # Define schema for KaggleIngestor messages
    # Can be either metadata or data messages
    schema = StructType([
        StructField("type", StringType(), True),
        StructField("dataset_id", StringType(), True),
        StructField("filename", StringType(), True),
        StructField("header", StringType(), True),
        StructField("rows", ArrayType(StringType()), True),
        StructField("timestamp", StringType(), True)
    ])
    
    # Also support legacy format from file upload
    legacy_schema = StructType([
        StructField("filename", StringType(), True),
        StructField("content_type", StringType(), True),
        StructField("data", StringType(), True)
    ])
    
    try:
        # CSV Topic Ingestion
        print("\n📥 Connecting to Kafka broker...")
        csv_df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:29092") \
            .option("subscribe", "csv_raw_topic") \
            .option("startingOffsets", "earliest") \
            .option("failOnDataLoss", "false") \
            .load()
        
        print("✓ Connected to Kafka")
        
        # Parse JSON value - try KaggleIngestor format first
        print("\n🔄 Processing streaming data...")
        
        # Parse as KaggleIngestor format
        parsed_df = csv_df.select(
            from_json(col("value").cast("string"), schema).alias("parsed")
        ).select("parsed.*")
        
        # Filter out metadata messages or malformed records where rows is null
        valid_df = parsed_df.filter(col("rows").isNotNull())
        
        # Explode rows array for data messages
        exploded_df = valid_df.withColumn(
            "row_data",
            explode(col("rows"))
        )
        
        # Select relevant columns for HDFS storage
        output_df = exploded_df.select(
            col("dataset_id"),
            col("filename"),
            col("row_data").alias("data"),
            col("timestamp")
        )
        
        # Write to HDFS in Parquet format
        print(f"\n💾 Writing to HDFS...")
        # Checkpoint v4 to force fresh start
        query_csv = output_df.writeStream \
            .outputMode("append") \
            .format("parquet") \
            .option("path", "hdfs://namenode:9000/user/bda_project/data/raw/csv/") \
            .option("checkpointLocation", "hdfs://namenode:9000/user/bda_project/checkpoints/ingest_csv_v4") \
            .start()
        
        print("✓ Streaming query started")
        print("\n" + "="*80)
        print("STREAMING STATUS: ACTIVE")
        print("="*80)
        print("\n⏳ Waiting for data from Kafka topic 'csv_raw_topic'...")
        print("   Press Ctrl+C to stop\n")
        
        # Await termination
        query_csv.awaitTermination()
        
    except KeyboardInterrupt:
        print("\n\n⚠  Streaming interrupted by user")
        print("Stopping gracefully...")
        spark.stop()
        sys.exit(0)
        
    except Exception as e:
        print(f"\n\n✗ Error in streaming ingestion: {e}")
        import traceback
        traceback.print_exc()
        spark.stop()
        sys.exit(1)

if __name__ == "__main__":
    ingest_data()
