from pyspark.sql import SparkSession

def debug():
    spark = SparkSession.builder \
        .appName("DebugKafka") \
        .getOrCreate()
        
    print("DEBUG: Connecting to Kafka...")
    
    # Read raw
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "csv_raw_topic") \
        .option("startingOffsets", "latest") \
        .load()
        
    print("DEBUG: Source created. Starting console sink...")
    
    # Write to console
    query = df.selectExpr("CAST(value AS STRING)").writeStream \
        .outputMode("append") \
        .format("console") \
        .start()
        
    query.awaitTermination()

if __name__ == "__main__":
    debug()
