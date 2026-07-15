from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegressionModel, RandomForestClassificationModel, GBTClassificationModel
from pyspark.sql.functions import from_json, col, struct, to_json
from pyspark.sql.types import StructType, StructField, DoubleType, StringType

def realtime_prediction():
    spark = SparkSession.builder \
        .appName("RealTimePrediction") \
        .getOrCreate()
    
    print("Starting Real-time Prediction Service...")
    
    # Load Preprocessing Pipeline Model
    # This pipeline includes: Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
    pipeline_path = "hdfs://namenode:9000/user/bda_project/models/preprocessing_pipeline"
    print(f"Loading preprocessing pipeline from {pipeline_path}")
    
    try:
        preprocessing_pipeline = PipelineModel.load(pipeline_path)
        print("✓ Preprocessing pipeline loaded successfully")
    except Exception as e:
        print(f"✗ Error loading preprocessing pipeline: {e}")
        print("Make sure to run the Scala preprocessing job first to generate the pipeline model.")
        spark.stop()
        return
    
    # Load Trained Classification Model
    model_path = "hdfs://namenode:9000/user/bda_project/models/best_model"
    print(f"Loading classification model from {model_path}")
    
    try:
        # Try loading as different model types (since we don't know which was best)
        try:
            classification_model = LogisticRegressionModel.load(model_path)
            print("✓ Loaded Logistic Regression model")
        except:
            try:
                classification_model = RandomForestClassificationModel.load(model_path)
                print("✓ Loaded Random Forest model")
            except:
                classification_model = GBTClassificationModel.load(model_path)
                print("✓ Loaded GBT model")
    except Exception as e:
        print(f"✗ Error loading classification model: {e}")
        print("Make sure to run the training job first to generate the model.")
        spark.stop()
        return
    
    # 3. Dynamic Schema Discovery
    # We infer the schema from the existing raw data in HDFS
    print("Discovering schema from HDFS raw data...")
    raw_path = "hdfs://namenode:9000/user/bda_project/data/raw/csv/"
    try:
        # Read the raw parquet strings
        raw_strings = spark.read.parquet(raw_path).select("data")
        # Use Spark to infer the CSV schema from these strings
        temp_df = spark.read.option("header", "true").option("inferSchema", "true").csv(raw_strings.rdd.map(lambda x: x.data))
        schema = temp_df.schema
        print("✓ Inferred Schema from HDFS:")
        temp_df.printSchema()
    except Exception as e:
        print(f"⚠ Warning: Could not infer schema from HDFS: {e}")
        print("Falling back to Titanic default schema...")
        schema = StructType([
            StructField("PassengerId", DoubleType(), True),
            StructField("Pclass", DoubleType(), True),
            StructField("Name", StringType(), True),
            StructField("Sex", StringType(), True),
            StructField("Age", DoubleType(), True),
            StructField("SibSp", DoubleType(), True),
            StructField("Parch", DoubleType(), True),
            StructField("Ticket", StringType(), True),
            StructField("Fare", DoubleType(), True),
            StructField("Cabin", StringType(), True),
            StructField("Embarked", StringType(), True)
        ])
    
    # 4. Connect to Kafka Stream
    print("Connecting to Kafka topic: prediction_input_topic")
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "prediction_input_topic") \
        .option("startingOffsets", "latest") \
        .load()
    
    # 5. Parse and Transform
    print("Setting up stream processing...")
    # Parse JSON from Kafka using the discovered schema
    parsed = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    # Apply Preprocessing Pipeline
    preprocessed = preprocessing_pipeline.transform(parsed)
    
    # Apply Classification Model
    predictions = classification_model.transform(preprocessed)
    
    # Select all available columns + probability + prediction
    # We create a struct for easy JSON serialization
    output = predictions.select(
        to_json(struct([col(c) for c in predictions.columns])).alias("value")
    )
    
    # Write Predictions to Kafka
    print("Writing predictions to Kafka topic: predictions_output_topic")
    query = output.writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("topic", "predictions_output_topic") \
        .option("checkpointLocation", "hdfs://namenode:9000/user/bda_project/checkpoints/predict") \
        .start()
    
    print("✓ Real-time Prediction Service is running!")
    print("  - Input topic: prediction_input_topic")
    print("  - Output topic: predictions_output_topic")
    print("  - Checkpoint: hdfs://namenode:9000/user/bda_project/checkpoints/predict")
    
    query.awaitTermination()

if __name__ == "__main__":
    realtime_prediction()
