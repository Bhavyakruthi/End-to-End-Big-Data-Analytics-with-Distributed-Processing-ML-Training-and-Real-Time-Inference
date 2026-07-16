import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{Imputer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler, MinMaxScaler}
import org.apache.spark.ml.Pipeline

object Preprocessor {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("DistributedPreprocessing")
      .getOrCreate()

    import spark.implicits._

    // 1. Configuration
    val labelColName = if (args.length > 0) args(0) else "label"
    val configPath = if (args.length > 1) args(1) else ""
    val rawPath = "hdfs://namenode:9000/user/bda_project/data/raw/csv/"
    
    // Read configuration from HDFS if provided
    val config = if (configPath.nonEmpty) {
      try {
        val configRDD = spark.sparkContext.textFile(s"hdfs://namenode:9000$configPath")
        val configJson = configRDD.collect().mkString("")
        import scala.util.parsing.json._
        JSON.parseFull(configJson).get.asInstanceOf[Map[String, String]]
      } catch {
        case e: Exception => 
          println(s"⚠ Warning: Could not read config from $configPath, using defaults: ${e.getMessage}")
          Map[String, String]()
      }
    } else {
      Map[String, String]()
    }
    
    // Extract configuration values with defaults
    val imputeStrategy = config.getOrElse("missing_values", "mean")
    val encodingMethod = config.getOrElse("encoding", "OneHotEncoder")
    val scalingMethod = config.getOrElse("scaling", "StandardScaler")
    
    println(s"🚀 Starting Generalized Preprocessing...")
    println(s"🎯 Target Label Column: $labelColName")
    println(s"📊 Configuration:")
    println(s"   - Imputation: $imputeStrategy")
    println(s"   - Encoding: $encodingMethod")
    println(s"   - Scaling: $scalingMethod")

    // 2. Read Raw Data (Supporting both legacy CSV-in-Parquet and new Structured Parquet)
    println(s"Reading raw data from: $rawPath")
    
    // Try multiple patterns to handle subdirectories
    val patterns = Seq(
      rawPath + "*/*.parquet", // Subdirectories (our new default)
      rawPath + "*.parquet"    // Direct files (old/manual uploads)
    )
    
    var rawDF = spark.emptyDataFrame
    var loadSuccess = false
    
    for (p <- patterns if !loadSuccess) {
      try {
        rawDF = spark.read.parquet(p)
        if (!rawDF.isEmpty) {
          println(s" Successfully loaded data from pattern: $p")
          loadSuccess = true
        }
      } catch {
        case _: Exception => println(s"ℹ Pattern not found or empty: $p")
      }
    }

    if (!loadSuccess) {
      throw new Exception(s" Path not found or no Parquet files exist in: $rawPath")
    }

    // 3. Handle Data Format (Structured vs Raw String)
    val df_raw = if (rawDF.columns.contains("data") && rawDF.columns.length == 1) {
      println(" Detected 'Raw String' format (legacy). Parsing CSV content...")
      val dataContent = rawDF.select("data").as[String]
      spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(dataContent)
    } else {
      println(" Detected 'Structured' format (new). Using columns directly.")
      rawDF
    }

    // Check if the label column exists, if not, try common candidates or last column
    val actualLabelCol = if (df_raw.columns.contains(labelColName)) {
      labelColName
    } else if (df_raw.columns.contains("Survived")) { // Backward compatibility for Titanic
      "Survived"
    } else if (df_raw.columns.contains("species")) { // For Iris
      "species"
    } else {
      val lastCol = df_raw.columns.last
      println(s"⚠ Warning: Label '$labelColName' not found. Defaulting to last column: '$lastCol'")
      lastCol
    }

    // Rename target to 'label' and drop nulls in target
    val df = df_raw.withColumnRenamed(actualLabelCol, "label").na.drop(Seq("label"))
    
    println(" Inferred Schema:")
    df.printSchema()
    df.show(5)

    // 4. Feature Selection
    // Exclude label and common non-feature columns (ID, index)
    val excludedCols = Set("label", "PassengerId", "id", "index", "id_index")
    
    val numericCols = df.schema.fields.filter(f => 
       (f.dataType.typeName == "double" || f.dataType.typeName == "integer" || f.dataType.typeName == "long" || f.dataType.typeName == "float") && 
       !excludedCols.contains(f.name)
    ).map(_.name)
    
    val categoricalCols = df.schema.fields.filter(f => 
      f.dataType.typeName == "string" && !excludedCols.contains(f.name)
    ).map(_.name)

    println(s" Detected Numeric Features: ${numericCols.mkString(", ")}")
    println(s" Detected Categorical Features: ${categoricalCols.mkString(", ")}")

    // ── DEMO PAUSE 1/2 ── Schema analysed, DAG visible at http://localhost:4040
    println("\n" + "="*60)
    println("DEMO PAUSE 1/2 -- Schema & Features Detected")
    println("Open http://localhost:4040/jobs/ to see the READ job DAG")
    println("Resuming in 40 seconds...")
    println("="*60)
    Thread.sleep(40000)

    // 5. Pipeline Stages
    var stages = Array[org.apache.spark.ml.PipelineStage]()

    // Missing Values (Imputation for Numeric) - Use user-selected strategy
    if (numericCols.nonEmpty) {
      val imputer = new Imputer()
        .setInputCols(numericCols)
        .setOutputCols(numericCols.map(c => s"${c}_imputed"))
        .setStrategy(imputeStrategy) // User-configurable: mean, median, or mode
      stages = stages :+ imputer
    }

    // Encoding (User-configurable: OneHotEncoder or LabelEncoder)
    var categoricalInputCols = Array[String]()
    
    if (categoricalCols.nonEmpty) {
      // Always apply StringIndexer first
      val indexers = categoricalCols.map { colName =>
        new StringIndexer()
          .setInputCol(colName)
          .setOutputCol(s"${colName}_index")
          .setHandleInvalid("keep")
      }
      stages = stages ++ indexers
      
      // Apply OneHotEncoder only if user selected it
      if (encodingMethod == "OneHotEncoder") {
        val encoders = categoricalCols.map { colName =>
          new OneHotEncoder()
            .setInputCol(s"${colName}_index")
            .setOutputCol(s"${colName}_vec")
        }
        stages = stages ++ encoders
        categoricalInputCols = categoricalCols.map(c => s"${c}_vec")
      } else {
        // LabelEncoder: Use indexed columns directly
        categoricalInputCols = categoricalCols.map(c => s"${c}_index")
      }
    }

    // Vector Assembler - Use appropriate categorical columns based on encoding method
    val inputCols = numericCols.map(c => s"${c}_imputed") ++ categoricalInputCols
    
    if (inputCols.nonEmpty) {
      val assembler = new VectorAssembler()
        .setInputCols(inputCols)
        .setOutputCol("features_unscaled")
      stages = stages :+ assembler
      
      // Scaling - Use user-selected method
      val scaler = scalingMethod match {
        case "StandardScaler" =>
          new StandardScaler()
            .setInputCol("features_unscaled")
            .setOutputCol("features")
            .setWithStd(true)
            .setWithMean(false)
        case "MinMaxScaler" =>
          new MinMaxScaler()
            .setInputCol("features_unscaled")
            .setOutputCol("features")
        case _ =>
          // Default to StandardScaler
          new StandardScaler()
            .setInputCol("features_unscaled")
            .setOutputCol("features")
            .setWithStd(true)
            .setWithMean(false)
      }
      stages = stages :+ scaler
    }

    // 6. Execute Pipeline
    if (stages.nonEmpty) {
      val pipeline = new Pipeline().setStages(stages)
      val model = pipeline.fit(df)
      val processedData = model.transform(df)

      // 7. Write Results
      val outputPath = "hdfs://namenode:9000/user/bda_project/data/preprocessed/"
      processedData.write.mode("overwrite").parquet(outputPath)
      
      val pipelineModelPath = "hdfs://namenode:9000/user/bda_project/models/preprocessing_pipeline"
      model.write.overwrite().save(pipelineModelPath)
      
      println(s"Preprocessing complete. Models and data saved to HDFS.")

      // ── DEMO PAUSE 2/2 ── Pipeline done, show WRITE DAG
      println("\n" + "="*60)
      println("DEMO PAUSE 2/2 -- Pipeline Complete, Data Written to HDFS")
      println("Open http://localhost:4040/stages/ to see the WRITE job DAG")
      println("Resuming in 40 seconds...")
      println("="*60)
      Thread.sleep(40000)
    } else {
      println("Error: No features detected to process.")
    }

    // Keep Spark UI alive for 2 minutes to allow screenshots of DAG at http://localhost:4040
    println("\n⏸  Spark UI is live at http://localhost:4040")
    println("   Take your screenshots now! Closing in 120 seconds...")
    for (remaining <- 120 to 10 by -10) {
      println(s"   Closing in $remaining seconds...")
      Thread.sleep(10000)
    }
    println("   Shutting down Spark session now.")

    spark.stop()
  }
}
