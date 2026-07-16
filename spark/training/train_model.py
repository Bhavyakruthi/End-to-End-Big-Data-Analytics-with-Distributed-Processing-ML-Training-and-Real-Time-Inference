from pyspark.sql import SparkSession
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
import mlflow
import mlflow.spark
import sys
import json
from datetime import datetime

def train_models():
    """
    Train multiple ML models per master spec:
    - Logistic Regression
    - Random Forest
    - Gradient Boosted Trees
    
    Evaluate with comprehensive metrics and register best model to MLflow + HDFS
    """
    spark = SparkSession.builder \
        .appName("ModelTraining") \
        .getOrCreate()
    
    print("="*80)
    print("ML MODEL TRAINING")
    print("="*80)
    
    # Load Preprocessed Data
    data_path = "hdfs://namenode:9000/user/bda_project/data/preprocessed/"
    print(f"\n📂 Loading preprocessed data from: {data_path}")
    
    try:
        df = spark.read.parquet(data_path)
        print(f"✓ Data loaded: {df.count()} rows")
    except Exception as e:
        print(f"✗ Error loading data: {e}")
        spark.stop()
        sys.exit(1)

    # ── DEMO PAUSE 1/3 ── Data loaded, DAG visible at http://localhost:4040
    import time
    print("\n" + "="*60)
    print("⏸  DEMO PAUSE 1/3 — Data Loaded")
    print("   Open http://localhost:4040/jobs/ to see the READ job DAG")
    print("   Resuming in 40 seconds...")
    print("="*60)
    time.sleep(40)
    
    # Verify required columns
    if 'features' not in df.columns or 'label' not in df.columns:
        print("✗ Error: Required columns 'features' and 'label' not found")
        spark.stop()
        sys.exit(1)
        
    # Check if label is string/categorical and index it if necessary
    # Robust check: If it's NOT numeric, treat as categorical
    label_dtype = [dtype for name, dtype in df.dtypes if name == "label"][0]
    print(f"\n🔍 Detected label column type: '{label_dtype}'")
    
    numeric_types = ['int', 'integer', 'double', 'float', 'long', 'bigint', 'smallint', 'tinyint']
    
    # If not numeric, apply StringIndexer
    if label_dtype not in numeric_types:
        print(f"ℹ Label is not numeric ({label_dtype}). Applying StringIndexer...")
        from pyspark.ml.feature import StringIndexer
        
        # Drop existing indexed column if it exists just in case
        if "label_indexed" in df.columns:
            df = df.drop("label_indexed")
            
        indexer = StringIndexer(inputCol="label", outputCol="label_indexed", handleInvalid="skip")
        indexer_model = indexer.fit(df)
        df = indexer_model.transform(df)
        
        # Replace original label with indexed label
        df = df.drop("label").withColumnRenamed("label_indexed", "label")
        print("✓ Label successfully indexed to numeric")
    else:
        print("✓ Label is already numeric.")
    
    # Split Data
    print("\n📊 Splitting data (80% train, 20% test)...")
    train, test = df.randomSplit([0.8, 0.2], seed=42)
    print(f"  Train: {train.count()} rows")
    print(f"  Test: {test.count()} rows")

    # ── DEMO PAUSE 2/3 ── Split done, show DAG for split stage
    print("\n" + "="*60)
    print("⏸  DEMO PAUSE 2/3 — Data Split Complete")
    print("   Open http://localhost:4040/stages/ to see the split DAG")
    print("   Resuming in 40 seconds...")
    print("="*60)
    time.sleep(40)
    
    # Initialize Models
    lr = LogisticRegression(labelCol="label", featuresCol="features", maxIter=10)
    rf = RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=20)
    gbt = GBTClassifier(labelCol="label", featuresCol="features", maxIter=10)
    
    models = {
        "LogisticRegression": lr,
        "RandomForest": rf,
        "GradientBoostedTrees": gbt
    }
    
    # Evaluators
    accuracy_evaluator = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy")
    precision_evaluator = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="weightedPrecision")
    recall_evaluator = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="weightedRecall")
    f1_evaluator = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1")
    
    # For AUC (binary classification)
    try:
        auc_evaluator = BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    except:
        auc_evaluator = None
    
    # MLflow Configuration
    mlflow.set_tracking_uri("http://mlflow-server:5000")
    mlflow.set_experiment("BDA_Project_Experiment")
    
    best_model = None
    best_metric = 0.0
    best_model_name = ""
    all_results = []
    
    print("\n" + "="*80)
    print("TRAINING MODELS")
    print("="*80)
    
    for name, estimator in models.items():
        print(f"\n🔄 Training {name}...")
        
        with mlflow.start_run(run_name=name):
            try:
                # Train model
                model = estimator.fit(train)
                print(f"  ✓ Training complete")
                
                # Make predictions
                predictions = model.transform(test)
                
                # Evaluate metrics
                accuracy = accuracy_evaluator.evaluate(predictions)
                precision = precision_evaluator.evaluate(predictions)
                recall = recall_evaluator.evaluate(predictions)
                f1 = f1_evaluator.evaluate(predictions)
                
                # Try to get AUC if binary classification
                auc = None
                if auc_evaluator:
                    try:
                        auc = auc_evaluator.evaluate(predictions)
                    except:
                        auc = None
                
                # Log metrics
                metrics = {
                    "accuracy": round(accuracy, 4),
                    "precision": round(precision, 4),
                    "recall": round(recall, 4),
                    "f1": round(f1, 4)
                }
                
                if auc is not None:
                    metrics["auc"] = round(auc, 4)
                
                print(f"\n  📈 Metrics for {name}:")
                for metric_name, value in metrics.items():
                    print(f"    • {metric_name}: {value}")
                    mlflow.log_metric(metric_name, value)
                
                # Log parameters
                mlflow.log_param("model_type", name)
                mlflow.log_param("train_size", train.count())
                mlflow.log_param("test_size", test.count())
                
                # Log model to MLflow (Optional - don't crash if libhdfs missing)
                try:
                    mlflow.spark.log_model(model, "model")
                    print(f"  ✓ Model logged to MLflow")
                except Exception as me:
                    print(f"  ⚠ Alert: Could not log model artifact to MLflow: {me}")
                
                # Track for comparison
                result = {
                    "name": name,
                    "metrics": metrics,
                    "timestamp": datetime.now().isoformat()
                }
                all_results.append(result)
                
                # Update best model (based on F1 score)
                if f1 > best_metric:
                    best_metric = f1
                    best_model = model
                    best_model_name = name
                    print(f"  ⭐ New best model found: {name} (F1: {f1:.4f})")
                
                print(f"  ✓ {name} evaluation complete")

                # ── DEMO PAUSE — After each model, show DAG
                print("\n" + "-"*60)
                print(f"⏸  DEMO PAUSE — {name} trained")
                print("   Open http://localhost:4040/jobs/ to see this model's DAG")
                print("   Resuming in 40 seconds...")
                print("-"*60)
                time.sleep(40)

            except Exception as e:
                print(f"  ✗ Error training {name}: {e}")
                import traceback
                traceback.print_exc()
                continue
    
    print("\n" + "="*80)
    print("MODEL COMPARISON")
    print("="*80)
    
    # Display comparison table
    print(f"\n{'Model':<25} {'Accuracy':<12} {'Precision':<12} {'Recall':<12} {'F1':<12} {'AUC':<12}")
    print("-" * 85)
    
    for result in all_results:
        m = result["metrics"]
        auc_str = f"{m.get('auc', 'N/A'):<12}" if 'auc' in m else "N/A".ljust(12)
        print(f"{result['name']:<25} {m['accuracy']:<12} {m['precision']:<12} {m['recall']:<12} {m['f1']:<12} {auc_str}")
    
    print("\n" + "="*80)
    print(f"🏆 BEST MODEL: {best_model_name} (F1: {best_metric:.4f})")
    print("="*80)
    
    # Register Best Model
    if best_model:
        print(f"\n💾 FINALIZING BEST MODEL: {best_model_name}")
        
        # Save to HDFS for Real-time inference (Direct Spark call - Reliable)
        try:
            model_path = "hdfs://namenode:9000/user/bda_project/models/best_model"
            print(f"📥 Saving model to HDFS: {model_path}...")
            best_model.write().overwrite().save(model_path)
            print(f"✓ Best model successfully saved to HDFS")
        except Exception as e:
            print(f"❌ CRITICAL ERROR saving model to HDFS: {e}")
            import traceback
            traceback.print_exc()

        # Log metrics to MLflow (Optional - don't crash)
        try:
            print(f"🌐 Logging final metrics to MLflow...")
            with mlflow.start_run(run_name=f"Best_Model_Registered"):
                mlflow.log_param("best_model_name", best_model_name)
                mlflow.log_metric("best_f1", best_metric)
                
                # Find best model metrics
                best_metrics = next(r["metrics"] for r in all_results if r["name"] == best_model_name)
                for metric_name, value in best_metrics.items():
                    mlflow.log_metric(f"best_{metric_name}", value)
                
                print(f"✓ Metrics logged to MLflow")
                
                # Try logging model but don't fail if it crashes
                try:
                    mlflow.spark.log_model(best_model, "best_model_artifact")
                    print(f"✓ Model artifact logged to MLflow")
                except:
                    print(f"⚠ Note: Could not log best model artifact to MLflow registry")
        except Exception as e:
            print(f"⚠ Warning: Could not complete MLflow registration: {e}")
        
        # Save comparison results to HDFS
        try:
            print(f"📊 Saving comparison report...")
            results_path = "hdfs://namenode:9000/user/bda_project/reports/model_comparison/"
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            
            comparison_data = {
                "timestamp": timestamp,
                "best_model": best_model_name,
                "best_f1": best_metric,
                "all_models": all_results
            }
            
            result_json = json.dumps(comparison_data, indent=2)
            spark.createDataFrame([(result_json,)], ["comparison"]) \
                .coalesce(1) \
                .write.mode("overwrite").text(f"{results_path}{timestamp}/")
            
            # Also save latest
            spark.createDataFrame([(result_json,)], ["comparison"]) \
                .coalesce(1) \
                .write.mode("overwrite").text(f"{results_path}latest/")
            
            print(f"✓ Comparison report saved to {results_path}")
        except Exception as e:
            print(f"⚠ Warning: Could not save comparison report: {e}")
    
    print("\n" + "="*80)
    print("✅ MODEL TRAINING COMPLETE")
    print("="*80)

    # Keep Spark UI alive for 2 minutes to allow screenshots of DAG at http://localhost:4040
    import time
    print("\n⏸  Spark UI is live at http://localhost:4040")
    print("   Take your screenshots now! Closing in 120 seconds...")
    for remaining in range(120, 0, -10):
        print(f"   Closing in {remaining} seconds...")
        time.sleep(10)
    print("   Shutting down Spark session now.")

    spark.stop()
    sys.exit(0)

if __name__ == "__main__":
    train_models()
