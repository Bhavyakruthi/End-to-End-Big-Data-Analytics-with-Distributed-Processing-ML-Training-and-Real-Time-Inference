"""
Prediction Service - Batch and Single Predictions
Loads best model from HDFS and makes predictions
"""
from pyspark.sql import SparkSession
from pyspark.ml.classification import LogisticRegressionModel, RandomForestClassificationModel, GBTClassificationModel
from pyspark.ml import PipelineModel
from pyspark.sql.types import StructType, StructField, DoubleType
import json
import sys

class PredictionService:
    """Service for making predictions using trained models"""
    
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("PredictionService") \
            .getOrCreate()
        
        self.model = None
        self.preprocessing_pipeline = None
        
    def load_model(self, model_path="hdfs://namenode:9000/user/bda_project/models/best_model"):
        """Load the best trained model from HDFS"""
        try:
            print(f"📥 Loading model from {model_path}...")
            
            # Try to load as different model types
            try:
                self.model = LogisticRegressionModel.load(model_path)
                print("✓ Loaded Logistic Regression model")
            except:
                try:
                    self.model = RandomForestClassificationModel.load(model_path)
                    print("✓ Loaded Random Forest model")
                except:
                    self.model = GBTClassificationModel.load(model_path)
                    print("✓ Loaded Gradient Boosted Trees model")
            
            return True
            
        except Exception as e:
            print(f"✗ Error loading model: {e}")
            return False
    
    def load_preprocessing_pipeline(self, pipeline_path="hdfs://namenode:9000/user/bda_project/models/preprocessing_pipeline"):
        """Load the preprocessing pipeline from HDFS"""
        try:
            print(f"📥 Loading preprocessing pipeline from {pipeline_path}...")
            self.preprocessing_pipeline = PipelineModel.load(pipeline_path)
            print("✓ Preprocessing pipeline loaded")
            return True
        except Exception as e:
            print(f"⚠ Warning: Could not load preprocessing pipeline: {e}")
            print("  Proceeding without preprocessing (expecting preprocessed input)")
            return False
    
    def predict_single(self, features_dict):
        """
        Make a single prediction
        
        Args:
            features_dict: Dictionary of feature values
            
        Returns:
            Prediction result
        """
        if not self.model:
            raise ValueError("Model not loaded. Call load_model() first.")
        
        # Convert dict to DataFrame
        # Create schema dynamically from features_dict
        fields = [StructField(k, DoubleType(), True) for k in features_dict.keys()]
        schema = StructType(fields)
        
        # Create DataFrame with single row
        df = self.spark.createDataFrame([tuple(features_dict.values())], schema)
        
        # Apply preprocessing if available
        if self.preprocessing_pipeline:
            df = self.preprocessing_pipeline.transform(df)
        
        # Make prediction
        prediction_df = self.model.transform(df)
        
        # Extract prediction
        result = prediction_df.select("prediction").collect()[0]
        prediction = int(result["prediction"])
        
        # Try to get probability if available
        try:
            prob_result = prediction_df.select("probability").collect()[0]
            probability = prob_result["probability"].toArray().tolist()
        except:
            probability = None
        
        return {
            "prediction": prediction,
            "probability": probability,
            "features": features_dict
        }
    
    def predict_batch(self, features_list):
        """
        Make batch predictions
        
        Args:
            features_list: List of feature dictionaries
            
        Returns:
            List of prediction results
        """
        if not self.model:
            raise ValueError("Model not loaded. Call load_model() first.")
        
        if not features_list:
            return []
        
        # Convert list of dicts to DataFrame
        df = self.spark.createDataFrame(features_list)
        
        # Apply preprocessing if available
        if self.preprocessing_pipeline:
            df = self.preprocessing_pipeline.transform(df)
        
        # Make predictions
        prediction_df = self.model.transform(df)
        
        # Extract predictions
        results = []
        for row in prediction_df.select("prediction", "probability").collect():
            try:
                prob = row["probability"].toArray().tolist()
            except:
                prob = None
            
            results.append({
                "prediction": int(row["prediction"]),
                "probability": prob
            })
        
        return results
    
    def predict_from_hdfs(self, input_path, output_path):
        """
        Make predictions on data in HDFS and save results
        
        Args:
            input_path: HDFS path to input data
            output_path: HDFS path to save predictions
        """
        if not self.model:
            raise ValueError("Model not loaded. Call load_model() first.")
        
        print(f"\n📂 Reading data from {input_path}...")
        df = self.spark.read.parquet(input_path)
        
        # Apply preprocessing if available
        if self.preprocessing_pipeline:
            print("🔄 Applying preprocessing pipeline...")
            df = self.preprocessing_pipeline.transform(df)
        
        # Make predictions
        print("🎯 Making predictions...")
        prediction_df = self.model.transform(df)
        
        # Save results
        print(f"💾 Saving predictions to {output_path}...")
        prediction_df.select("prediction", "probability").write \
            .mode("overwrite") \
            .parquet(output_path)
        
        print("✓ Batch prediction complete")
        
        # Return count
        count = prediction_df.count()
        return {
            "total_predictions": count,
            "output_path": output_path
        }
    
    def close(self):
        """Close Spark session"""
        if self.spark:
            self.spark.stop()


def main():
    """Example usage"""
    service = PredictionService()
    
    # Load model
    if not service.load_model():
        print("Failed to load model")
        sys.exit(1)
    
    # Load preprocessing pipeline (optional)
    service.load_preprocessing_pipeline()
    
    # Example single prediction
    print("\n" + "="*80)
    print("SINGLE PREDICTION TEST")
    print("="*80)
    
    features = {
        "feature1": 5.1,
        "feature2": 3.5,
        "feature3": 1.4,
        "feature4": 0.2
    }
    
    try:
        result = service.predict_single(features)
        print(f"\n✅ Prediction: {result['prediction']}")
        if result['probability']:
            print(f"   Probability: {result['probability']}")
    except Exception as e:
        print(f"❌ Error: {e}")
    
    # Example batch prediction
    print("\n" + "="*80)
    print("BATCH PREDICTION TEST")
    print("="*80)
    
    batch_features = [
        {"feature1": 5.1, "feature2": 3.5, "feature3": 1.4, "feature4": 0.2},
        {"feature1": 4.9, "feature2": 3.0, "feature3": 1.4, "feature4": 0.2},
        {"feature1": 6.2, "feature2": 3.4, "feature3": 5.4, "feature4": 2.3}
    ]
    
    try:
        results = service.predict_batch(batch_features)
        print(f"\n✅ Made {len(results)} predictions")
        for i, r in enumerate(results):
            print(f"   {i+1}. Prediction: {r['prediction']}")
    except Exception as e:
        print(f"❌ Error: {e}")
    
    service.close()


if __name__ == "__main__":
    main()
