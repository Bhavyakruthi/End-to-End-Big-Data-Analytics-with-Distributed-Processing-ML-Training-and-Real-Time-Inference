"""
Data Visualization Generator using Spark SQL
Generates aggregated visualization data for UI consumption
Per master spec: UI must NOT process big data directly
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, isnan, isnull, corr, mean, stddev
import json
from datetime import datetime
import sys

def generate_visualization_data():
    """
    Generate visualization data using Spark SQL aggregations
    Saves results to HDFS for UI consumption
    """
    spark = SparkSession.builder \
        .appName("VisualizationDataGenerator") \
        .getOrCreate()
    
    print("="*80)
    print("GENERATING VISUALIZATION DATA (Spark SQL)")
    print("="*80)
    
    # Paths
    raw_path = "hdfs://namenode:9000/user/bda_project/data/raw/csv/"
    preprocessed_path = "hdfs://namenode:9000/user/bda_project/data/preprocessed/"
    output_base = "hdfs://namenode:9000/user/bda_project/reports/visualization/"
    
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    
    viz_results = {
        "timestamp": timestamp,
        "raw_data": {},
        "preprocessed_data": {}
    }
    
    # ========================================================================
    # RAW DATA VISUALIZATIONS
    # ========================================================================
    print("\n📊 Analyzing RAW data...")
    
    try:
        raw_df = spark.read.parquet(raw_path)
        raw_df.createOrReplaceTempView("raw_data")
        
        # 1. Missing Values Analysis
        print("  • Computing missing values...")
        missing_values = {}
        for column in raw_df.columns:
            if column not in ['filename', 'data', 'features']:
                null_count = spark.sql(f"""
                    SELECT COUNT(*) as count
                    FROM raw_data
                    WHERE {column} IS NULL OR {column} = '' OR ISNAN({column})
                """).collect()[0]["count"]
                
                total_count = raw_df.count()
                missing_values[column] = {
                    "count": int(null_count),
                    "percentage": round(null_count / total_count * 100, 2) if total_count > 0 else 0
                }
        
        viz_results["raw_data"]["missing_values"] = missing_values
        
        # 2. Feature Distributions (Histograms)
        print("  • Computing feature distributions...")
        numeric_cols = [field.name for field in raw_df.schema.fields 
                       if str(field.dataType) in ['DoubleType', 'IntegerType', 'FloatType', 'LongType']
                       and field.name != 'features']
        
        distributions = {}
        for col_name in numeric_cols[:10]:  # Limit to 10 features
            # Get min/max for binning
            stats = spark.sql(f"""
                SELECT MIN({col_name}) as min_val, MAX({col_name}) as max_val
                FROM raw_data
                WHERE {col_name} IS NOT NULL
            """).collect()[0]
            
            if stats["min_val"] is not None and stats["max_val"] is not None:
                min_val = float(stats["min_val"])
                max_val = float(stats["max_val"])
                
                # Create 10 bins
                bins = []
                bin_width = (max_val - min_val) / 10 if max_val != min_val else 1
                
                for i in range(10):
                    bin_start = min_val + i * bin_width
                    bin_end = bin_start + bin_width
                    
                    count = spark.sql(f"""
                        SELECT COUNT(*) as count
                        FROM raw_data
                        WHERE {col_name} >= {bin_start} AND {col_name} < {bin_end}
                    """).collect()[0]["count"]
                    
                    bins.append({
                        "range": f"{bin_start:.2f}-{bin_end:.2f}",
                        "count": int(count)
                    })
                
                distributions[col_name] = bins
        
        viz_results["raw_data"]["distributions"] = distributions
        
        # 3. Label Distribution
        print("  • Computing label distribution...")
        if 'label' in raw_df.columns:
            label_dist = spark.sql("""
                SELECT label, COUNT(*) as count
                FROM raw_data
                GROUP BY label
                ORDER BY label
            """).collect()
            
            viz_results["raw_data"]["label_distribution"] = {
                str(row["label"]): int(row["count"]) 
                for row in label_dist
            }
        
        print("  ✓ Raw data analysis complete")
        
    except Exception as e:
        print(f"  ⚠ Warning: Could not analyze raw data: {e}")
        viz_results["raw_data"]["error"] = str(e)
    
    # ========================================================================
    # PREPROCESSED DATA VISUALIZATIONS
    # ========================================================================
    print("\n📊 Analyzing PREPROCESSED data...")
    
    try:
        preprocessed_df = spark.read.parquet(preprocessed_path)
        preprocessed_df.createOrReplaceTempView("preprocessed_data")
        
        # 1. Feature Completeness
        print("  • Computing feature completeness...")
        if 'features' in preprocessed_df.columns:
            null_features = spark.sql("""
                SELECT COUNT(*) as count
                FROM preprocessed_data
                WHERE features IS NULL
            """).collect()[0]["count"]
            
            total = preprocessed_df.count()
            
            viz_results["preprocessed_data"]["feature_completeness"] = {
                "valid": int(total - null_features),
                "null": int(null_features),
                "percentage": round((total - null_features) / total * 100, 2) if total > 0 else 0
            }
        
        # 2. Preprocessed Label Distribution
        print("  • Computing preprocessed label distribution...")
        if 'label' in preprocessed_df.columns:
            label_dist = spark.sql("""
                SELECT label, COUNT(*) as count
                FROM preprocessed_data
                GROUP BY label
                ORDER BY label
            """).collect()
            
            viz_results["preprocessed_data"]["label_distribution"] = {
                str(row["label"]): int(row["count"])
                for row in label_dist
            }
        
        # 3. Statistical Comparison
        print("  • Computing statistical summaries...")
        numeric_cols_preprocessed = [field.name for field in preprocessed_df.schema.fields 
                                     if str(field.dataType) in ['DoubleType', 'IntegerType', 'FloatType', 'LongType']
                                     and field.name not in ['features', 'label']]
        
        stats_comparison = {}
        for col_name in numeric_cols_preprocessed[:10]:
            stats = spark.sql(f"""
                SELECT 
                    MIN({col_name}) as min_val,
                    MAX({col_name}) as max_val,
                    AVG({col_name}) as mean_val,
                    STDDEV({col_name}) as stddev_val
                FROM preprocessed_data
                WHERE {col_name} IS NOT NULL
            """).collect()[0]
            
            stats_comparison[col_name] = {
                "min": float(stats["min_val"]) if stats["min_val"] is not None else None,
                "max": float(stats["max_val"]) if stats["max_val"] is not None else None,
                "mean": float(stats["mean_val"]) if stats["mean_val"] is not None else None,
                "stddev": float(stats["stddev_val"]) if stats["stddev_val"] is not None else None
            }
        
        viz_results["preprocessed_data"]["statistics"] = stats_comparison
        
        print("  ✓ Preprocessed data analysis complete")
        
    except Exception as e:
        print(f"  ⚠ Warning: Could not analyze preprocessed data: {e}")
        viz_results["preprocessed_data"]["error"] = str(e)
    
    # ========================================================================
    # Save Results to HDFS
    # ========================================================================
    print("\n💾 Saving visualization data to HDFS...")
    
    try:
        output_json = json.dumps(viz_results, indent=2)
        
        # Save to timestamped folder
        timestamped_path = f"{output_base}{timestamp}/"
        spark.createDataFrame([(output_json,)], ["viz_data"]) \
            .coalesce(1) \
            .write.mode("overwrite").text(timestamped_path)
        
        print(f"  ✓ Saved to: {timestamped_path}")
        
        # Save latest copy
        latest_path = f"{output_base}latest/"
        spark.createDataFrame([(output_json,)], ["viz_data"]) \
            .coalesce(1) \
            .write.mode("overwrite").text(latest_path)
        
        print(f"  ✓ Latest copy: {latest_path}")
        
    except Exception as e:
        print(f"  ⚠ Warning: Could not save to HDFS: {e}")
    
    print("\n" + "="*80)
    print("✅ VISUALIZATION DATA GENERATION COMPLETE")
    print("="*80)
    
    spark.stop()

if __name__ == "__main__":
    generate_visualization_data()
