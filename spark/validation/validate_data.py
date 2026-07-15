from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, isnan, isnull, mean, stddev, min as spark_min, max as spark_max, lit
import json
from datetime import datetime
import sys
import os

def load_config():
    """Load validation configuration from JSON file."""
    config_path = os.path.join(os.path.dirname(__file__), "validation_config.json")
    
    try:
        with open(config_path, 'r') as f:
            config = json.load(f)
        return config['validation_config']
    except Exception as e:
        print(f"⚠ Warning: Could not load config file ({e}). Using default values.")
        # Default fallback configuration
        return {
            "thresholds": {
                "max_null_percentage_per_column": 50,
                "max_feature_null_percentage": 10,
                "min_dataset_rows": 1
            },
            "quarantine": {
                "enabled": True,
                "path": "hdfs://namenode:9000/user/bda_project/data/quarantine/"
            },
            "reporting": {
                "use_timestamped_folders": True,
                "keep_latest_copy": True,
                "base_path": "hdfs://namenode:9000/user/bda_project/reports/validation/"
            }
        }

def validate_preprocessed_data():
    """
    Validates preprocessed data using Spark SQL before model training.
    Performs comprehensive quality checks and generates a validation report.
    Enhanced with config-driven thresholds, versioning, and row-level rejection.
    """
    spark = SparkSession.builder \
        .appName("DataValidation") \
        .getOrCreate()
    
    # Load configuration
    config = load_config()
    thresholds = config.get('thresholds', {})
    quarantine_config = config.get('quarantine', {})
    reporting_config = config.get('reporting', {})
    
    print("=" * 80)
    print("DATA VALIDATION USING SPARK SQL (Enhanced)")
    print("=" * 80)
    print(f"\n📋 Configuration loaded:")
    print(f"  • Max null %: {thresholds.get('max_null_percentage_per_column', 50)}%")
    print(f"  • Max feature null %: {thresholds.get('max_feature_null_percentage', 10)}%")
    print(f"  • Quarantine enabled: {quarantine_config.get('enabled', True)}")
    print(f"  • Timestamped reports: {reporting_config.get('use_timestamped_folders', True)}")
    
    # Load Preprocessed Data
    data_path = "hdfs://namenode:9000/user/bda_project/data/preprocessed/"
    print(f"\n📂 Loading preprocessed data from: {data_path}")
    
    try:
        df = spark.read.parquet(data_path)
        print(f"✓ Data loaded successfully")
    except Exception as e:
        print(f"✗ Error loading data: {e}")
        spark.stop()
        sys.exit(1)
    
    # Register as temporary SQL table
    df.createOrReplaceTempView("preprocessed_data")
    
    # Initialize tracking for quarantine
    quarantine_rows = []
    valid_row_count = df.count()
    
    validation_results = {
        "timestamp": datetime.now().isoformat(),
        "data_path": data_path,
        "validation_status": "PASS",
        "config_applied": thresholds,
        "checks": {},
        "quarantine": {
            "enabled": quarantine_config.get('enabled', False),
            "total_rejected": 0,
            "rejection_reasons": {}
        }
    }
    
    # ============================================================================
    # CHECK 1: Schema Validation
    # ============================================================================
    print("\n" + "=" * 80)
    print("CHECK 1: SCHEMA VALIDATION")
    print("=" * 80)
    
    schema_info = []
    for field in df.schema.fields:
        schema_info.append({
            "column": field.name,
            "type": str(field.dataType),
            "nullable": field.nullable
        })
        print(f"  • {field.name}: {field.dataType} (nullable={field.nullable})")
    
    # Check for 'features' column (required for ML)
    has_features = 'features' in df.columns
    print(f"\n✓ Features column present: {has_features}")
    
    validation_results["checks"]["schema"] = {
        "status": "PASS" if has_features else "FAIL",
        "columns": schema_info,
        "has_features_column": has_features
    }
    
    if not has_features:
        validation_results["validation_status"] = "FAIL"
    
    # ============================================================================
    # CHECK 2: Row Count and Completeness
    # ============================================================================
    print("\n" + "=" * 80)
    print("CHECK 2: DATA COMPLETENESS")
    print("=" * 80)
    
    total_rows = spark.sql("SELECT COUNT(*) as count FROM preprocessed_data").collect()[0]["count"]
    print(f"  • Total rows: {total_rows:,}")
    
    min_rows = thresholds.get('min_dataset_rows', 1)
    if total_rows < min_rows:
        print(f"✗ FAIL: Dataset has {total_rows} rows (minimum: {min_rows})")
        validation_results["validation_status"] = "FAIL"
        validation_results["checks"]["completeness"] = {
            "status": "FAIL",
            "total_rows": total_rows,
            "min_required": min_rows,
            "reason": f"Dataset has fewer than {min_rows} rows"
        }
    else:
        print(f"✓ PASS: Dataset contains {total_rows:,} rows (minimum: {min_rows})")
        validation_results["checks"]["completeness"] = {
            "status": "PASS",
            "total_rows": total_rows,
            "min_required": min_rows
        }
    
    # ============================================================================
    # CHECK 3: Null Value Analysis (Config-driven)
    # ============================================================================
    print("\n" + "=" * 80)
    print("CHECK 3: NULL VALUE ANALYSIS")
    print("=" * 80)
    
    max_null_pct = thresholds.get('max_null_percentage_per_column', 50)
    print(f"  Threshold: {max_null_pct}% max null values per column\n")
    
    null_counts = {}
    for column in df.columns:
        if column != 'features':  # Skip complex vector column
            null_count_result = spark.sql(f"""
                SELECT COUNT(*) as null_count 
                FROM preprocessed_data 
                WHERE {column} IS NULL
            """).collect()[0]["null_count"]
            
            null_percentage = (null_count_result / total_rows * 100) if total_rows > 0 else 0
            null_counts[column] = {
                "count": null_count_result,
                "percentage": round(null_percentage, 2)
            }
            
            if null_percentage > 0:
                print(f"  • {column}: {null_count_result} nulls ({null_percentage:.2f}%)")
    
    # Check if any column has > threshold% nulls
    high_null_columns = [col for col, info in null_counts.items() 
                        if info["percentage"] > max_null_pct]
    
    if high_null_columns:
        print(f"\n⚠ WARNING: Columns with >{max_null_pct}% nulls: {', '.join(high_null_columns)}")
        validation_results["checks"]["null_analysis"] = {
            "status": "WARNING",
            "threshold": max_null_pct,
            "null_counts": null_counts,
            "high_null_columns": high_null_columns
        }
    else:
        print(f"\n✓ PASS: No columns with excessive null values (>{max_null_pct}%)")
        validation_results["checks"]["null_analysis"] = {
            "status": "PASS",
            "threshold": max_null_pct,
            "null_counts": null_counts
        }
    
    # ============================================================================
    # CHECK 4: Feature Vector Validation (Config-driven)
    # ============================================================================
    print("\n" + "=" * 80)
    print("CHECK 4: FEATURE VECTOR VALIDATION + ROW REJECTION")
    print("=" * 80)
    
    max_feature_null_pct = thresholds.get('max_feature_null_percentage', 10)
    print(f"  Threshold: {max_feature_null_pct}% max null feature vectors\n")
    
    if 'features' in df.columns:
        # Count null feature vectors
        null_features_result = spark.sql("""
            SELECT COUNT(*) as null_features 
            FROM preprocessed_data 
            WHERE features IS NULL
        """).collect()[0]["null_features"]
        
        null_features_pct = (null_features_result / total_rows * 100) if total_rows > 0 else 0
        
        print(f"  • Null feature vectors: {null_features_result} ({null_features_pct:.2f}%)")
        
        # Row-level rejection: Quarantine rows with null features
        if quarantine_config.get('enabled', False) and null_features_result > 0:
            print(f"\n  🚫 Quarantining {null_features_result} rows with null features...")
            
            try:
                # Get rows with null features
                bad_rows = df.filter(col('features').isNull()) \
                    .withColumn('quarantine_reason', lit('null_features')) \
                    .withColumn('quarantine_timestamp', lit(datetime.now().isoformat()))
                
                # Save to quarantine
                quarantine_path = quarantine_config.get('path', 'hdfs://namenode:9000/user/bda_project/data/quarantine/')
                timestamp_str = datetime.now().strftime('%Y%m%d_%H%M%S')
                bad_rows.write.mode('append').parquet(f"{quarantine_path}{timestamp_str}/null_features/")
                
                print(f"  ✓ Quarantined to: {quarantine_path}{timestamp_str}/null_features/")
                
                validation_results["quarantine"]["total_rejected"] += null_features_result
                validation_results["quarantine"]["rejection_reasons"]["null_features"] = null_features_result
                
                valid_row_count -= null_features_result
                
            except Exception as e:
                print(f"  ⚠ Warning: Could not quarantine rows: {e}")
        
        if null_features_pct > max_feature_null_pct:
            print(f"\n✗ FAIL: Too many null feature vectors (>{max_feature_null_pct}%)")
            validation_results["validation_status"] = "FAIL"
            validation_results["checks"]["feature_vectors"] = {
                "status": "FAIL",
                "threshold": max_feature_null_pct,
                "null_count": null_features_result,
                "null_percentage": round(null_features_pct, 2)
            }
        else:
            print(f"\n✓ PASS: Feature vectors are valid (<={max_feature_null_pct}% null)")
            validation_results["checks"]["feature_vectors"] = {
                "status": "PASS",
                "threshold": max_feature_null_pct,
                "null_count": null_features_result,
                "null_percentage": round(null_features_pct, 2)
            }
    
    # ============================================================================
    # CHECK 5: Statistical Analysis (Numeric Columns)
    # ============================================================================
    print("\n" + "=" * 80)
    print("CHECK 5: STATISTICAL ANALYSIS")
    print("=" * 80)
    
    numeric_cols = [field.name for field in df.schema.fields 
                    if str(field.dataType) in ['DoubleType', 'IntegerType', 'LongType', 'FloatType']
                    and field.name != 'features']
    
    stats = {}
    for column in numeric_cols[:10]:  # Limit to first 10 numeric columns
        stats_result = spark.sql(f"""
            SELECT 
                MIN({column}) as min_val,
                MAX({column}) as max_val,
                AVG({column}) as mean_val,
                STDDEV({column}) as stddev_val
            FROM preprocessed_data
        """).collect()[0]
        
        stats[column] = {
            "min": float(stats_result["min_val"]) if stats_result["min_val"] is not None else None,
            "max": float(stats_result["max_val"]) if stats_result["max_val"] is not None else None,
            "mean": float(stats_result["mean_val"]) if stats_result["mean_val"] is not None else None,
            "stddev": float(stats_result["stddev_val"]) if stats_result["stddev_val"] is not None else None
        }
        
        print(f"\n  {column}:")
        print(f"    Min: {stats[column]['min']}")
        print(f"    Max: {stats[column]['max']}")
        print(f"    Mean: {stats[column]['mean']}")
        print(f"    StdDev: {stats[column]['stddev']}")
    
    validation_results["checks"]["statistics"] = {
        "status": "PASS",
        "numeric_columns_analyzed": len(stats),
        "statistics": stats
    }
    
    # ============================================================================
    # CHECK 6: Data Distribution
    # ============================================================================
    print("\n" + "=" * 80)
    print("CHECK 6: DATA DISTRIBUTION")
    print("=" * 80)
    
    if 'label' in df.columns:
        distribution = spark.sql("""
            SELECT label, COUNT(*) as count
            FROM preprocessed_data
            GROUP BY label
            ORDER BY label
        """).collect()
        
        print("\n  Label Distribution:")
        label_dist = {}
        for row in distribution:
            label_dist[str(row["label"])] = row["count"]
            percentage = (row["count"] / total_rows * 100) if total_rows > 0 else 0
            print(f"    • Label {row['label']}: {row['count']:,} ({percentage:.2f}%)")
        
        validation_results["checks"]["distribution"] = {
            "status": "PASS",
            "label_distribution": label_dist
        }
    
    # ============================================================================
    # Final Validation Summary
    # ============================================================================
    print("\n" + "=" * 80)
    print("VALIDATION SUMMARY")
    print("=" * 80)
    
    passed_checks = sum(1 for check in validation_results["checks"].values() 
                       if check["status"] in ["PASS", "WARNING"])
    total_checks = len(validation_results["checks"])
    
    print(f"\n  Checks Passed: {passed_checks}/{total_checks}")
    print(f"  Overall Status: {validation_results['validation_status']}")
    print(f"  Valid Rows: {valid_row_count:,} / {total_rows:,}")
    
    if validation_results["quarantine"]["total_rejected"] > 0:
        print(f"\n  🚫 Quarantine Summary:")
        print(f"    Total Rejected: {validation_results['quarantine']['total_rejected']}")
        for reason, count in validation_results["quarantine"]["rejection_reasons"].items():
            print(f"    • {reason}: {count} rows")
    
    # ============================================================================
    # Save Validation Report with Versioning
    # ============================================================================
    base_path = reporting_config.get('base_path', 
                                     'hdfs://namenode:9000/user/bda_project/reports/validation/')
    
    timestamp_str = datetime.now().strftime('%Y%m%d_%H%M%S')
    
    try:
        report_json = json.dumps(validation_results, indent=2)
        
        # Save to timestamped folder
        if reporting_config.get('use_timestamped_folders', True):
            timestamped_path = f"{base_path}{timestamp_str}/"
            spark.createDataFrame([(report_json,)], ["report"]) \
                .coalesce(1) \
                .write.mode("overwrite").text(timestamped_path)
            print(f"\n✓ Validation report saved to: {timestamped_path}")
        
        # Also keep a 'latest' copy
        if reporting_config.get('keep_latest_copy', True):
            latest_path = f"{base_path}latest/"
            spark.createDataFrame([(report_json,)], ["report"]) \
                .coalesce(1) \
                .write.mode("overwrite").text(latest_path)
            print(f"✓ Latest copy saved to: {latest_path}")
            
    except Exception as e:
        print(f"\n⚠ Warning: Could not save report to HDFS: {e}")
    
    print("\n" + "=" * 80)
    
    # Exit with appropriate code
    if validation_results["validation_status"] == "FAIL":
        print("❌ VALIDATION FAILED - Pipeline will not proceed")
        spark.stop()
        sys.exit(1)
    else:
        print("✅ VALIDATION PASSED - Data is ready for training")
        spark.stop()
        sys.exit(0)

if __name__ == "__main__":
    validate_preprocessed_data()
