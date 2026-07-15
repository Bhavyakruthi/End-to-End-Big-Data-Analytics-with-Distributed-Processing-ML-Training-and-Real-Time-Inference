"""
Kaggle to HDFS Direct Ingestion
Downloads dataset inside Docker container and writes directly to HDFS
NO LOCAL MACHINE STORAGE - Everything happens in Docker + HDFS
"""

from pyspark.sql import SparkSession
from kaggle.api.kaggle_api_extended import KaggleApi
import os
import sys
import zipfile
import tempfile
import shutil

def ingest_kaggle_to_hdfs(dataset_url, hdfs_output_path="hdfs://namenode:9000/user/bda_project/data/raw/csv/"):
    """
    Download Kaggle dataset inside Docker container and write directly to HDFS
    
    Args:
        dataset_url: Kaggle dataset identifier (e.g., 'yasserh/titanic-dataset')
        hdfs_output_path: HDFS path to write data
    """
    print("=" * 80)
    print("KAGGLE → HDFS DIRECT INGESTION")
    print("=" * 80)
    
    # Initialize Spark
    spark = SparkSession.builder \
        .appName("KaggleToHDFS") \
        .getOrCreate()
    
    # Initialize Kaggle API
    print("\n📡 Connecting to Kaggle API...")
    api = KaggleApi()
    api.authenticate()
    print("✓ Kaggle API authenticated")
    
    # Parse dataset URL
    if "kaggle.com/datasets/" in dataset_url:
        dataset_id = dataset_url.split("kaggle.com/datasets/")[1].strip("/")
    else:
        dataset_id = dataset_url
    
    print(f"\n\n📥 Downloading dataset: {dataset_id}")
    print(f"⚠️  Download location: INSIDE DOCKER CONTAINER (not local machine)")
    print(f"⚠️  Final storage: HDFS ONLY")
    
    # Create temporary directory INSIDE container
    container_temp_dir = tempfile.mkdtemp(prefix="kaggle_")
    print(f"\n📁 Container temp directory: {container_temp_dir}")
    
    try:
        # Download dataset to container temp directory
        print(f"\n🔄 Downloading to Docker container...")
        api.dataset_download_files(dataset_id, path=container_temp_dir, unzip=True)
        print(f"✓ Download complete")
        
        # List downloaded files
        downloaded_files = os.listdir(container_temp_dir)
        print(f"\n📄 Files in container temp:")
        for f in downloaded_files:
            file_path = os.path.join(container_temp_dir, f)
            size_mb = os.path.getsize(file_path) / (1024 * 1024)
            print(f"   - {f} ({size_mb:.2f} MB)")
        
        # Find CSV files
        csv_files = [f for f in downloaded_files if f.endswith('.csv')]
        
        if not csv_files:
            print(f"\n✗ Error: No CSV files found in dataset")
            print(f"  Files found: {downloaded_files}")
            return False
        
        print(f"\n📊 CSV files to process: {csv_files}")
        
        # Process each CSV file
        total_rows = 0
        for csv_file in csv_files:
            csv_path = os.path.join(container_temp_dir, csv_file)
            
            print(f"\n{'='*80}")
            print(f"Processing: {csv_file}")
            print(f"{'='*80}")
            
            # Read CSV with Spark
            print(f"📖 Reading CSV with Spark...")
            df = spark.read.csv(
                csv_path,
                header=True,
                inferSchema=True
            )
            
            row_count = df.count()
            total_rows += row_count
            print(f"✓ Loaded {row_count} rows")
            
            # Show schema
            print(f"\n📋 Schema:")
            df.printSchema()
            
            # Show sample
            print(f"\n📊 Sample (first 5 rows):")
            df.show(5, truncate=False)
            
            # Write to HDFS in Parquet format
            output_path = f"{hdfs_output_path}{csv_file.replace('.csv', '')}"
            print(f"\n💾 Writing to HDFS: {output_path}")
            
            df.write \
                .mode("overwrite") \
                .parquet(output_path)
            
            print(f"✓ Written to HDFS successfully")
        
        # Verify in HDFS
        print(f"\n\n{'='*80}")
        print(f"VERIFICATION")
        print(f"{'='*80}")
        
        print(f"\n📂 Data successfully written to HDFS")
        print(f"   Path: {hdfs_output_path}")
        
        # Note: hdfs command not available in this container
        # Verification already done by Spark write success
        # Users can verify via HDFS Web UI: http://localhost:9870
        
        # Cleanup container temp directory
        print(f"\n🗑️  Cleaning up container temp directory...")
        shutil.rmtree(container_temp_dir)
        print(f"✓ Deleted: {container_temp_dir}")
        
        # Final summary
        print(f"\n\n{'='*80}")
        print(f"✅ INGESTION COMPLETE")
        print(f"{'='*80}")
        print(f"\nSummary:")
        print(f"  Dataset: {dataset_id}")
        print(f"  Total rows ingested: {total_rows}")
        print(f"  Files processed: {len(csv_files)}")
        print(f"  HDFS location: {hdfs_output_path}")
        print(f"\n  ✓ Local machine: CLEAN (no files)")
        print(f"  ✓ Docker container: CLEAN (temp deleted)")
        print(f"  ✓ HDFS: Data stored permanently")
        print(f"\n{'='*80}")
        
        return True
        
    except Exception as e:
        print(f"\n✗ Error during ingestion: {e}")
        import traceback
        traceback.print_exc()
        return False
        
    finally:
        # Ensure cleanup even if error occurs
        if os.path.exists(container_temp_dir):
            shutil.rmtree(container_temp_dir)
            print(f"🗑️  Cleaned up temp directory: {container_temp_dir}")
        
        spark.stop()


if __name__ == "__main__":
    # Get dataset from command line or use default
    if len(sys.argv) > 1:
        dataset = sys.argv[1]
    else:
        dataset = "yasserh/titanic-dataset"  # Default
    
    print(f"\n{'='*80}")
    print(f"KAGGLE DATASET INGESTION TO HDFS")
    print(f"{'='*80}")
    print(f"\nDataset: {dataset}")
    print(f"Mode: Direct download in Docker → HDFS")
    print(f"Local storage: ZERO")
    print(f"\n{'='*80}\n")
    
    success = ingest_kaggle_to_hdfs(dataset)
    
    if success:
        print("\n✅ Ingestion completed successfully!")
        sys.exit(0)
    else:
        print("\n✗ Ingestion failed!")
        sys.exit(1)
