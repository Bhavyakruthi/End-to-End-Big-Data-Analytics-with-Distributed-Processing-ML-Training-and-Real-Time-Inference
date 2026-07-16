# Validation Configuration Guide

## Overview
The validation system uses `validation_config.json` to control thresholds, quarantine behavior, and reporting options. This makes the validation flexible and production-ready without code changes.

---

## Configuration File: `validation_config.json`

### Location
```
spark/validation/validation_config.json
```

### Structure

#### 1. Thresholds
Controls when validation checks fail or warn:


```json
"thresholds": {
  "max_null_percentage_per_column": 50,
  "max_feature_null_percentage": 10,
  "min_dataset_rows": 1,
  "max_outlier_std_multiplier": 3
}
```

**Parameters:**
- `max_null_percentage_per_column`: Columns with more than this % of nulls trigger a WARNING
- `max_feature_null_percentage`: If more than this % of feature vectors are null, validation FAILS
- `min_dataset_rows`: Minimum number of rows required (fails if less)
- `max_outlier_std_multiplier`: Number of standard deviations for outlier detection (future use)

**Example Adjustments:**
```json
// Stricter validation
"max_null_percentage_per_column": 20,  // Warn at 20% instead of 50%
"max_feature_null_percentage": 5,      // Fail at 5% instead of 10%

// More lenient validation
"max_null_percentage_per_column": 75,  // Warn at 75%
"min_dataset_rows": 100                // Require at least 100 rows
```

---

#### 2. Quarantine Settings
Controls row-level rejection behavior:

```json
"quarantine": {
  "enabled": true,
  "path": "hdfs://namenode:9000/user/bda_project/data/quarantine/",
  "reasons": {
    "null_features": "Feature vector is null or invalid",
    "missing_values": "Too many missing values in row",
    "outlier": "Statistical outlier detected"
  }
}
```

**Parameters:**
- `enabled`: Set to `false` to disable quarantine (rows won't be moved)
- `path`: HDFS path where rejected rows are stored
- `reasons`: Documentation for rejection codes

**How Quarantine Works:**
1. During validation, bad rows are identified (e.g., null feature vectors)
2. Rows are written to: `{path}{timestamp}/{reason}/`
3. Example: `hdfs://.../quarantine/20260102_123000/null_features/`
4. Original data remains unchanged
5. Rejected rows can be reviewed later

---

#### 3. Reporting Settings
Controls how validation reports are saved:

```json
"reporting": {
  "use_timestamped_folders": true,
  "keep_latest_copy": true,
  "base_path": "hdfs://namenode:9000/user/bda_project/reports/validation/"
}
```

**Parameters:**
- `use_timestamped_folders`: Create versioned reports (e.g., `validation/20260102_123000/`)
- `keep_latest_copy`: Also save to `validation/latest/` (overwrites previous)
- `base_path`: Root path for all validation reports

**Report Locations:**
```
# With timestamped_folders = true, keep_latest_copy = true
/reports/validation/
  ├── 20260102_120000/     # First run
  ├── 20260102_130000/     # Second run
  ├── 20260102_140000/     # Third run
  └── latest/              # Always points to most recent
```

**Use Cases:**
- **Audit Trail**: Keep timestamped folders to track data quality over time
- **Latest Only**: Set `use_timestamped_folders: false` to save only the latest report
- **Both**: Default configuration keeps history and quick access to latest

---

## Modifying Configuration

### To Change Thresholds:

1. Edit `spark/validation/validation_config.json`
2. No code changes needed
3. Next validation run will use new thresholds

**Example: Make validation stricter**
```json
{
  "validation_config": {
    "thresholds": {
      "max_null_percentage_per_column": 25,     // Changed from 50
      "max_feature_null_percentage": 5,         // Changed from 10
      "min_dataset_rows": 100                   // Changed from 1
    }
  }
}
```

### To Disable Quarantine:

```json
{
  "validation_config": {
    "quarantine": {
      "enabled": false,  // Changed from true
      "path": "hdfs://namenode:9000/user/bda_project/data/quarantine/"
    }
  }
}
```

### To Change Report Retention:

```json
{
  "validation_config": {
    "reporting": {
      "use_timestamped_folders": false,  // Don't keep history
      "keep_latest_copy": true,          // Only keep latest
      "base_path": "hdfs://namenode:9000/user/bda_project/reports/validation/"
    }
  }
}
```

---

## Validation Report Format

### JSON Structure

The validation report is saved as JSON with this structure:

```json
{
  "timestamp": "2026-01-02T12:30:00",
  "data_path": "hdfs://namenode:9000/user/bda_project/data/preprocessed/",
  "validation_status": "PASS",
  "config_applied": {
    "max_null_percentage_per_column": 50,
    "max_feature_null_percentage": 10,
    "min_dataset_rows": 1
  },
  "checks": {
    "schema": { "status": "PASS", ... },
    "completeness": { "status": "PASS", ... },
    "null_analysis": { "status": "PASS", ... },
    "feature_vectors": { "status": "PASS", ... },
    "statistics": { "status": "PASS", ... },
    "distribution": { "status": "PASS", ... }
  },
  "quarantine": {
    "enabled": true,
    "total_rejected": 5,
    "rejection_reasons": {
      "null_features": 5
    }
  }
}
```

### Accessing Reports

**View latest report:**
```bash
hdfs dfs -cat hdfs://namenode:9000/user/bda_project/reports/validation/latest/part-*
```

**View specific timestamp:**
```bash
hdfs dfs -cat hdfs://namenode:9000/user/bda_project/reports/validation/20260102_123000/part-*
```

**List all reports:**
```bash
hdfs dfs -ls hdfs://namenode:9000/user/bda_project/reports/validation/
```

---

## Quarantine Management

### Viewing Quarantined Rows

**List quarantine folders:**
```bash
hdfs dfs -ls hdfs://namenode:9000/user/bda_project/data/quarantine/
```

**Read quarantined data:**
```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()

# Load quarantined rows
quarantined = spark.read.parquet(
    "hdfs://namenode:9000/user/bda_project/data/quarantine/20260102_123000/null_features/"
)

quarantined.show()
# Shows original data + quarantine_reason + quarantine_timestamp
```

### Reprocessing Quarantined Data

```python
# 1. Fix the issues in the data
# 2. Remove quarantine columns
cleaned = quarantined.drop('quarantine_reason', 'quarantine_timestamp')

# 3. Reprocess through preprocessing
cleaned.write.mode('append').parquet('hdfs://.../data/raw/')
```

---

## Best Practices

### Development
```json
{
  "thresholds": {
    "max_null_percentage_per_column": 75,
    "max_feature_null_percentage": 20
  },
  "quarantine": {
    "enabled": true  // Keep to review problematic rows
  },
  "reporting": {
    "use_timestamped_folders": false,  // Save space
    "keep_latest_copy": true
  }
}
```

### Production
```json
{
  "thresholds": {
    "max_null_percentage_per_column": 30,
    "max_feature_null_percentage": 5
  },
  "quarantine": {
    "enabled": true  // Always quarantine for audit
  },
  "reporting": {
    "use_timestamped_folders": true,  // Keep audit trail
    "keep_latest_copy": true
  }
}
```

### Strict Validation
```json
{
  "thresholds": {
    "max_null_percentage_per_column": 10,
    "max_feature_null_percentage": 1,
    "min_dataset_rows": 1000
  }
}
```

---

## Monitoring

### Check Validation History

```bash
# Count how many validation runs passed
hdfs dfs -ls /user/bda_project/reports/validation/ | grep -c "^d"

# View validation trends over time
for dir in $(hdfs dfs -ls /user/bda_project/reports/validation/ | grep "^d" | awk '{print $8}'); do
  echo "=== $dir ===" 
  hdfs dfs -cat $dir/part-* | grep "validation_status"
done
```

### Monitor Quarantine Growth

```bash
# Check total quarantined rows
hdfs dfs -du -s -h /user/bda_project/data/quarantine/

# List quarantine by reason
hdfs dfs -ls /user/bda_project/data/quarantine/*/
```

---

## Summary

✅ **Config-driven**: Change thresholds without editing code  
✅ **Versioned**: Keep audit trail of all validation runs  
✅ **Quarantine**: Automatically isolate bad rows for review  
✅ **Flexible**: Enable/disable features via configuration  
✅ **Production-ready**: Comprehensive monitoring and reporting
