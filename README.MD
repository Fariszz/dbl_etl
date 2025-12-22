# DBL Data Lake ETL Pipeline

A comprehensive data engineering solution for the **DBL** basketball statistics data lake. This project implements a modern medallion architecture (Raw → Bronze → Silver → Gold) using AWS services (S3, Glue, Iceberg, Athena).

## 📖 Related Article

This project is documented in detail in the following Medium article:

👉 [How I Learned Data Engineering on AWS by Scraping Basketball Data from DBL](https://medium.com/@ziraflyo/how-i-learned-data-engineering-on-aws-by-scraping-basketball-data-from-dbl-6e944852c527)


## 🏗️ Architecture Overview

This project follows the **Medallion/Delta Lake pattern** with four distinct data layers:

```
RAW → BRONZE → SILVER → GOLD
```

| Layer | Purpose | Format | Processing |
|-------|---------|--------|-----------|
| **RAW** | Source JSON files from DBL API | JSON | No transformation |
| **BRONZE** | Lightly processed, partitioned data | Parquet | Schema enforcement, basic validation |
| **SILVER** | Cleaned, flattened, dimensional modeling | Parquet | Deduplication, flattening, standardization |
| **GOLD** | Business-ready tables (Star Schema) | Parquet | Aggregation, facts, dimensions |

## 📁 Project Structure

```
dbl_data_engineer/
├── README.md                          # This file
├── setup-code.yml                     # AWS CloudFormation template
├── scripts/
│   ├── dbl_raw_to_bronze.py          # RAW → BRONZE ETL job
│   ├── dbl_bronze_to_silver.py       # BRONZE → SILVER ETL job
│   └── dbl_silver_to_gold.py         # SILVER → GOLD ETL job
```


## 📊 Data Transformation Pipeline

### 1. RAW → BRONZE (`dbl_raw_to_bronze.py`)

**Input:** JSON files from DBL API  
**Output:** Partitioned Parquet files

**Transformations:**
- Reads raw JSON from S3
- Extracts metadata from file paths:
  - `year`: From directory structure (e.g., `/2024/`)
  - `series`: Championship series identifier
  - `category`: Competition category
  - `gender`: Boys or girls division
- Partitions data by `year`, `series`, `category`, `gender`
- Writes to Bronze layer as Parquet

**Key Features:**
```python
- File pattern: s3://bucket/raw/dbl_stats_regex/{year}/{series}/series_{category}_{gender}.json
- Partitioning: Improves query performance
- Format: Parquet for compression & performance
```

### 2. BRONZE → SILVER (`dbl_bronze_to_silver.py`)

**Input:** Bronze Parquet files  
**Output:** Normalized Silver tables

**Transformations:**
- Flattens nested JSON structures
- Creates dimensional tables:
  - `stg_dim_players`: Player information
  - `stg_dim_teams`: Team information
  - `stg_dim_regions`: Regional data
  - `stg_dim_seasons`: Season/year information
  - `stg_bridge_membership`: Player-team relationships
- Creates fact table:
  - `stg_fact_player_stats`: Player statistics

**Key Features:**
```python
- Deduplication: Removes duplicates
- Data validation: Schema enforcement
- Parameterized: Supports year filtering (--year parameter)
- Iceberg format ready: Compatible with Apache Iceberg
```

### 3. SILVER → GOLD (`dbl_silver_to_gold.py`)

**Input:** Silver dimensional tables  
**Output:** Star schema analytics tables

**Transformations:**
- Creates Star Schema with:
  - **Fact Table**: `fact_player_stats` (aggregated metrics)
  - **Dimension Tables**: `dim_players`, `dim_teams`, `dim_regions`, `dim_seasons`
  - **Bridge Table**: `bridge_membership` (many-to-many relationships)

**Key Features:**
```python
- Star Schema: Optimized for analytics queries
- Surrogate keys: Integer IDs for performance
- Slowly Changing Dimensions (SCD): Handles updates
- Parameterized: Year filtering support
```

## 🔧 AWS Glue Jobs

All jobs are configured via CloudFormation with the following specs:

| Property | Value |
|----------|-------|
| **Glue Version** | 4.0 |
| **Workers** | 2x G.1X (default) |
| **Python Version** | 3 |
| **Engine** | PySpark |

### Job Parameters

Each job accepts custom parameters:

```bash
--source_bucket        # S3 bucket name
--raw_prefix           # RAW layer path (default: raw/)
--bronze_prefix        # BRONZE layer path (default: bronze/)
--silver_dir           # SILVER layer path
--gold_dir             # GOLD layer path
--year                 # Year filter (all for no filter)
--catalog_database     # Glue Catalog database name
```

## 📈 Performance Optimizations

1. **Partitioning:** Data partitioned by `year`, `series`, `category`, `gender`
2. **Compression:** Parquet format with snappy compression
3. **Parallel Processing:** AWS Glue handles distributed computing
4. **Iceberg Support:** Ready for time-travel queries and ACID operations

## 📓 Querying with Athena

Once data is in Gold layer, query with Athena:

```sql
-- Enable Iceberg table format
SELECT 
    player_name,
    team_name,
    SUM(points) as total_points,
    AVG(field_goal_percentage) as avg_fg_pct
FROM gold.fact_player_stats fst
JOIN gold.dim_players dp ON fst.player_id = dp.player_id
JOIN gold.dim_teams dt ON fst.team_id = dt.team_id
WHERE year >= 2023
GROUP BY player_name, team_name
ORDER BY total_points DESC;
```

## 🛡️ Security Features

- **S3 Encryption:** AES256 server-side encryption enabled
- **Public Access Block:** All public access denied
- **IAM Role:** Least privilege Glue role
- **Secure Transport:** SSL/TLS enforced
- **CloudWatch Logs:** Job execution logging

## 📊 S3 Data Lake Structure

```
s3://my-dbl-bucket-name/
├── raw/                          # Raw JSON files
│   └── dbl_stats_regex/{year}/{series}/
├── bronze/                       # Partitioned Parquet
│   └── dbl_stats_regex/
├── silver/                       # Dimensional tables
│   ├── stg_dim_players/
│   ├── stg_dim_teams/
│   ├── stg_dim_regions/
│   ├── stg_dim_seasons/
│   ├── stg_bridge_membership/
│   └── stg_fact_player_stats/
├── gold/                         # Analytics-ready tables
│   ├── dim_players/
│   ├── dim_teams/
│   ├── dim_regions/
│   ├── dim_seasons/
│   ├── bridge_membership/
│   └── fact_player_stats/
├── scripts/                      # ETL Python scripts
├── spark-logs/                   # Spark UI logs
├── temp/                         # Temporary data
└── athena-results/               # Athena query results
```

## 🔄 Execution Flow

```
1. Upload Raw JSON Files
   ↓
2. Trigger Raw → Bronze Job
   ↓
3. Monitor & Review Bronze Data
   ↓
4. Trigger Bronze → Silver Job
   ↓
5. Perform Data Quality Checks
   ↓
6. Trigger Silver → Gold Job
   ↓
7. Query Gold Layer with Athena
```

## 📝 Configuration

Edit `setup-code.yml` to customize:

- **S3 Bucket Name:** Change the `DataLakeBucketName` parameter
- **Workers:** Adjust `NumberOfWorkers` and `WorkerType` for Glue jobs
- **Database Names:** Modify Glue database names
- **S3 Paths:** Update location URIs as needed
- **Athena Workgroup:** Configure query result location

## 🐛 Troubleshooting

### Common Issues

1. **Permission Denied on S3:**
   - Verify IAM role has S3 permissions
   - Check bucket policy

2. **Glue Job Fails:**
   - Check CloudWatch Logs: `/aws-glue/jobs/{job-name}`
   - Review Spark UI logs in S3

3. **Athena Query Timeout:**
   - Increase Glue worker count
   - Check for missing partitions
   - Verify table statistics are up-to-date

4. **Schema Mismatch:**
   - Validate source JSON structure
   - Check Bronze partitioning alignment

## 📚 Resources

- [AWS Glue Documentation](https://docs.aws.amazon.com/glue/)
- [PySpark SQL Documentation](https://spark.apache.org/docs/latest/sql-programming-guide.html)
- [Apache Iceberg Guide](https://iceberg.apache.org/)
- [AWS Athena Documentation](https://docs.aws.amazon.com/athena/)
- [Medallion Architecture](https://www.databricks.com/blog/2019/08/09/delta-lake-table-utility-analysis.html)

## 👤 Author

**Muhammad Faris Hadi Mulyo**  
Data Engineer  
GitHub: [@Fariszz](https://github.com/Fariszz)

---
