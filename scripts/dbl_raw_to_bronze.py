from pyspark.sql.functions import input_file_name, regexp_extract, col
from awsglue.context import GlueContext
from pyspark.context import SparkContext

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 1. READ RAW JSON
df = spark.read.json("s3://dblbucket-faris-porto/raw/dbl_stats_regex/*/*/*.json") \
    .withColumn("filename", input_file_name())

# 2. EXTRACT YEAR
df = df.withColumn(
    "year",
    regexp_extract(col("filename"), r"dbl_stats_regex\/(\d{4})\/", 1)
)

# 3. EXTRACT SERIES
df = df.withColumn(
    "series",
    regexp_extract(col("filename"), r"\/(\w+_series)\/", 1)
)

# 4. EXTRACT CATEGORY
df = df.withColumn(
    "category",
    regexp_extract(col("filename"), r"series_(.*)_(boys|girls)\.json", 1)
)

# 5. EXTRACT GENDER
df = df.withColumn(
    "gender",
    regexp_extract(col("filename"), r"(boys|girls)\.json", 1)
)

# 6. WRITE INTO BRONZE PARTITIONED
bronze_path = "s3://dblbucket-faris-porto/bronze/dbl_stats_regex/"

df.write \
    .mode("overwrite") \
    .partitionBy("year", "series", "category", "gender") \
    .parquet(bronze_path)

# 7. REGISTER TABLE IN GLUE CATALOG

df.write \
    .mode("overwrite") \
    .partitionBy("year", "series", "category", "gender") \
    .parquet("s3://dblbucket-faris-porto/bronze/dbl_stats_regex/")


# REGISTER TABLE TANPA PARTITION BY
spark.sql("""
CREATE TABLE IF NOT EXISTS bronze.dbl_bronze_stats
USING PARQUET
LOCATION 's3://dblbucket-faris-porto/bronze/dbl_stats_regex/'
""")

# DETECT PARTITIONS
spark.sql("MSCK REPAIR TABLE dbl_bronze_stats")
