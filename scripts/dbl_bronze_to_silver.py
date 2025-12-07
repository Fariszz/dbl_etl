# =====================================================================================
# AWS GLUE JOB - SILVER TRANSFORMATION
# Bronze → Silver (Flatten + Dimensional Modeling)
# With Dynamic Parameters
# =====================================================================================

from awsglue.utils import getResolvedOptions
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from awsglue.context import GlueContext
from pyspark.context import SparkContext
import sys

# ----------------------------------------------------------------------
# INITIALIZE GLUE CONTEXT
# ----------------------------------------------------------------------
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# ----------------------------------------------------------------------
# 1️⃣ AMBIL PARAMETER DARI GLUE JOB
# ----------------------------------------------------------------------
args = getResolvedOptions(
    sys.argv,
    [
        "bronze_dir",
        "silver_dir",
        "catalog_database",
        "year"  # optional filter
    ]
)

BRONZE_DIR = args["bronze_dir"]
SILVER_DIR = args["silver_dir"]
CATALOG_DB = args["catalog_database"]
YEAR_FILTER = args["year"]

print("Bronze Directory:", BRONZE_DIR)
print("Silver Directory:", SILVER_DIR)
print("Glue Database:", CATALOG_DB)
print("Year Filter:", YEAR_FILTER)

# ----------------------------------------------------------------------
# 2️⃣ LOAD BRONZE DATA
# Bronze masih memiliki kolom 'data' berupa array pemain
# ----------------------------------------------------------------------
bronze_raw_df = spark.read.parquet(BRONZE_DIR)

if YEAR_FILTER != "all":
    bronze_raw_df = bronze_raw_df.filter(col("year") == int(YEAR_FILTER))

print("Bronze Count After Filter:", bronze_raw_df.count())
bronze_raw_df.printSchema()

# ----------------------------------------------------------------------
# 3️⃣ FLATTEN DATA (explode kolom `data`) - FIXED FOR YOUR SCHEMA
# ----------------------------------------------------------------------

bronze_df = (
    bronze_raw_df
    .withColumn("player", explode(col("data")))
    .select(
        # Metadata dari Bronze
        col("series"),
        col("gender"),
        col("year"),
        col("category"),
        col("filename"),
        col("recordsTotal"),
        col("recordsFiltered"),

        # --- PLAYER USER FIELDS ---
        col("player.user.id").alias("user_id"),
        col("player.user.name").alias("user_name"),
        col("player.user.optimizedName").alias("user_name_optimized"),
        col("player.user.slug").alias("user_slug"),

        # --- TEAM INFORMATION ---
        col("player.team.id").alias("team_id"),
        col("player.team.name").alias("team_name"),
        col("player.team.teamName").alias("team_name_raw"),

        # --- GENERAL PLAYER ATTRIBUTES ---
        col("player.position").alias("position"),
        col("player.formal_photo_path_thumbnail").alias("photo_url"),

        # --- PLAYER STATS ---
        col("player.point").alias("point"),
        col("player.avgPoint").alias("avgPoint"),
        col("player.assist").alias("assist"),
        col("player.avgAssist").alias("avgAssist"),
        col("player.block").alias("block"),
        col("player.avgBlock").alias("avgBlock"),
        col("player.steal").alias("steal"),
        col("player.avgSteal").alias("avgSteal"),
        col("player.rebound").alias("rebound"),
        col("player.avgRebound").alias("avgRebound"),
        col("player.threePoint").alias("threePoint"),
        col("player.avgThreePoint").alias("avgThreePoint"),
        col("player.freeThrowPercentage").alias("freeThrowPercentage"),
        col("player.freeThrowAttempts").alias("freeThrowAttempts"),
        col("player.freeThrowMades").alias("freeThrowMades"),
        col("player.totalGame").alias("totalGame"),

        # OPTIONAL: row index for consistency
        col("player.DT_RowIndex").alias("row_index")
    )
)


# =====================================================================================
# 4️⃣ SILVER TRANSFORMATION LOGIC
# =====================================================================================

# ---------------------------------------------------------------
# stg_dim_players
# ---------------------------------------------------------------
stg_dim_players = (
    bronze_df
    .select(
        col("user_id").alias("player_id"),
        trim(col("user_name")).alias("player_name"),
        col("user_slug").alias("slug"),
        col("user_name_optimized").alias("optimized_name"),
        col("gender").alias("gender"),
        col("photo_url")
    )
    .dropDuplicates(["player_id"])
)

# ---------------------------------------------------------------
# stg_dim_teams
# Normalisasi nama tim → 1 team_id unik
# ---------------------------------------------------------------
team_window = Window.partitionBy(trim(lower(col("team_name_raw")))).orderBy(col("team_id").asc())

stg_dim_teams = (
    bronze_df
    .select(
        col("team_id"),
        trim(col("team_name")).alias("team_name"),
        trim(col("team_name_raw")).alias("team_name_raw")
    )
    .withColumn("rn", row_number().over(team_window))
    .filter(col("rn") == 1)
    .drop("rn")
)

# ---------------------------------------------------------------
# stg_dim_regions
# ---------------------------------------------------------------
stg_dim_regions = (
    bronze_df
    .select(
        col("series").alias("series_name"),
        col("series").alias("region_code")  # bisa dipecah lebih detail nanti
    )
    .dropDuplicates(["region_code"])
)

# ---------------------------------------------------------------
# stg_dim_seasons
# ---------------------------------------------------------------
stg_dim_seasons = (
    bronze_df
    .select(col("year").alias("season_year"))
    .dropDuplicates(["season_year"])
)

# ---------------------------------------------------------------
# stg_bridge_membership
# Player → Team → Season
# ---------------------------------------------------------------
b = bronze_df.alias("b")
t = stg_dim_teams.alias("t")

stg_bridge_membership = (
    b.join(
        t,
        trim(lower(col("b.team_name_raw"))) == trim(lower(col("t.team_name_raw"))),
        how="left"
    )
    .select(
        col("b.user_id").alias("player_id"),
        col("t.team_id"),
        col("b.year").alias("season_year"),
        col("b.position")
    )
    .dropDuplicates(["player_id", "team_id", "season_year"])
)

# ---------------------------------------------------------------
# stg_fact_player_stats
# ---------------------------------------------------------------
stg_fact_player_stats = (
    b.join(
        t,
        trim(lower(col("b.team_name_raw"))) == trim(lower(col("t.team_name_raw"))),
        how="left"
    )
    .select(
        col("b.user_id").alias("player_id"),
        col("t.team_id"),
        col("b.series").alias("series_code"),
        col("b.year").alias("season_year"),

        # Stats
        col("b.point"),
        col("b.avgPoint"),
        col("b.assist"),
        col("b.avgAssist"),
        col("b.block"),
        col("b.avgBlock"),
        col("b.steal"),
        col("b.avgSteal"),
        col("b.rebound"),
        col("b.avgRebound"),
        col("b.threePoint"),
        col("b.avgThreePoint"),
        col("b.freeThrowPercentage"),
        col("b.freeThrowAttempts"),
        col("b.freeThrowMades"),
        col("b.totalGame"),

        # Metadata
        col("b.filename").alias("source_file")
    )
)

# =====================================================================================
# 5️⃣ WRITE OUTPUT TO SILVER DIRECTORY
# =====================================================================================

def write_silver(df, table_name):
    path = f"{SILVER_DIR}/{table_name}"
    print(f"Writing Silver Table → {path}")
    df.write.mode("overwrite").parquet(path)

write_silver(stg_dim_players, "stg_dim_players")
write_silver(stg_dim_teams, "stg_dim_teams")
write_silver(stg_dim_regions, "stg_dim_regions")
write_silver(stg_dim_seasons, "stg_dim_seasons")
write_silver(stg_bridge_membership, "stg_bridge_membership")
write_silver(stg_fact_player_stats, "stg_fact_player_stats")

# =====================================================================================
# 6️⃣ OPTIONAL → REGISTER IN GLUE DATA CATALOG
# =====================================================================================

def register_glue(table_name):
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CATALOG_DB}.silver_{table_name}
    USING PARQUET
    LOCATION '{SILVER_DIR}/{table_name}'
    """)
    print(f"Registered Glue Catalog Table → silver_{table_name}")

register_glue("stg_dim_players")
register_glue("stg_dim_teams")
register_glue("stg_dim_regions")
register_glue("stg_dim_seasons")
register_glue("stg_bridge_membership")
register_glue("stg_fact_player_stats")

print("Silver Pipeline Completed Successfully!")