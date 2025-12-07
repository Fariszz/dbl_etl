# =====================================================================================
# AWS GLUE JOB - GOLD MODELING
# Silver → Gold (Star Schema)
# =====================================================================================

from awsglue.utils import getResolvedOptions
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from awsglue.context import GlueContext
from pyspark.context import SparkContext
import sys

# ----------------------------------------------------------------------
# INIT SPARK / GLUE
# ----------------------------------------------------------------------
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# ----------------------------------------------------------------------
# AMBIL PARAMETER
# ----------------------------------------------------------------------
args = getResolvedOptions(
    sys.argv,
    [
        "silver_dir",
        "gold_dir",
        "catalog_database",
        "year"
    ]
)

SILVER_DIR = args["silver_dir"]
GOLD_DIR = args["gold_dir"]
CATALOG_DB = args["catalog_database"]
YEAR_FILTER = args["year"]

# ----------------------------------------------------------------------
# LOAD SILVER TABLES
# ----------------------------------------------------------------------

dim_players_silver = spark.read.parquet(f"{SILVER_DIR}/stg_dim_players")
dim_teams_silver = spark.read.parquet(f"{SILVER_DIR}/stg_dim_teams")
dim_regions_silver = spark.read.parquet(f"{SILVER_DIR}/stg_dim_regions")
dim_seasons_silver = spark.read.parquet(f"{SILVER_DIR}/stg_dim_seasons")
bridge_membership = spark.read.parquet(f"{SILVER_DIR}/stg_bridge_membership")
fact_stats_silver = spark.read.parquet(f"{SILVER_DIR}/stg_fact_player_stats")

# Optional filter by year
if YEAR_FILTER != "all":
    fact_stats_silver = fact_stats_silver.filter(col("season_year") == int(YEAR_FILTER))
    bridge_membership = bridge_membership.filter(col("season_year") == int(YEAR_FILTER))

# =====================================================================================
# 1️⃣ DIMENSION TABLES (Gold)
# =====================================================================================

# ---------------------------------------------------------------
# DIM PLAYERS (surrogate key)
# ---------------------------------------------------------------
dim_players = (
    dim_players_silver
    .withColumn("player_sk", monotonically_increasing_id())
    .select(
        "player_sk",
        "player_id",
        "player_name",
        "slug",
        "optimized_name",
        "gender",
        "photo_url"
    )
)

# ---------------------------------------------------------------
# DIM TEAMS
# ---------------------------------------------------------------
dim_teams = (
    dim_teams_silver
    .withColumn("team_sk", monotonically_increasing_id())
    .select(
        "team_sk",
        "team_id",
        "team_name",
        "team_name_raw"
    )
)

# ---------------------------------------------------------------
# DIM REGIONS / SERIES
# ---------------------------------------------------------------
dim_regions = (
    dim_regions_silver
    .withColumn("region_sk", monotonically_increasing_id())
    .select(
        "region_sk",
        "region_code",
        "series_name"
    )
)

# ---------------------------------------------------------------
# DIM SEASONS
# ---------------------------------------------------------------
dim_seasons = (
    dim_seasons_silver
    .withColumn("season_sk", monotonically_increasing_id())
    .select(
        "season_sk",
        "season_year"
    )
)

# =====================================================================================
# 2️⃣ FACT TABLE — PLAYER STATS (Gold)
# =====================================================================================

# Join FACT with DIM tables via business keys
fact_stats = (
    fact_stats_silver
    .alias("f")
    # Join DIM PLAYERS
    .join(dim_players.alias("dp"), col("f.player_id") == col("dp.player_id"), "left")
    # Join DIM TEAMS
    .join(dim_teams.alias("dt"), col("f.team_id") == col("dt.team_id"), "left")
    # Join DIM REGIONS
    .join(dim_regions.alias("dr"), col("f.series_code") == col("dr.region_code"), "left")
    # Join DIM SEASONS
    .join(dim_seasons.alias("ds"), col("f.season_year") == col("ds.season_year"), "left")
    .select(
        # surrogate keys
        col("dp.player_sk"),
        col("dt.team_sk"),
        col("dr.region_sk"),
        col("ds.season_sk"),

        # measures
        col("f.point"),
        col("f.avgPoint"),
        col("f.assist"),
        col("f.avgAssist"),
        col("f.block"),
        col("f.avgBlock"),
        col("f.steal"),
        col("f.avgSteal"),
        col("f.rebound"),
        col("f.avgRebound"),
        col("f.threePoint"),
        col("f.avgThreePoint"),
        col("f.freeThrowPercentage"),
        col("f.freeThrowAttempts"),
        col("f.freeThrowMades"),
        col("f.totalGame"),

        # metadata
        col("f.source_file")
    )
)

# =====================================================================================
# 3️⃣ WRITE GOLD OUTPUT
# =====================================================================================

def write_gold(df, table_name):
    path = f"{GOLD_DIR}/{table_name}"
    print(f"Writing Gold Table → {path}")
    df.write.mode("overwrite").parquet(path)

write_gold(dim_players, "dim_players")
write_gold(dim_teams, "dim_teams")
write_gold(dim_regions, "dim_regions")
write_gold(dim_seasons, "dim_seasons")
write_gold(fact_stats, "fact_player_stats")

# =====================================================================================
# 4️⃣ REGISTER GOLD TABLES TO GLUE CATALOG
# =====================================================================================

def register_glue(table_name):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {CATALOG_DB}.gold_{table_name}
        USING PARQUET
        LOCATION '{GOLD_DIR}/{table_name}'
    """)
    print(f"Registered gold table → {CATALOG_DB}.gold_{table_name}")

register_glue("dim_players")
register_glue("dim_teams")
register_glue("dim_regions")
register_glue("dim_seasons")
register_glue("fact_player_stats")

print("Gold Pipeline Completed Successfully!")
