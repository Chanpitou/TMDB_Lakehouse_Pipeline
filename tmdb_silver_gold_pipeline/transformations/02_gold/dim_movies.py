from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Creating a streaming table to prepare for AUTO CDC + SCD Type 2
dp.create_streaming_table(
    name="tmdb_lakehouse.gold.dim_movies",
    comment="Movie descriptive information with full history (SCD Type 2)"
)

# Apply AUTO CDC with SCD Type 2 from silver_movies to dim_movies
dp.create_auto_cdc_flow(
    target="tmdb_lakehouse.gold.dim_movies",
    source="tmdb_lakehouse.silver.silver_movies",
    keys=["movie_id"],
    sequence_by="_ingested_at",
    track_history_except_column_list=["_ingested_at"],
    stored_as_scd_type=2,
)