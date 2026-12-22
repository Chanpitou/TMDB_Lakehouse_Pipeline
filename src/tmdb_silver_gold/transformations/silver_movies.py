from pyspark import pipelines as dp
from pyspark.sql.functions import *
# from pyspark.sql.types import *

@dp.temporary_view(name="movies_clean")
@dp.expect_or_drop("valid_movie_id", "movie_id IS NOT NULL")
def silver_movies():
    return (
        spark.readStream.table("tmdb_lakehouse.bronze.tmdb_raw")
            .select(
                col("id").try_cast("BIGINT").alias("movie_id"),
                trim(col("title")).alias("title"),
                col("release_date").try_cast("DATE").alias("release_date"),
                coalesce(col("runtime").try_cast("INT"), lit(0)).alias("runtime"),
                col("original_language"),
                col("status"),
                col("_ingested_at"),
            )
    )

dp.create_streaming_table("silver_movies")

dp.create_auto_cdc_flow(
    target="silver_movies",
    source="movies_clean",
    keys=["movie_id"],
    sequence_by="_ingested_at",
    stored_as_scd_type=2,
    track_history_except_column_list=["_ingested_at"]
)