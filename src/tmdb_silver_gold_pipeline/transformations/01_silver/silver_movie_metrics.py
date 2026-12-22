from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.table(name="silver_movie_metrics")
@dp.expect_or_drop("valid_movie_id", "movie_id IS NOT NULL")
def silver_movie_metrics():
    return (
        spark.readStream.table("tmdb_lakehouse.bronze.tmdb_raw")
            .select(
                col("id").try_cast("BIGINT").alias("movie_id"),
                coalesce(col("budget").try_cast("BIGINT"), lit(0)).alias("budget"),
                coalesce(col("revenue").try_cast("BIGINT"), lit(0)).alias("revenue"),
                coalesce(col("popularity").try_cast("DOUBLE"), lit(0)).alias("popularity"),
                coalesce(col("vote_average").try_cast("DOUBLE"), lit(0)).alias("vote_average"),
                coalesce(col("vote_count").try_cast("INT"), lit(0)).alias("vote_count"),
                col("_ingested_at")
            )
    )
