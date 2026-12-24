from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.table(name="tmdb_lakehouse.silver.silver_movie_metrics")
@dp.expect_or_drop("valid_movie_id", "movie_id IS NOT NULL")
def silver_movie_metrics():
    return (
        spark.readStream.table("tmdb_lakehouse.bronze.tmdb_raw")
            .select(
                col("id").try_cast("BIGINT").alias("movie_id"),
                nullif(col("budget").try_cast("BIGINT"), lit(0)).alias("budget"),
                nullif(col("revenue").try_cast("BIGINT"), lit(0)).alias("revenue"),
                col("popularity").try_cast("DOUBLE").alias("popularity"),
                nullif(col("vote_average").try_cast("DOUBLE"), lit(0)).alias("vote_average"),
                col("vote_count").try_cast("INT").alias("vote_count"),
                col("_ingested_at")
            )
    )
