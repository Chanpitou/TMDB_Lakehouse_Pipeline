from pyspark import pipelines as dp
from pyspark.sql.functions import *
# from pyspark.sql.types import *

@dp.table(name="tmdb_lakehouse.silver.silver_movies")
@dp.expect_or_drop("valid_movie_id", "movie_id IS NOT NULL")
def silver_movies():
    return (
        spark.readStream.table("tmdb_lakehouse.bronze.tmdb_raw")
            .select(
                col("id").try_cast("BIGINT").alias("movie_id"),
                trim(col("title")).alias("title"),
                col("release_date").try_cast("DATE").alias("release_date"),
                nullif(col("runtime").try_cast("INT"), lit(0)).alias("runtime"),
                col("original_language"),
                col("status"),
                col("_ingested_at"),
            )
    )

