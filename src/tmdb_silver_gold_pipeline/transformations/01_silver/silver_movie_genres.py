from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# Define the schema for the genres json column
genre_schema = ArrayType(
    StructType([
        StructField("id", IntegerType()),
        StructField("name", StringType())
    ])
)

# Define the movie_genre silver table that grab from the latest version movies
@dp.materialized_view(name="tmdb_lakehouse.silver.silver_movie_genres")
@dp.expect_all_or_drop({
    "valid_movie_id": "movie_id IS NOT NULL",
    "valid_genre_id": "genre_id IS NOT NULL",
})
def silver_movie_genres():
    # Define window, partition by movie_id and order_by _ingested_at DESC
    window = Window.partitionBy("id").orderBy(col("_ingested_at").desc())
    return (
        spark.read.table("tmdb_lakehouse.bronze.tmdb_raw")
            .withColumn("row_num", row_number().over(window))
            .filter(col("row_num") == 1)
            .withColumn("genres_parsed", explode(from_json(col("genres"), genre_schema)))
            .select(
                col("id").try_cast("BIGINT").alias("movie_id"),
                col("genres_parsed.id").alias("genre_id"),
                trim(col("genres_parsed.name")).alias("genre_name")
            )
    )