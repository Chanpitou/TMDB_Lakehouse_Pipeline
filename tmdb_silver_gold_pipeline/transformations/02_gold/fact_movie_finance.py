from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# Daily performance of each movie, with profit and ROI
@dp.materialized_view(
    name="tmdb_lakehouse.gold.fact_movie_finance",
    comment="Movie finance and performance metrics",
)
@dp.expect_or_drop("valid_movie_id", "movie_id IS NOT NULL")
def fact_movie_finance():
    # Newest extract within each day
    day_window = Window.partitionBy("movie_id", "snapshot_date").orderBy(col("_ingested_at").desc())
    # Newest day for each movie
    movie_window = Window.partitionBy("movie_id").orderBy(col("snapshot_date").desc())

    return (
        spark.read.table("tmdb_lakehouse.silver.silver_movie_metrics")
            # keep one row per movie per day
            .withColumn("snapshot_date", to_date(col("_ingested_at")))
            .withColumn("row_num", row_number().over(day_window))
            .filter(col("row_num") == 1)
            # business logic
            .withColumn("profit", col("revenue") - col("budget"))
            .withColumn("roi", round(try_divide(col("profit"), col("budget")), 4))
            .withColumn("is_latest", row_number().over(movie_window) == 1)
            .select(
                "movie_id",
                "snapshot_date",
                "budget",
                "revenue",
                "profit",
                "roi",
                "popularity",
                "vote_average",
                "vote_count",
                "is_latest",
            )
    )