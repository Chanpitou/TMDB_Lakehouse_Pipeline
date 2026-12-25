from pyspark import pipelines as dp

# acting credit metrics
@dp.materialized_view(
    name="tmdb_lakehouse.gold.fact_cast",
    comment="Links actors to movies, one row per acting credit",
)
def fact_cast():
    return (
        spark.read.table("tmdb_lakehouse.silver.silver_movie_cast")
            .select("credit_id", "movie_id", "person_id", "character", "cast_order")
    )