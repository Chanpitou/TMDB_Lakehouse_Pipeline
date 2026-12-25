from pyspark import pipelines as dp

@dp.materialized_view(
    name="tmdb_lakehouse.gold.fact_crew",
    comment="Links crew members to movies, one row per crew credit",
)
def fact_crew():
    return (
        spark.read.table("tmdb_lakehouse.silver.silver_movie_crew")
            .select("credit_id", "movie_id", "person_id", "job_title", "department")
    )