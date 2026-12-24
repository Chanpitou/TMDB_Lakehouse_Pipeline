from pyspark import pipelines as dp

@dp.materialized_view(
    name="tmdb_lakehouse.gold.dim_genres",
    comment="Movie genres, one row per genre",
)
def dim_genres():
    return (
        spark.read.table("tmdb_lakehouse.silver.silver_movie_genres")
            .select("genre_id", "genre_name")
            .dropDuplicates(["genre_id"])
    )