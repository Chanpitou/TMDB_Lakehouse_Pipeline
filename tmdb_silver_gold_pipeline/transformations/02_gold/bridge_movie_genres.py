from pyspark import pipelines as dp

# defining a table to display the many-to-many relationship between movies and genres
@dp.materialized_view(
    name="tmdb_lakehouse.gold.bridge_movie_genres",
    comment="Links movies to genres (many-to-many)",
)
def bridge_movie_genres():
    return (
        spark.read.table("tmdb_lakehouse.silver.silver_movie_genres")
            .select("movie_id", "genre_id")
    )