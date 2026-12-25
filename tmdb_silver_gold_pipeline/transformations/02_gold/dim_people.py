from pyspark import pipelines as dp

# One row per person, current details only
@dp.materialized_view(
    name="tmdb_lakehouse.gold.dim_people",
    comment="Cast and crew members information,"
)
def dim_people():
    return (
        spark.read.table("tmdb_lakehouse.silver.silver_people")
            .select(
                "person_id",
                "name",
                "gender",
                "popularity",
                "_ingested_at",
            )
    )