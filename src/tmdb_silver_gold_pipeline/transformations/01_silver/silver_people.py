from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# Cast and crew share the same person fields, so define them once
person_schema = ArrayType(
    StructType([
        StructField("id", LongType()),
        StructField("name", StringType()),
        StructField("gender", IntegerType()),
        StructField("popularity", DoubleType())
    ])
)

people_schema = StructType([
    StructField("cast", person_schema),
    StructField("crew", person_schema)
])

# One row per person, from the cast and crew of the latest version of each movie
@dp.materialized_view(name="tmdb_lakehouse.silver.silver_people")
@dp.expect_or_drop("valid_person_id", "person_id IS NOT NULL")
def silver_people():
    movie_window = Window.partitionBy("id").orderBy(col("_ingested_at").desc())
    person_window = Window.partitionBy("person_id").orderBy(
        col("_ingested_at").desc(), col("popularity").desc()
    )
    return (
        spark.read.table("tmdb_lakehouse.bronze.tmdb_raw")
            # getting the latest version of each movie
            .withColumn("movie_row", row_number().over(movie_window))
            .filter(col("movie_row") == 1)
            # combining cast and crew into one list, then one row per person
            .withColumn("credits_parsed", from_json(col("credits"), people_schema))
            .withColumn("person", explode(concat(
                col("credits_parsed.cast"), col("credits_parsed.crew")
            )))
            .select(
                col("person.id").alias("person_id"),
                nullif(trim(col("person.name")), lit("")).alias("name"),
                when(col("person.gender") == 1, "Female")
                    .when(col("person.gender") == 2, "Male")
                    .when(col("person.gender") == 3, "Non-binary")
                    .otherwise("Not specified").alias("gender"),
                col("person.popularity").alias("popularity"),
                col("_ingested_at")
            )
            # Keep one row per person, keeping each person's highest popularity
            .withColumn("person_row", row_number().over(person_window))
            .filter(col("person_row") == 1)
            .drop("person_row")
    )