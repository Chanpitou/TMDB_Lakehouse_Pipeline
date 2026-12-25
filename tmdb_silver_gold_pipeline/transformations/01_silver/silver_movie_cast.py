from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# Define the schema for the nested credit json column
cast_schema = StructType([
    StructField("cast", ArrayType(
        StructType([
            StructField("credit_id", StringType()),
            StructField("id", LongType()),
            StructField("character", StringType()),
            StructField("order", IntegerType())
        ])
    ))
])

# Define the movie_cast silver table that grab from the latest version movies
@dp.materialized_view(name="tmdb_lakehouse.silver.silver_movie_cast")
@dp.expect_all_or_drop({
    "valid_credit_id": "credit_id IS NOT NULL",
    "valid_movie_id": "movie_id IS NOT NULL",
    "valid_person_id": "person_id IS NOT NULL",
})
def silver_movie_cast():
    window = Window.partitionBy("id").orderBy(col("_ingested_at").desc())
    return (
        spark.read.table("tmdb_lakehouse.bronze.tmdb_raw")
            .withColumn("row_num", row_number().over(window))
            .filter(col("row_num") == 1)
            .withColumn("credits_parsed", from_json(col("credits"), cast_schema))
            .withColumn("cast_member", explode(col("credits_parsed.cast")))
            .select(
                col("cast_member.credit_id").alias("credit_id"),
                col("id").try_cast("BIGINT").alias("movie_id"),
                col("cast_member.id").alias("person_id"),
                nullif(trim(col("cast_member.character")), lit("")).alias("character"),
                col("cast_member.order").alias("cast_order")
            )
    )