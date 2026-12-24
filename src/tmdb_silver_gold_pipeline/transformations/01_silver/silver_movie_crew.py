from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

# Define the schema for the crew list inside the credits json column
crew_schema = StructType([
    StructField("crew", ArrayType(
        StructType([
            StructField("credit_id", StringType()),
            StructField("id", LongType()),
            StructField("job", StringType()),
            StructField("department", StringType())
        ])
    ))
])

# Define the movie_crew silver table that grab from the latest version movies
@dp.materialized_view(name="tmdb_lakehouse.silver.silver_movie_crew")
@dp.expect_all_or_drop({
    "valid_credit_id": "credit_id IS NOT NULL",
    "valid_movie_id": "movie_id IS NOT NULL",
    "valid_person_id": "person_id IS NOT NULL",
})
def silver_movie_crew():
    window = Window.partitionBy("id").orderBy(col("_ingested_at").desc())
    return (
        spark.read.table("tmdb_lakehouse.bronze.tmdb_raw")
            .withColumn("row_num", row_number().over(window))
            .filter(col("row_num") == 1)
            .withColumn("credits_parsed", from_json(col("credits"), crew_schema))
            .withColumn("crew_member", explode(col("credits_parsed.crew")))
            .select(
                col("crew_member.credit_id").alias("credit_id"),
                col("id").try_cast("BIGINT").alias("movie_id"),
                col("crew_member.id").alias("person_id"),
                nullif(trim(col("crew_member.job")), lit("")).alias("job_title"),
                nullif(trim(col("crew_member.department")), lit("")).alias("department")
            )
    )