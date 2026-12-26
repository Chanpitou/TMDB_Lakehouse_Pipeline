# TMDB Lakehouse Pipeline

An end-to-end data pipeline that collects movie data from the TMDB API, stores it in Amazon S3, and models it into a star schema on Databricks using the medallion architecture (bronze, silver, gold).

The gold layer is designed to answer questions such as:

- Which movies earn the highest return on their budget?
- How do profit and return on investment (ROI) compare across genres?
- Which directors and actors are linked to the best-performing movies?
- How do a movie's popularity, ratings, and revenue change from day to day?

## Background

This project modernizes an earlier version, [TMDB_ETL_Pipeline](https://github.com/Chanpitou/TMDB_ETL_Pipeline), which ran on local infrastructure and overwrote its warehouse tables on every run.

| Area | Original project | This project |
|---|---|---|
| Raw storage | PostgreSQL | Amazon S3 and a Delta bronze table |
| Transformation | Pandas | PySpark in a Databricks declarative pipeline |
| Warehouse | Snowflake | Delta tables in Unity Catalog |
| Orchestration | Apache Airflow in Docker | Databricks Jobs |
| History | Overwritten on each run | SCD Type 2 and daily snapshots |


## Architecture

```mermaid
flowchart LR
    API[TMDB API] -->|Extraction notebook| S3[(Amazon S3<br/>raw JSON)]
    S3 -->|Auto Loader| B[Bronze<br/>raw records]
    B -->|Declarative pipeline| S[Silver<br/>cleaned entities]
    S -->|Declarative pipeline| G[Gold<br/>star schema]
```

| Layer | Schema | Purpose |
|---|---|---|
| Bronze | `tmdb_lakehouse.bronze` | Keeps every extract as received, with load metadata |
| Silver | `tmdb_lakehouse.silver` | Cleans, types, and splits the raw records into one table per entity |
| Gold | `tmdb_lakehouse.gold` | Applies business logic and history tracking in a star schema |

## Tech Stack

| Category | Technology |
|---|---|
| Language | Python, SQL |
| Processing | PySpark, Spark Structured Streaming |
| Platform | Databricks Free Edition (serverless compute) |
| Storage | Amazon S3, Delta Lake |
| Governance | Unity Catalog, Databricks secrets |
| Ingestion | Auto Loader |
| Transformation | Lakeflow Spark Declarative Pipelines, AUTO CDC |
| Orchestration | Databricks Jobs |
| Version control | Git, GitHub |

## Repository Structure

```text
TMDB_Lakehouse_Pipeline/
├── bronze/
│   ├── Bronze_API_Extraction.ipynb      # TMDB API to S3
│   └── Bronze_Ingestion.ipynb           # S3 to bronze table
├── tmdb_silver_gold_pipeline/
│   ├── tests/
│   │   └── test_notebook.ipynb          # Ad hoc checks, not part of the pipeline
│   └── transformations/
│       ├── 01_silver/
│       │   ├── silver_movies.py
│       │   ├── silver_movie_metrics.py
│       │   ├── silver_movie_genres.py
│       │   ├── silver_movie_cast.py
│       │   ├── silver_movie_crew.py
│       │   └── silver_people.py
│       └── 02_gold/
│           ├── dim_movies.py
│           ├── dim_people.py
│           ├── dim_genres.py
│           ├── bridge_movie_genres.py
│           ├── fact_movie_finance.py
│           ├── fact_cast.py
│           └── fact_crew.py
├── docs/
│   └── images/
├── .gitignore
└── README.md
```

## Data Pipeline

### 1. Extraction: TMDB API to S3

`Bronze_API_Extraction` performs two steps:

1. Reads the first 50 pages of TMDB's popular movies list, about 1,000 movies.
2. Requests the details and credits of each movie in a single call.

The results are saved as one newline-delimited JSON file per UTC date, for example `raw/raw_movies_2026_12_20.json`. The run fails if a page of the popular list cannot be retrieved or if no movies are found. A failed request for a single movie is logged and skipped.

The S3 bucket holds the raw files along with the schema and checkpoint folders used by Auto Loader.

![Folders in the S3 bucket](images/S3_loc.png)

### 2. Bronze: S3 to Databricks

`Bronze_Ingestion` uses Auto Loader to append new files to `bronze.tmdb_raw`. Files that have already been loaded are skipped. All source fields are stored as strings, and nested fields such as `genres` and `credits` remain as JSON text.

Two metadata columns are added:

| Column | Description |
|---|---|
| `_ingested_at` | Time the record was loaded, used to order versions of a movie |
| `_source_file` | Path of the source file |

### 3. Silver: Cleaning and Splitting

Each silver table represents one entity from the raw record.

| Table | One row per | Key | Table type |
|---|---|---|---|
| `silver_movies` | Movie per extract | `movie_id`, `_ingested_at` | Streaming table |
| `silver_movie_metrics` | Movie per extract | `movie_id`, `_ingested_at` | Streaming table |
| `silver_movie_genres` | Movie and genre | `movie_id`, `genre_id` | Materialized view |
| `silver_movie_cast` | Acting credit | `credit_id` | Materialized view |
| `silver_movie_crew` | Crew credit | `credit_id` | Materialized view |
| `silver_people` | Person | `person_id` | Materialized view |

Cleaning rules:

- Values are converted with `try_cast`, so malformed values become null instead of failing the run.
- A budget, revenue, runtime, or average rating of 0 becomes null, because TMDB uses 0 when the value is unknown.
- Blank character names, job titles, departments, and person names become null.
- Genres, cast, crew, and people are taken from the latest extract of each movie.
- Gender codes are converted to labels.

### 4. Gold: Business Layer

The gold layer contains seven tables. The graph below shows how each one is built from bronze and silver.

![Pipeline graph from bronze to silver and gold](images/Silver_Gold_Pipeline.png)

| Table | Source | Logic applied |
|---|---|---|
| `dim_movies` | `silver_movies` | Change detection and SCD Type 2 history |
| `dim_people` | `silver_people` | Current details only |
| `dim_genres` | `silver_movie_genres` | One row per genre |
| `bridge_movie_genres` | `silver_movie_genres` | Links movies to genres |
| `fact_movie_finance` | `silver_movie_metrics` | Daily snapshot, profit, ROI, latest-row flag |
| `fact_cast` | `silver_movie_cast` | Links actors to movies |
| `fact_crew` | `silver_movie_crew` | Links crew members to movies |

## Data Model

```mermaid
erDiagram
    dim_movies ||--o{ fact_movie_finance : "movie_id"
    dim_movies ||--o{ fact_cast : "movie_id"
    dim_movies ||--o{ fact_crew : "movie_id"
    dim_movies ||--o{ bridge_movie_genres : "movie_id"
    dim_genres ||--o{ bridge_movie_genres : "genre_id"
    dim_people ||--o{ fact_cast : "person_id"
    dim_people ||--o{ fact_crew : "person_id"
```

The relationships to `dim_movies` apply to the current version of each movie (`__END_AT IS NULL`).

### dim_movies

One row per version of a movie.

| Column | Type | Description |
|---|---|---|
| `movie_id` | bigint | TMDB movie ID |
| `title` | string | Movie title |
| `release_date` | date | Release date |
| `runtime` | int | Length in minutes |
| `original_language` | string | Language code |
| `status` | string | Production status, such as Released |
| `_ingested_at` | timestamp | Load time of the most recent extract for this version |
| `__START_AT` | timestamp | When this version was first seen |
| `__END_AT` | timestamp | When this version was replaced; null for the current version |

### dim_people

One row per person, covering both cast and crew.

| Column | Type | Description |
|---|---|---|
| `person_id` | bigint | TMDB person ID |
| `name` | string | Person's name |
| `gender` | string | Female, Male, Non-binary, or Not specified |
| `popularity` | double | TMDB popularity score |
| `_ingested_at` | timestamp | Load time of the source record |

### dim_genres

One row per genre.

| Column | Type | Description |
|---|---|---|
| `genre_id` | int | TMDB genre ID |
| `genre_name` | string | Genre name |

### bridge_movie_genres

One row per movie and genre.

| Column | Type | Description |
|---|---|---|
| `movie_id` | bigint | Links to `dim_movies` |
| `genre_id` | int | Links to `dim_genres` |

### fact_movie_finance

One row per movie per day.

| Column | Type | Description |
|---|---|---|
| `movie_id` | bigint | Links to `dim_movies` |
| `snapshot_date` | date | Date the metrics were loaded |
| `budget` | bigint | Production budget |
| `revenue` | bigint | Revenue to date |
| `profit` | bigint | `revenue - budget` |
| `roi` | double | `profit / budget`, rounded to four decimals |
| `popularity` | double | TMDB popularity score |
| `vote_average` | double | Average user rating |
| `vote_count` | int | Number of ratings |
| `is_latest` | boolean | True for the most recent row of each movie |

### fact_cast

One row per acting credit.

| Column | Type | Description |
|---|---|---|
| `credit_id` | string | TMDB credit ID |
| `movie_id` | bigint | Links to `dim_movies` |
| `person_id` | bigint | Links to `dim_people` |
| `character` | string | Character played |
| `cast_order` | int | Billing position, where 0 is top billed |

### fact_crew

One row per crew credit.

| Column | Type | Description |
|---|---|---|
| `credit_id` | string | TMDB credit ID |
| `movie_id` | bigint | Links to `dim_movies` |
| `person_id` | bigint | Links to `dim_people` |
| `job_title` | string | Job, such as Director |
| `department` | string | Department, such as Directing |

## Key Design Decisions

**History is tracked in gold.** Silver keeps a cleaned copy of every extract, and AUTO CDC compares those copies to build SCD Type 2 history in `dim_movies`. This keeps silver focused on cleaning and gold focused on business use.

**Metrics are stored as daily snapshots.** Popularity and votes change almost every day, so SCD Type 2 would create a new version nearly every time. A daily snapshot is simpler to query and shows trends directly.

**The table type follows the need for history.** Streaming tables append new rows and are used where gold needs past values. Materialized views show the current result and are used where only the latest state matters.

**Unknown values stay null.** Treating a missing revenue as 0 would report a false loss. Profit and ROI are therefore null when budget or revenue is unknown.

**Genres use a bridge table.** A movie can have several genres, and each genre has many movies. The bridge table models this without repeating movie rows.

**Tables use full names.** Every table is defined as `catalog.schema.table`, so its location does not depend on the pipeline's default schema.

## Data Quality

Pipeline expectations drop rows that are missing a required key:

| Table | Required columns |
|---|---|
| `silver_movies`, `silver_movie_metrics` | `movie_id` |
| `silver_movie_genres` | `movie_id`, `genre_id` |
| `silver_movie_cast`, `silver_movie_crew` | `credit_id`, `movie_id`, `person_id` |
| `silver_people` | `person_id` |
| `fact_movie_finance` | `movie_id` |

The following query can be run after a pipeline update. Both results should be 0.

```sql
SELECT 'fact_movie_finance: duplicate movie and date' AS check_name,
       count(*) - count(DISTINCT struct(movie_id, snapshot_date)) AS issues
FROM tmdb_lakehouse.gold.fact_movie_finance
UNION ALL
SELECT 'dim_movies: more than one current version',
       count(*) - count(DISTINCT movie_id)
FROM tmdb_lakehouse.gold.dim_movies
WHERE __END_AT IS NULL;
```

## Orchestration

A Databricks job runs the three stages in order. Each task starts only after the previous one succeeds.

![Job task graph](images/TMDB_Lakehouse_Pipeline.png)

| Order | Task | Runs |
|---|---|---|
| 1 | `Extraction-API-to-S3` | `Bronze_API_Extraction` notebook |
| 2 | `Ingestion-S3-to-Databricks` | `Bronze_Ingestion` notebook |
| 3 | `Silver-Gold-Transformation` | `tmdb_silver_gold_pipeline` pipeline |

The job is scheduled daily at 6:00 AM (America/Chicago). The extraction task is retried up to three times if it fails.

Running the pipeline again without new data adds no rows, because Auto Loader and the streaming tables process each file and record only once.

## Setup and Usage

### Prerequisites

- A Databricks workspace with Unity Catalog
- An Amazon S3 bucket that the workspace can read from and write to
- A [TMDB API key](https://developer.themoviedb.org/docs/getting-started)
- The Databricks CLI, used to store the API key

### 1. Add the repository

In Databricks, create a Git folder from this repository.

### 2. Create the catalog and schemas

```sql
CREATE CATALOG IF NOT EXISTS tmdb_lakehouse;
CREATE SCHEMA IF NOT EXISTS tmdb_lakehouse.bronze;
CREATE SCHEMA IF NOT EXISTS tmdb_lakehouse.silver;
CREATE SCHEMA IF NOT EXISTS tmdb_lakehouse.gold;
```

### 3. Store the API key

```bash
databricks secrets create-scope tmdb_scope
databricks secrets put-secret tmdb_scope tmdb_api_key
```

The second command prompts for the key, which keeps it out of the code and the job configuration.

### 4. Set the bucket path

Replace `s3://s3-tmdb-bucket` with your bucket in both notebooks in the `bronze` folder.

### 5. Create the pipeline

Create a declarative pipeline with these settings:

| Setting | Value |
|---|---|
| Name | `tmdb_silver_gold_pipeline` |
| Default catalog | `tmdb_lakehouse` |
| Default schema | `silver` |
| Source code | `tmdb_silver_gold_pipeline/transformations` |

The pipeline settings are not stored in Git, so they need to be set up in each workspace.

### 6. Create and run the job

Create a job with the three tasks listed in [Orchestration](#orchestration), make each task depend on the one before it, and select **Run now**. Add a daily schedule after the first successful run.

## Example Queries

### Top 10 movies by ROI

```sql
SELECT m.title, f.budget, f.revenue, f.profit, f.roi
FROM tmdb_lakehouse.gold.fact_movie_finance f
JOIN tmdb_lakehouse.gold.dim_movies m
  ON f.movie_id = m.movie_id AND m.__END_AT IS NULL
WHERE f.is_latest
  AND f.budget >= 100000
  AND f.roi IS NOT NULL
ORDER BY f.roi DESC
LIMIT 10;
```

### ROI by genre

```sql
SELECT g.genre_name,
       count(*) AS movies,
       round(sum(f.profit) / sum(f.budget), 2) AS roi
FROM tmdb_lakehouse.gold.fact_movie_finance f
JOIN tmdb_lakehouse.gold.bridge_movie_genres b 
    ON f.movie_id = b.movie_id
JOIN tmdb_lakehouse.gold.dim_genres g          
    ON b.genre_id = g.genre_id
WHERE f.is_latest
  AND f.budget >= 100000
  AND f.profit IS NOT NULL
GROUP BY g.genre_name
ORDER BY roi DESC;
```

A movie is counted once in each of its genres, so genre results should not be added together.

### ROI by director

```sql
SELECT p.name AS director,
       count(*) AS movies,
       round(sum(f.profit) / sum(f.budget), 2) AS roi
FROM tmdb_lakehouse.gold.fact_crew c
JOIN tmdb_lakehouse.gold.dim_people p         
    ON c.person_id = p.person_id
JOIN tmdb_lakehouse.gold.fact_movie_finance f ON c.movie_id = f.movie_id
WHERE c.job_title = 'Director'
  AND f.is_latest
  AND f.budget >= 100000
  AND f.profit IS NOT NULL
GROUP BY p.person_id, p.name
HAVING count(*) >= 2
ORDER BY roi DESC;
```

### Change history of movies

```sql
SELECT movie_id, title, status, release_date, __START_AT, __END_AT
FROM tmdb_lakehouse.gold.dim_movies
WHERE movie_id IN (
    SELECT movie_id
    FROM tmdb_lakehouse.gold.dim_movies
    GROUP BY movie_id
    HAVING count(*) > 1
)
ORDER BY movie_id, __START_AT;
```
## Limitations

- A movie stops being updated when it leaves the popular list.
- History begins with the first extract, not the movie's release.
- TMDB budget and revenue are contributed by users and may be missing or inaccurate.