# Final Projects

## Rules

- You have **10 minutes**.
- Present alone or in a group of **two or three** people.
- In a group, we must see the **contribution of every member**.
- Show a **live, working demo** that meets the basic requirements.

## Projects at a Glance

| # | Project | In one sentence | Stack |
|---|---------|-----------------|-------|
| 1 | [Real-Time Office Sensors](01_sensors_realtime/01_sensors_realtime_problem_statement.md) | Clean a sensor stream and raise alerts when the air in a room is bad. | Spark, Kafka, Spark Streaming, Elasticsearch + Kibana **or** Spark ML |
| 2 | [Change Data Capture](02_change_data_capture/02_cdc_problem_statement.md) | Capture every insert, update and delete in a database and copy it to a target. | PostgreSQL/MySQL, Debezium, Kafka Connect, Kafka, Spark Streaming, RustFS |
| 3 | [Airflow / Iceberg](03_airflow_iceberg/03_airflow_iceberg_problem_statement.md) | Turn the TMDB movie CSVs into Iceberg tables and query them. | RustFS, Spark, Iceberg, Polaris, Airflow |
| 4 | [dbt Core - BigQuery](04_dbt_bigquery/04_dbt_bq_homework.md) | Build a tested star schema with SCD Type 2 and an incremental fact table. | dbt Core, BigQuery |
| 5 | [From an API to a Dashboard](05_api_ingest/05_api_ingest_problem_statement.md) | Load movies from the TMDB API and show them on a dashboard. | TMDB API, Airflow, ClickHouse, Superset |
| 6 | [Data Modeling for a Car Rental Company](06_data_modeling/06_data_modeling_problem_statement.md) | Design a 3NF database and a star schema with three kinds of fact tables. | PostgreSQL, SQL |
| 7 | [From MongoDB to the Lakehouse](07_mongo_kafka_spark/07_mongo_kafka_spark_problem_statement.md) | Keep an Iceberg table in sync with every change in MongoDB. | MongoDB change streams, Python, Kafka, Spark Structured Streaming, Iceberg |
| 8 | [Order Events, Latest State and an LLM Agent](08_orders_cdc_llm/08_orders_cdc_llm_problem_statement.md) | Stream order changes to BigQuery and let an LLM agent answer questions about them. | PostgreSQL, Kafka, BigQuery, Spark Structured Streaming, LLM, Airflow |
| 9 | [Funnel Logs ETL of an Online Travel Agency](09_ota_funnel_etl/09_ota_funnel_etl_problem_statement.md) | Validate daily Parquet logs and load them to two targets that must stay equal. | GCS, Python package, BigQuery, MySQL, Airflow |
| - | Your own project | Your own idea, about as difficult as the projects above. | Your choice |

---

## Project 1: Real-Time Office Sensors

**In short:** Office sensor data is replayed as a live stream. You clean it, aggregate it per room and raise an alert when the air is bad. Then you either show it on a dashboard or predict movement with ML.

```
                      COMMON PART                                             BRANCHES
 ------------------------------------------------------------      ----------------------------------

 raw sensor files --> Spark (batch) --> minute table  ..................>  B: train the model

 office_stream.csv --> Kafka            Spark Streaming                    A: Spark Streaming --> Elasticsearch --> Kibana
   (replay)            office-input --> clean, no duplicates --> office-clean
                                        broken messages      --> office-dlq
                                                                           B: Spark Streaming + model
                       office-clean --> 10-minute windows    --> office-room-10min     --> office-activity
                                        bad air              --> office-alerts         --> office-no-activity
```

Everybody does the common part, then chooses **one** branch.

**Common part**

1. Read the raw sensor files with Spark and build one table with one row per room and minute.
2. Replay the stream file of the project folder to Kafka with the data-generator.
3. Clean the stream with Spark Streaming: send broken messages to a dead letter topic and remove duplicates with a watermark.
4. Calculate 10-minute windows per room and write an alert when the air is bad.
5. Write your own `docker-compose.yaml`.

**Branch A: Dashboard**

6. Write the clean stream to Elasticsearch and show it live on a Kibana dashboard.

**Branch B: Prediction**

6. Train an ML model in batch that predicts whether there is movement in a room.
7. Predict every message of the clean stream with the model and write the result to Kafka.

---

## Project 2: Change Data Capture

**In short:** Every change in a source database flows through Kafka to a target, without changing the source application.

```
 data-generator   -->  PostgreSQL   -->  Debezium        -->  Kafka                 -->  Spark Streaming  -->  RustFS
 or by hand            customers         Kafka Connect        vbo.public.customers       parse JSON            bucket "datasets"
 insert/update/delete                                                                                     (or another database)
```

1. Send insert, update and delete operations to a database like PostgreSQL or MySQL, with the data-generator or by hand.
2. Capture these changes with Kafka Connect and Debezium.
3. Send the changes to Kafka as messages.
4. Consume the messages from Kafka with Spark Streaming or with a Kafka Connect sink connector.
5. Write them to the target: RustFS, or another PostgreSQL, MySQL or MSSQL database.

---

## Project 3: Airflow / Iceberg

**In short:** A batch lakehouse pipeline: raw TMDB CSV files go into RustFS, Spark transforms them into Iceberg tables and Airflow runs it all.

```
 data-generator  -->  RustFS (bronze)        -->  Spark                   -->  Iceberg (silver)
 tmdb_5000_*.csv      tmdb-bronze/credits         flatten JSON columns         lakehouse.tmdb_silver.<table>
                      tmdb-bronze/movies          normalize, impute nulls      cast, crew, movies, genres, ...
                                                                                     |
                                                                                SQL queries

 Airflow: runs the Spark jobs daily
```

1. Load `tmdb_5000_credits.csv` and `tmdb_5000_movies.csv` to RustFS by hand, with an Airflow task or with the data-generator.
2. Read both files from RustFS with Spark.
3. Do the necessary (very complex) transformations with Spark.
4. Write the result to Iceberg tables (Polaris catalog, files in RustFS), with the table names and schemas given in the problem.
5. Run queries on these Iceberg tables. For example: *Which is the highest-grossing movie starring Tom Cruise?*
6. Orchestrate all of this with Airflow.

---

## Project 4: dbt Core - BigQuery

**In short:** A warehouse built with dbt: raw tables become staging, snapshot and star schema layers, covered by tests and loaded over two days.

```
 CSV exports          BigQuery               dbt Core                                BigQuery
 -----------          --------               --------                                --------
 day1/*.csv   --->    retail_raw    --->     staging  --> snapshots --> marts  --->  retail_marts
 day2/*.csv           (raw tables)           (views)      (history)     (star schema)
```

1. Install dbt-core locally and connect it to BigQuery.
2. Load the day 1 CSV files of the project folder to BigQuery as raw tables.
3. Build these layers with dbt:
   - staging
   - snapshot (SCD Type 2)
   - star schema: `dim_customer`, `dim_product`, `dim_date`, `fct_order_items`. The fact table is incremental and partitioned.
4. Write the tests (generic, singular, unit) and run them with `dbt build`.
5. Load the day 2 files, run `dbt build` again and compare your results with the expected numbers in the homework.

---

## Project 5: From an API to a Dashboard

**In short:** An Airflow DAG pulls movies from the TMDB API into ClickHouse. SQL turns the raw responses into a clean movie table, which Superset shows on a dashboard.

```
 TMDB API            -->  Airflow DAG   -->  ClickHouse                        -->  Superset
 (or the saved            fetch pages        landing table (raw responses)          dashboard
  responses)                                 movie table (one row per movie)
```

1. Load movies from the TMDB API into ClickHouse with an Airflow DAG. The token is not in the code.
2. First use the saved API responses of the project folder, so everybody gets the same numbers.
3. Keep the raw responses in a landing table and build the movie table from them with SQL in ClickHouse: one row per movie, safe to repeat.
4. Run the DAG with the real API. Handle paging, the request limit and a wrong token.
5. Show the movies on a Superset dashboard and compare your results with the expected numbers in the problem statement.

---

## Project 6: Data Modeling for a Car Rental Company

**In short:** A pure modeling project. You design a 3NF operational database and a star schema, then load two days of data with repeatable ETL.

```
 export files    -->  staging   -->  operational model (3NF)  -->  data warehouse (star schema)  -->  reports
 day 1, day 2         as they are    schema "rental"               schema "rental_dwh"
```

1. Read the export files of the project folder and design an operational database in third normal form (PostgreSQL).
2. Load the day 1 files:
   - clean the customer data
   - split the repeated columns into their own tables
   - reject the rows that break a rule
3. Build a star schema with three fact tables: an accumulating snapshot, a transaction fact and a periodic snapshot. The vehicle dimension is SCD Type 2.
4. Load the day 2 files with the same scripts and run the ETL again. Every step is safe to repeat.
5. Write the reports and compare your results with the expected numbers in the problem statement.

---

## Project 7: From MongoDB to the Lakehouse

**In short:** CDC from MongoDB: every change goes through Kafka into an Iceberg table that always shows the current state and keeps its history.

```
 application  -->  MongoDB           -->  your producer       -->  Kafka            -->  Spark Streaming  -->  Iceberg table
 (simulator)       city.inspections       snapshot + changes       inspections-cdc       clean + MERGE         lakehouse.city.inspections
                                                                                                                      |
                                                                                                               queries and a chart
```

1. Start MongoDB as a replica set and import the inspections file of the project folder.
2. Write a Python producer that sends the documents and all their changes (change stream) to Kafka. After a restart it continues where it stopped.
3. Keep a clean Iceberg table current with Spark Structured Streaming and `MERGE`: one row per inspection, also after inserts, updates and deletes.
4. Apply the fixed operations file with the tool of the project folder while your pipeline runs. Stop and start a part of the pipeline in the middle.
5. Query the table and its history (time travel), draw a chart and compare your results with the expected numbers in the problem statement.

---

## Project 8: Order Events, Latest State and an LLM Agent

**In short:** Order changes in PostgreSQL go through Kafka to BigQuery as an event log and as the latest state. An LLM agent answers questions by calculating from that data.

```
 operations file --> producer --> PostgreSQL (orders)
                        |
                        +--> Kafka topic --+--> consumer -----------------> BigQuery orders_cdc_raw   (every event)
                                           |        |                                 |
                                           |        +--> dead letter topic            +--> LLM agent --> summary report
                                           |
                                           +--> Spark Structured Streaming --> BigQuery orders_latest  (one row per order)

 Airflow runs: producer --> consumer --> checks --> LLM agent
```

1. Apply the fixed operations file of the project folder to an `orders` table in PostgreSQL and publish every change to Kafka.
2. Load the events to BigQuery with a consumer. Send broken messages to a dead letter topic.
3. Keep the latest state of every order in a second BigQuery table with Spark Structured Streaming.
4. Write an LLM agent that answers questions by calculating the numbers from the table.
5. Orchestrate all of this with Airflow and compare your results with the expected numbers in the problem statement.

---

## Project 9: Funnel Logs ETL of an Online Travel Agency

**In short:** A production-style daily batch ETL written as a tested Python package. It loads the same data to BigQuery and MySQL, and the two targets must match.

```
 GCS bucket                         your Python package                         targets
 ----------                         -------------------                         -------
 dt=2025-09-02/*.parquet                                                    +--> BigQuery
 dt=2025-09-03/*.parquet   --->   read --> validate --> normalize --> load -+
 ...                                          |                             +--> MySQL
                                              +--> rejected rows

 Airflow: one run per day, backfill, one load task per target, a check that both targets are equal
```

1. Read the daily Parquet files of the project folder from a GCS bucket.
2. Validate the rows and write the rejected ones to their own table.
3. Normalize the data and load it to BigQuery and to MySQL. Late and updated events must end up in the right rows.
4. Write the pipeline as a Python package with tests.
5. Run it daily with Airflow, backfill the ten days and check that both targets are equal.

---

## Your Own Project

You can bring your own idea. It should be about as difficult as the projects above.
