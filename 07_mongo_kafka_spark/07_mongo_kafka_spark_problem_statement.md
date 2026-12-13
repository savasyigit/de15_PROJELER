# VBO Data Engineering Bootcamp Final Project-7: From MongoDB to the Lakehouse

An application writes documents to MongoDB. You copy every change of these documents to a clean Iceberg table, in near real time, with Kafka and Spark.

```
 application  -->  MongoDB           -->  your producer       -->  Kafka            -->  Spark Streaming  -->  Iceberg table
 (simulator)       city.inspections       snapshot + changes       inspections-cdc       clean + MERGE         lakehouse.city.inspections
                                                                                                                      |
                                                                                                               queries and a chart
```

---

## 1. The Scenario

The city of New York inspects businesses: shops, restaurants, salons. The inspectors use an application that stores every inspection as a document in MongoDB.

The analysts of the city want to work with this data, but they are not allowed to query the database of the application. They want a table in the lakehouse that:

* has **one clean row per inspection**,
* is **current**: when an inspector adds, changes or deletes an inspection, the table follows within seconds,
* is **right**, also after a part of the pipeline crashed and was started again.

The documents are not clean. They were typed by people over a long time, and the same field does not always have the same type.

---

## 2. The Data

The data is in the [data](data) folder. Everybody uses the same files, so everybody must get the same numbers.

It is the `inspections` collection of the public MongoDB sample data (`sample_training`).

### 2.1. The files

| File | Content |
|:---|:---|
| `data/inspections_initial.json.gz` | 69,763 documents. The collection as it is **before** your pipeline exists. One document per line, in the format of `mongoimport`. |
| `data/operations.jsonl` | 14,484 operations that the application does **while** your pipeline runs, in this order. |
| `tools/apply_operations.py` | The application. It applies the operations to MongoDB, one after the other. Do not change it. |

The operations:

| Operation | How many | What it is |
|:---|---:|:---|
| `insert` | 11,284 | A new inspection |
| `update` | 2,900 | A re-inspection changes the `result`. 400 inspections are changed twice. |
| `delete` | 300 | An inspection that was entered twice is removed |

Some updates and deletes are for documents of the initial file, others are for documents that were inserted a moment before.

### 2.2. A document

```json
{
  "_id": {"$oid": "56d61033a378eccde8a8354f"},
  "id": "10021-2015-ENFO",
  "certificate_number": 9278806,
  "business_name": "ATLIXCO DELI GROCERY INC.",
  "date": "Feb 20 2015",
  "result": "No Violation Issued",
  "sector": "Cigarette Retail Dealer - 127",
  "address": {"city": "RIDGEWOOD", "zip": 11385, "street": "MENAHAN ST", "number": 1712}
}
```

### 2.3. What you must know about the documents

1. `_id` is unique. `id` is **not**: some inspections were entered twice.
2. `date` is text, like `Feb 20 2015`. When the day is below 10, there are **two spaces**: `Apr  1 2015`.
3. `address.zip` is a number in most documents and an empty text in others. A zip code has 5 digits. The zip codes of New Jersey start with 0, and the number lost it: `7306` is `07306`.
4. `address.number` and `certificate_number` are a number in most documents and text in others.
5. `sector` is a name and a code: `Cigarette Retail Dealer - 127`.
   * Some sectors have no code: `Other`, or an empty text.
   * A name can have ` - ` inside: `Secondhand Dealer - Firearm - 006A`. The code is the last part, and it can have letters.
6. `address.city` is sometimes in lower case, sometimes has spaces around it, and is sometimes empty.
7. An empty text means "not known".

---

## 3. Environment

Write your **own** `docker-compose.yaml` with:

* **MongoDB** as a replica set with one member. A single server without a replica set has no change streams.
* **Kafka 4** in KRaft mode.
* **Spark 4**.
* A **lakehouse**: an S3 compatible object storage and an Iceberg REST catalog, for example RustFS and Apache Polaris.

Every setting must be visible in your compose file, in your code or in your commands. Do not hide settings in an image that you built.

Names to use:

| What | Name |
|:---|:---|
| MongoDB database and collection | `city`, `inspections` |
| Kafka topic | `inspections-cdc`, 3 partitions |
| Iceberg table | `lakehouse.city.inspections` |

---

## 4. Tasks

### Task 1: The database of the application

* Start your environment and import `inspections_initial.json.gz` into `city.inspections`.
* The collection must have 69,763 documents.

### Task 2: The producer

Write a Python program that sends the documents of the collection and all their changes to the topic `inspections-cdc`. Use `pymongo` and a Kafka client. Do not use Kafka Connect or Debezium for this project.

* **First run:** send every document that is already in the collection (the snapshot), then follow the **change stream** of the collection.
  * No change may be lost between the snapshot and the change stream. The application does not wait for you.
* **Next runs:** continue where the last run stopped. The producer keeps its place in the change stream somewhere that survives a restart.
* After a crash the producer may send a change twice. It must **never skip** one.
* A message has at least:
  * the kind of change: snapshot, insert, update or delete,
  * the `_id` of the document, also as the **key** of the message,
  * the whole document (not for a delete),
  * a number that gives the **order** of the changes: a later change has a bigger number.

### Task 3: The Iceberg table

Write a Spark Structured Streaming job that reads `inspections-cdc` and keeps this table current:

| Column | Type | Content |
|:---|:---|:---|
| `mongo_id` | string | `_id` as text. The key of the table. |
| `inspection_id` | string | `id` |
| `certificate_number` | string | |
| `business_name` | string | |
| `inspection_date` | date | `date` as a real date |
| `result` | string | |
| `sector_name` | string | `Cigarette Retail Dealer` |
| `sector_code` | string | `127`. NULL if the sector has no code. |
| `city` | string | Upper case, no spaces around |
| `zip` | string | 5 characters, with the zero in front |
| `street` | string | |
| `street_number` | string | `address.number` |

You may add columns, for example the order number of the last change.

Rules:

* An empty text becomes NULL.
* The table is **partitioned by the month** of `inspection_date`.
* One row per document:
  * a snapshot or an insert adds the row,
  * an update changes the row,
  * a delete removes the row.
* The result must not depend on luck:
  * the same message can arrive twice,
  * one batch can have several changes of the same document,
  * the job can be stopped and started again at any moment.

### Task 4: Run it

1. Start the producer and the Spark job.
2. Wait until the snapshot is in the table: 69,763 rows.
3. Start the application:

```commandline
python tools/apply_operations.py --uri "mongodb://<host>:27017/?replicaSet=<name>" --file data/operations.jsonl --rate 100
```

With `--rate 100` the application needs about two and a half minutes.

4. When the application is finished and the table does not change any more, compare your results with section 5.

### Task 5: Break it

Start again from an empty environment. This time, **while the application runs**:

1. kill the producer, wait 15 seconds, start it again,
2. kill the Spark job, wait 15 seconds, start it again.

The table must end with exactly the same numbers as in task 4.

### Task 6: The history of the table

Iceberg keeps every version of the table.

* Show the snapshots of your table.
* Use **time travel**: how many rows did the table have when the snapshot of the collection was loaded, before the application made its first change?
* Answer in your README: your job makes a new Iceberg snapshot and new small files with every batch. What happens to the table after a month of this? What does Iceberg give you against it?

### Task 7: The chart

Draw a line chart from the Iceberg table:

* the three sectors with the most inspections,
* X axis: the month of the inspection, Y axis: the number of inspections,
* one line per sector, each in its own color.

### Task 8: Explain

Answer in your README:

1. How does your producer make sure that no change is lost between the snapshot and the change stream?
2. Why is the `_id` the key of the Kafka message? What can go wrong with a topic of 3 partitions if the messages have no key?
3. An update of a document arrives, and after it an **older** update of the same document arrives again (the producer was restarted). What in your job keeps the newer value in the table?
4. After task 5, your topic has more messages than after task 4. Why is the table the same?

---

## 5. Expected Results

### 5.1. MongoDB and Kafka

| | |
|:---|---:|
| Documents in the collection after the import | 69,763 |
| Documents in the collection when the application is finished | 80,747 |
| Messages in `inspections-cdc`, run without a restart | 84,247 |
| of these: snapshot | 69,763 |
| of these: insert | 11,284 |
| of these: update | 2,900 |
| of these: delete | 300 |

After task 5 the topic has more than 84,247 messages, but still 84,247 different changes.

### 5.2. The table

| | |
|:---|---:|
| Rows | 80,747 |
| Different `mongo_id` | 80,747 |
| Different `inspection_id` | 80,148 |
| First `inspection_date` | 2015-01-02 |
| Last `inspection_date` | 2016-01-27 |
| Rows without `inspection_date` | 0 |
| Rows without `zip` | 142 |
| Rows with a `zip` that starts with 0 | 215 |
| Rows with a `zip` that does not have 5 characters | 0 |
| Rows without `city` | 131 |
| Different cities | 211 |
| Rows without `sector_name` | 2 |
| Rows without `sector_code` | 132 |
| Different sector codes | 83 |
| Rows of December 2015 | 6,596 |
| Rows at the time travel point of task 6 | 69,763 |

| Result | Inspections |
|:---|---:|
| No Violation Issued | 37,748 |
| Pass | 16,876 |
| Violation Issued | 11,881 |
| Out of Business | 7,272 |
| No Evidence of Activity | 2,063 |
| Fail | 1,660 |
| Closed | 1,096 |
| Warning | 910 |

| City | Inspections |
|:---|---:|
| BROOKLYN | 26,084 |
| NEW YORK | 18,405 |
| BRONX | 12,374 |

### 5.3. The chart

| Sector | Inspections |
|:---|---:|
| Cigarette Retail Dealer | 22,970 |
| Grocery-Retail | 11,607 |
| Misc Non-Food Retail | 7,589 |

| Month | All sectors | Cigarette Retail Dealer | Grocery-Retail | Misc Non-Food Retail |
|:---|---:|---:|---:|---:|
| 2015-01 | 5,204 | 1,481 | 538 | 368 |
| 2015-02 | 5,385 | 1,543 | 775 | 470 |
| 2015-03 | 7,130 | 1,817 | 1,259 | 875 |
| 2015-04 | 7,141 | 2,133 | 1,207 | 666 |
| 2015-05 | 6,320 | 2,116 | 932 | 641 |
| 2015-06 | 7,010 | 2,108 | 922 | 645 |
| 2015-07 | 7,664 | 1,940 | 1,105 | 676 |
| 2015-08 | 5,843 | 1,809 | 812 | 487 |
| 2015-09 | 6,510 | 1,800 | 975 | 626 |
| 2015-10 | 6,189 | 1,758 | 794 | 509 |
| 2015-11 | 5,236 | 1,594 | 633 | 475 |
| 2015-12 | 6,596 | 1,767 | 897 | 722 |
| 2016-01 | 4,519 | 1,104 | 758 | 429 |

---

## 6. What You Deliver

* A Git repository with your compose file, your producer, your Spark job and a README. The README has:
  * how to start the environment, the producer and the job,
  * the answers to the questions of tasks 6 and 8,
  * your results for section 5,
  * your chart.
* A live demo:
  1. start from the imported collection,
  2. start the producer and the job, and show the snapshot arriving in the table,
  3. start the application, and kill and restart the producer while it runs,
  4. show one document that the application changed: in MongoDB, in Kafka and in the table,
  5. when the application is finished, show the numbers of section 5 and the chart.
