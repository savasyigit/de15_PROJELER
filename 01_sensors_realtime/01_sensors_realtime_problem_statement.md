# VBO Data Engineering Bootcamp Final Project-1: Real-Time Office Sensors

You build a real-time pipeline for the sensors of an office building with Spark and Kafka.

The project has a **common part** that everybody does, and two **branches**. You choose one branch:

* **Branch A, Dashboard:** the sensor data goes to Elasticsearch, and a Kibana dashboard shows it live.
* **Branch B, Prediction:** a machine learning model says, for every room and minute, whether somebody is in the room.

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

---

## 1. The Scenario

A university building has sensors in its rooms. Every room has five of them:

| Sensor | What it measures | Unit |
|:---|:---|:---|
| `co2` | CO2 in the air | ppm |
| `humidity` | Humidity of the air | % |
| `light` | Brightness | lux |
| `temperature` | Temperature | °C |
| `pir` | Movement (passive infrared sensor). 0 means nobody moved. | count |

The facility team of the building wants three things:

1. A clean, live stream of the sensor data that other teams can use.
2. An alert when the air in a room is bad: the average CO2 of 10 minutes is above **800 ppm**.
3. Either a live dashboard (branch A), or a model that detects people without the movement sensor (branch B). The movement sensors are expensive, and the team wants to know if the other four sensors are enough.

The stream is not clean. Messages come late, some come twice, and some are broken. Your pipeline must give the right numbers anyway.

---

## 2. The Data

The data is in the [data](data) folder. Everybody uses the same files, so everybody must get the same numbers.

The data is a part of the KETI data set of Sutardja Dai Hall, UC Berkeley (Hong, Gu, Whitehouse: *High-dimensional Time Series Clustering via Cross-Predictability*, AISTATS 2017).

### 2.1. The raw sensor files: `data/keti_raw.zip`

Unzip it in the `data` folder. You get 60 files with 7,174,569 readings: 12 rooms, 5 files per room.

```
data/KETI/413/co2.csv
data/KETI/413/humidity.csv
data/KETI/413/light.csv
data/KETI/413/pir.csv
data/KETI/413/temperature.csv
data/KETI/415/co2.csv
...
```

A file looks like this:

```
1377299101, 385.00
1377299126, 390.00
1377299130, 394.00
```

What you must know about these files:

1. There is no header. The first column is the time in **Unix seconds (UTC)**, the second is the reading. There is a **space** after the comma.
2. The room and the sensor are **not in the file**. They are in the path.
3. A room is text, not a number: one of the rooms is `656B`.
4. The sensors do not report at the same second. `pir` reports about every 10 seconds, the others about every 5 seconds. You cannot join two sensors on the time column.
5. Sensors break. A reading outside these ranges is a sensor fault and must be dropped:

   | Sensor | Valid range |
   |:---|:---|
   | `co2` | above 0 |
   | `humidity` | 0 to 100 |
   | `light` | 0 or above |
   | `temperature` | 0 to 50 |
   | `pir` | 0 to 30 |

6. The building is in Berkeley, California. The data is from 23 to 31 August 2013. In that period the local time is **UTC minus 7 hours** (`America/Los_Angeles`).

### 2.2. The stream file: `data/office_stream.csv`

This file is what the sensors send while your pipeline runs. You replay it to Kafka.

* The first line is the header `value`. Every other line is one message, 43,184 in total.
* A message is one room and one minute, as JSON:

```json
{"room": "413", "event_time": "2013-08-29T07:00:00Z", "co2": 443.83, "humidity": 51.72, "light": 4.08, "temperature": 24.03, "pir": 0.0}
```

* The messages cover the time from `2013-08-29T07:00:00Z` to `2013-08-31T18:23:00Z`. That is from Thursday midnight to Saturday 11:23 in the building.
* The file is in **arrival order**, and this is what is inside:

| What | How many |
|:---|---:|
| Different valid messages (one per room and minute) | 42,754 |
| Messages that come 1 to 4 minutes late | about 3% |
| Messages that come **3 to 6 hours** late | 120 |
| Messages that are sent a second time, a little later | 400 |
| Broken messages: JSON that is cut, no `room`, or a time in a wrong format | 30 |

Do not change this file and do not sort it.

---

## 3. Environment

* Write your **own** `docker-compose.yaml`. It has at least Spark and Kafka. Branch A adds Elasticsearch and Kibana.
* Use Spark 4 and Kafka 4 in KRaft mode (no ZooKeeper).
* Every setting must be visible in your compose file or in your `spark-submit` command. Do not hide settings in an image that you built.
* Replay the stream file with the [data-generator](https://github.com/erkansirin78/data-generator):

```commandline
python dataframe_to_kafka.py -i <path>/office_stream.csv -s '|' -t office-input -b <broker> -rst 0.005
```

  * `-s '|'` makes the whole line one column, so the JSON goes to Kafka as it is.
  * With `-rst 0.005` the replay takes about 6 minutes.

Use these Kafka topics, each with 3 partitions:

| Topic | Content |
|:---|:---|
| `office-input` | The replayed messages, as they are |
| `office-clean` | Valid messages, no duplicates |
| `office-dlq` | Broken messages |
| `office-room-10min` | One message per room and 10-minute window |
| `office-alerts` | The windows with bad air |
| `office-activity`, `office-no-activity` | Branch B only |

---

## 4. Common Part

### Task 1: The minute table (batch)

Read the raw files with Spark and build one table with **one row per room and minute**.

| Column | Content |
|:---|:---|
| `room` | From the path |
| `event_time` | The start of the minute, as a UTC timestamp |
| `co2`, `humidity`, `light`, `temperature`, `pir` | The average of the valid readings of that minute, rounded to 2 decimals |
| `movement` | `true` if at least one valid `pir` reading of that minute is above 0 |

Rules:

* Drop the sensor faults first (rule 5 of section 2.1).
* Keep only the minutes that have **all five** sensors.
* Write the table as Parquet.

Compare your table with section 7.1.

### Task 2: Topics and replay

* Create the topics of section 3.
* **Start your streaming jobs first, then start the replay.** The expected numbers are for this order, and for a run that starts with empty topics and empty checkpoints.

### Task 3: The clean stream

Write a streaming job that reads `office-input`.

* Parse the JSON with a schema that you give. Do not let Spark guess it.
* A message is **broken** if it is not valid JSON, has no `room`, or has an `event_time` that is not like `2013-08-29T07:00:00Z`.
  * Write broken messages to `office-dlq`, with their original text.
  * A broken message must never stop the job.
* Remove the duplicates: `office-clean` has one message per `room` and `event_time`.
* Use a **watermark of 10 minutes** on `event_time`. The state of your job must not grow for ever.
* Write the result to `office-clean` as JSON with the same fields as the input. The key of the message is the room.

### Task 4: Windows and alerts

Write a streaming job that reads `office-clean`.

* Calculate for every room and every **10-minute tumbling window** of `event_time`: the average CO2 (2 decimals) and the number of readings.
* Use a watermark of 10 minutes and the **append** output mode: a window is written once, when it is closed.
* Write every window to `office-room-10min`:

```json
{"room": "746", "window_start": "2013-08-29T17:10:00Z", "window_end": "2013-08-29T17:20:00Z", "avg_co2": 823.41, "readings": 10}
```

* Write the windows with `avg_co2` above 800 also to `office-alerts`.

### Task 5: Check and explain

Compare your topics with section 7.2. Then answer these questions in your README:

1. 42,754 different valid messages go in, but fewer come out of `office-clean`. Which messages are missing, and which part of your code drops them?
2. Stop everything, clean up, and this time start the replay first. Start the streaming job when the replay is finished. How many messages are in `office-clean` now? Why is the number different?
3. The last windows of every room never arrive in `office-room-10min`. Why? What would have to happen for them to arrive?
4. Your job stops in the middle of a batch and you start it again. Can `office-clean` now have a message twice? Explain with the checkpoint and the Kafka sink.

---

## 5. Branch A: Dashboard

### Task A1: Elasticsearch and Kibana

Add Elasticsearch and Kibana to your compose file.

### Task A2: From Kafka to Elasticsearch

Write a streaming job that reads `office-clean` and writes to the index `office-sensors`.

* Create the index with a **mapping that you give**: `room` is a keyword, `event_time` is a date, the readings are numbers.
* Add the field `movement` with the values `movement` (`pir` above 0) and `no_movement`.
* There is no Elasticsearch connector for Spark 4. Find another way to write, for example `foreachBatch` and the bulk API of Elasticsearch.

### Task A3: No document twice

* A message that is processed twice must not become two documents.
* Show it: when the replay is finished, stop the job, **delete its checkpoint** and start it again. The job reads the whole topic again. The number of documents must stay the same.

### Task A4: The dashboard

Build one Kibana dashboard with these eight graphs. Set the automatic refresh to a few seconds and show in your demo how the graphs change while the replay runs.

| # | Graph |
|---:|:---|
| 1 | Pie chart: share of `movement` and `no_movement` |
| 2 | Line chart: average CO2 per room |
| 3 | Tag cloud: rooms, sized by average `pir` |
| 4 | Donut or gauge: average light for `movement` and `no_movement` |
| 5 | Bar chart: average `pir` per room |
| 6 | Horizontal bar chart: average temperature for `movement` and `no_movement` |
| 7 | Area chart over time: average humidity per hour |
| 8 | Vertical bar chart: median CO2 for `movement` and `no_movement` |

Compare your index and your graphs with section 7.3.

---

## 6. Branch B: Prediction

### Task B1: Train the model (batch)

Train a model with Spark ML that predicts `movement` for one room and one minute.

* Use the minute table of task 1.
  * **Train** on the rows before `2013-08-29T07:00:00Z`.
  * **Test** on the rows from `2013-08-29T07:00:00Z` on. This is the period of the stream file.
* `pir` and `movement` are **not** features. The model must work in a room that has no movement sensor.
* You may build new features from `co2`, `humidity`, `light`, `temperature`, `room` and `event_time`. Think about the time: people follow the clock of the building, not UTC.
* Report precision, recall and F1 of the class `movement` on the test rows.
  * Accuracy alone is not enough: a model that always says "no movement" is right in 86% of the test rows and finds nobody.
  * Your model must reach an **F1 of at least 0.60** on the test rows. The reference solution reaches 0.745.
* Save the trained pipeline.

### Task B2: Predict in the stream

Write a streaming job that reads `office-clean`, loads the saved pipeline and predicts every message.

* Write the messages with predicted movement to `office-activity`, the others to `office-no-activity`.
* A message has the room, the time, the prediction and the true answer:

```json
{"room": "621", "event_time": "2013-08-29T17:12:00Z", "prediction": 1, "actual": 1}
```

* `actual` is 1 if `pir` is above 0. It is only there to check the model. The model does not see it.

### Task B3: Check the model in the stream

* Count the messages of the two topics by `actual` and `prediction`: this is the confusion matrix of the live run.
* Compare it with the test result of task B1 and with section 7.4. Explain the small difference in your README.

---

## 7. Expected Results

### 7.1. The minute table (task 1)

| | |
|:---|---:|
| Rows | 131,063 |
| Rows with `movement` | 14,462 |
| First `event_time` | 2013-08-23 23:04:00 |
| Last `event_time` | 2013-08-31 18:23:00 |
| Rows before `2013-08-29T07:00:00Z` | 88,309 (8,387 with movement) |
| Rows from `2013-08-29T07:00:00Z` on | 42,754 (6,075 with movement) |

Averages over all rows: `co2` 446.99, `humidity` 56.15, `light` 44.45, `temperature` 23.38, `pir` 2.40.

| Room | Rows | With movement | Average CO2 | Average temperature |
|:---|---:|---:|---:|---:|
| 413 | 10,923 | 252 | 485.27 | 23.94 |
| 415 | 10,923 | 660 | 508.99 | 23.25 |
| 419 | 10,909 | 773 | 489.87 | 22.99 |
| 513 | 10,923 | 959 | 353.52 | 22.53 |
| 552 | 10,923 | 1,134 | 399.00 | 22.99 |
| 564 | 10,923 | 1,395 | 308.86 | 22.78 |
| 621 | 10,924 | 2,119 | 461.55 | 25.33 |
| 656B | 10,923 | 1,889 | 456.30 | 24.30 |
| 664 | 10,922 | 1,905 | 381.85 | 23.69 |
| 719 | 10,923 | 1,169 | 431.46 | 22.75 |
| 746 | 10,924 | 1,806 | 551.40 | 22.30 |
| 776 | 10,923 | 401 | 535.87 | 23.73 |

The first rows, ordered by `event_time` and `room`:

| room | event_time | co2 | humidity | light | temperature | pir | movement |
|:---|:---|---:|---:|---:|---:|---:|:---|
| 621 | 2013-08-23 23:04:00 | 500.00 | 49.12 | 67.50 | 25.59 | 14.00 | true |
| 746 | 2013-08-23 23:04:00 | 633.00 | 52.84 | 29.00 | 23.06 | 21.00 | true |
| 413 | 2013-08-23 23:05:00 | 494.73 | 45.33 | 96.56 | 23.93 | 0.00 | false |
| 415 | 2013-08-23 23:05:00 | 521.67 | 51.79 | 67.20 | 23.32 | 0.00 | false |
| 419 | 2013-08-23 23:05:00 | 716.00 | 53.02 | 137.50 | 23.38 | 29.78 | true |

A single value can differ by 0.01 from yours, because the order in which Spark adds numbers is not fixed. The counts must be exact.

### 7.2. The topics (tasks 3 and 4)

When the replay is finished and your jobs have nothing left to do:

| | |
|:---|---:|
| `office-input` messages | 43,184 |
| `office-dlq` messages | 30 |
| `office-clean` messages | 42,634 |
| `office-clean` different `room` and `event_time` pairs | 42,634 |
| `office-clean` messages with `pir` above 0 | 6,059 |
| `office-room-10min` messages | 4,260 |
| `office-room-10min` sum of `readings` | 42,466 |
| `office-room-10min` windows with fewer than 10 readings | 124 |
| `office-alerts` messages | 96 |

Alerts per room:

| Room | Alerts | Highest `avg_co2` |
|:---|---:|---:|
| 746 | 21 | 992.33 |
| 664 | 18 | 936.98 |
| 552 | 16 | 1,131.01 |
| 415 | 15 | 1,180.55 |
| 419 | 14 | 1,066.42 |
| 776 | 10 | 894.90 |
| 719 | 2 | 831.83 |

### 7.3. Branch A

| | |
|:---|---:|
| Documents in `office-sensors` | 42,634 |
| Documents after the job read the whole topic a second time | 42,634 |
| `movement` | 6,059 (14.2%) |
| `no_movement` | 36,575 (85.8%) |

| | `movement` | `no_movement` |
|:---|---:|---:|
| Average light (graph 4) | 85.78 | 35.08 |
| Average temperature (graph 6) | 24.43 | 23.37 |
| Median CO2 (graph 8), approximately | 597 | 447 |

| Room | Average CO2 (graph 2) | Average `pir` (graphs 3 and 5) |
|:---|---:|---:|
| 413 | 503.36 | 0.44 |
| 415 | 526.53 | 1.66 |
| 419 | 509.48 | 1.85 |
| 513 | 364.20 | 1.30 |
| 552 | 439.05 | 4.72 |
| 564 | 336.64 | 4.56 |
| 621 | 487.15 | 5.76 |
| 656B | 458.57 | 3.38 |
| 664 | 417.67 | 5.57 |
| 719 | 445.23 | 1.96 |
| 746 | 575.63 | 4.32 |
| 776 | 559.50 | 1.65 |

Graph 7 has 60 hours. The first one (`2013-08-29T07:00:00Z`) has an average humidity of 58.75, the last one (`2013-08-31T18:00:00Z`) 56.54.

### 7.4. Branch B

These numbers must be the same for everybody:

| | |
|:---|---:|
| Train rows | 88,309 (8,387 with movement) |
| Test rows | 42,754 (6,075 with movement) |
| `office-activity` + `office-no-activity` messages | 42,634 |
| Messages with `actual` = 1 | 6,059 |

These numbers are of the reference solution. Yours are different, because your model is different:

| | Test rows (batch) | Live run (stream) |
|:---|---:|---:|
| True positives | 4,875 | 4,862 |
| False positives | 2,131 | 2,125 |
| False negatives | 1,200 | 1,197 |
| True negatives | 34,548 | 34,450 |
| Precision | 0.696 | 0.696 |
| Recall | 0.802 | 0.802 |
| F1 | 0.745 | 0.745 |
| `office-activity` messages | | 6,987 |
| `office-no-activity` messages | | 35,647 |

---

## 8. What You Deliver

* A Git repository with your compose file, your jobs and a README. The README has:
  * how to start the environment and the jobs,
  * the answers to the questions of task 5, and of task B3 if you chose branch B,
  * your results for section 7.
* A live demo:
  1. start from empty topics,
  2. start your streaming jobs, then the replay,
  3. show the topics filling, the broken messages in `office-dlq` and the alerts,
  4. branch A: show the dashboard changing; branch B: show the two topics and the confusion matrix,
  5. when the replay is finished, show the numbers of section 7.
