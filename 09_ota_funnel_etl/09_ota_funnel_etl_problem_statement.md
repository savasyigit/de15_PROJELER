# VBO Data Engineering Bootcamp Final Project-9: Funnel Logs ETL of an Online Travel Agency

An online travel agency (OTA) collects what its visitors do: search, look at a hotel, reserve, pay. The logs arrive as one Parquet file per day. You build the daily pipeline that validates these logs, normalizes them and keeps two targets current: BigQuery and MySQL.

```
 GCS bucket                         your Python package                         targets
 ----------                         -------------------                         -------
 dt=2025-09-02/*.parquet                                                    +--> BigQuery
 dt=2025-09-03/*.parquet   --->   read --> validate --> normalize --> load -+
 ...                                          |                             +--> MySQL
                                              +--> rejected rows

 Airflow: one run per day, backfill, one load task per target, a check that both targets are equal
```

---

## 1. The Scenario

The analysts use BigQuery, and the customer service application uses MySQL. Both need the same clean data, every day.

The difficult part is not the first load. It is what comes afterwards:

* **Late events.** An event of Monday can be in the file of Wednesday.
* **Updated events.** A payment is `pending` on Monday. On Tuesday the same event comes again, now with `success`.
* **Repeated events.** The same row is sent twice.
* **Runs that are repeated.** A day fails and is run again. An old day is loaded again after a fix.

Whatever happens, the two targets must end with the same, correct rows.

---

## 2. The Data

The data is in the [data](data) folder. Everybody uses the same files, so everybody must get the same numbers. The data is synthetic: no real person, hotel or IP address is in it.

### 2.1. The files

```
data/raw/ota_funnel/dt=2025-09-02/funnel_events.parquet
data/raw/ota_funnel/dt=2025-09-03/funnel_events.parquet
...
data/raw/ota_funnel/dt=2025-09-11/funnel_events.parquet
```

* Ten files, 117,283 rows.
* **The date of the folder is the day the rows arrived**, not the day of the events.
* One row is one event: one page that a visitor opened.

### 2.2. The columns

| Column | Type in the file | Content |
|:---|:---|:---|
| `request_id` | text | The id of the event. One event has one `request_id`. |
| `funnel_id` | text | One journey of a visitor: from the search to the payment |
| `session_id` | text | The browser session |
| `user_id` | number (float) | The visitor. Empty for visitors who are not logged in. |
| `subscriber_id` | number (float) | The customer id of the marketing system |
| `user_agent` | text | Browser and operating system |
| `device_type` | text | `mobile`, `desktop` or `tablet` |
| `ip_address` | text | IP address of the visitor |
| `timestamp` | timestamp | When the event happened (UTC) |
| `page_name` | text | The step: `search`, `detail_search`, `reservation`, `payment` or `thank_you` |
| `has_email_contact_permission` | text | `yes`, `no` or empty |
| `has_phone_contact_permission` | text | `yes`, `no` or empty |
| `hotel_id` | number | |
| `hotel_name` | text | Not on every page |
| `hotel_rating` | number | The rating that was shown on the page |
| `hotel_price` | text | The price that was shown, with a decimal comma: `93,71` |
| `currency` | text | `EUR`, `TRY` or `USD` |
| `country` | text | Country of the visitor |
| `utm_source` | text | Where the visitor came from |
| `search_query`, `num_guests`, `destination_id` | | Only on the page `search` |
| `selected_room_id`, `nights`, `price_per_night` | | Only on the page `reservation` |
| `payment_status` | text | Only on the page `payment`: `pending`, `success` or `failed` |
| `confirmation_number` | text | Only on the page `thank_you` |
| `updated_at` | timestamp | When this version of the event was written (UTC) |

### 2.3. What you must know about the files

1. **Late events:** about 3% of the events arrive 1 to 3 days after they happened. They are in a later file.
2. **Updated events:** 2,622 payment events come a second time, one or two days later. The `request_id` and the `timestamp` are the same, `payment_status` is now `success` or `failed`, and **`updated_at` is newer**.
3. **The newer version wins.** Of two rows with the same `request_id`, the row with the newest `updated_at` is the true one. This is also true when the older row arrives later.
4. **Repeated rows:** about 1% of the rows are in the files twice, in the same file or in the file of the next day.
5. **Renamed hotels:** three hotels get a new name during the ten days. Late events can still carry the old name.
6. **Broken rows:** 24 rows are broken (section 4, task 2).
7. Numbers with empty values are stored as floats: `user_id` 3009 is `3009.0` in the file.
8. An IP address is personal data. It must not be in your targets as it is.

---

## 3. Environment

* **Google Cloud:** a bucket in GCS for the files and a data set in BigQuery. Use a project of your own. The free tier is enough.
* **MySQL** and **Airflow** with Docker Compose.
* **Python** for the pipeline.
* Do not write a password, a key or a project id in your code. Settings come from environment variables. No credential file goes to Git, not even once: the history of Git keeps it.

Upload the `raw` folder to your bucket with the same layout:

```commandline
gcloud storage cp -r data/raw gs://<your-bucket>/
```

---

## 4. Tasks

### Task 1: Read one day

* Your pipeline gets a day and reads the file of **that day**: `gs://<bucket>/raw/ota_funnel/dt=<day>/`.
* If the day has no file, the run fails. It does not finish with zero rows.

### Task 2: Validate

Check every row before anything is written to a target. A row is **rejected** if:

| Rule |
|:---|
| `request_id`, `funnel_id`, `timestamp`, `page_name` or `updated_at` is empty |
| `page_name` is not one of the five pages |
| `hotel_price` is negative |
| `nights` is filled and below 1 |

* A rejected row is not loaded. It goes to a table `rejected_events` with the **reason** and the **day of its file**, so that somebody can look at it later.
* One bad row does not stop the day.
* A file that does not have the expected columns is not a bad row. It stops the run.

### Task 3: Normalize

Build these tables. You may add columns.

**`fact_funnel_events`**: one row per event. The key is `request_id`.

| Column | Type | From |
|:---|:---|:---|
| `request_id`, `funnel_id`, `session_id` | text | |
| `user_id`, `subscriber_id`, `hotel_id`, `num_guests`, `destination_id`, `selected_room_id`, `nights` | integer | Not floats |
| `event_time` | timestamp (UTC) | `timestamp` |
| `event_date` | date | The day of `event_time` |
| `page_name`, `device_type`, `user_agent`, `country`, `currency`, `utm_source`, `search_query`, `payment_status`, `confirmation_number` | text | |
| `has_email_permission`, `has_phone_permission` | boolean | `yes` / `no` / empty |
| `hotel_rating` | float | |
| `hotel_price`, `price_per_night` | exact decimal, 2 digits | `93,71` becomes 93.71 |
| `ip_hash` | text | A hash of `ip_address`. The address itself is not stored. |
| `updated_at` | timestamp (UTC) | |

**`dim_hotel`**: one row per hotel. The key is `hotel_id`.

| Column | Content |
|:---|:---|
| `hotel_id` | |
| `hotel_name` | The **current** name: the name of the newest event (by `updated_at`) that has a name |
| `updated_at` | The `updated_at` of that event |

`hotel_name` is not a column of the fact table.

### Task 4: Load to BigQuery and to MySQL

* Both targets have the three tables: `fact_funnel_events`, `dim_hotel`, `rejected_events`.
* **A row replaces the stored row only if it is newer** (`updated_at`). A new `request_id` is inserted.
* Loading the same file twice changes nothing.
* Loading an old file after a new one changes nothing that is newer.
* The rejected rows of a file are **replaced** when the file is loaded again, not added a second time.
* In BigQuery, `fact_funnel_events` is partitioned by `event_date`. Your load must not scan the whole table for one day.
* Do not load row by row. Explain in your README how you load each target and why.

### Task 5: The code

Write a Python **package**, not a notebook and not one long script.

* Reading, validating, transforming and loading are separate classes or modules.
* The source and the target are behind an abstraction: the pipeline does not know whether it writes to BigQuery or to MySQL. A third target can be added without changing the pipeline.
* The package has a command line: one command loads one day.

### Task 6: The Airflow DAG

* One run loads one day. The day comes from Airflow (the logical date or the data interval), not from the clock.
* The run for a day starts when that day is over.
* **Backfill:** when the DAG is switched on, it loads all ten days. A single day can be run again.
* **One load task per target.** If BigQuery fails and MySQL works, only BigQuery is tried again.
* A last task **compares the two targets** and fails the run if they are not equal.
* A failed task is tried again.

### Task 7: Tests

* Unit tests for validation, transformation and the load logic. They run without a cloud account and without Docker.
* At least one test for each of these cases: a late event, an updated event, a row that is sent twice, a file that is loaded twice, files that are loaded in the wrong order.
* The tests run automatically on every push (GitHub Actions). The workflow file must be in `.github/workflows` at the **root** of your repository, or GitHub does not run it.

### Task 8: Prove it

1. Load the ten days in order. Compare with section 5.
2. Load the day `2025-09-05` again. Nothing changes.
3. Empty both targets and load the ten days **from the last day to the first**. The result is the same as in step 1.
4. Measure how long one day takes for each target, and write it in your README.

### Task 9: Explain

Answer in your README:

1. An event of 2 September arrives in the file of 5 September. Which rows of which tables change, and which partitions of BigQuery are read?
2. Why is the newer version chosen with `updated_at` of the source and not with the time of your load? Give an example where the load time gives a wrong result.
3. Your load to BigQuery works, and your load to MySQL fails in the middle. What is in MySQL now? What happens on the next try?
4. When should a bad row stop the whole day, and when should it only go to `rejected_events`?
5. The files grow to 5 million rows a day. What breaks first in your solution, and what would you change?
6. `dim_hotel` keeps only the current name. What would you have to change to keep the history of the names?

---

## 5. Expected Results

### 5.1. Per file

| File | Rows | Rejected | Valid rows | Different events | of these: late | of these: updated versions |
|:---|---:|---:|---:|---:|---:|---:|
| 2025-09-02 | 10,846 | 1 | 10,845 | 10,771 | 0 | 0 |
| 2025-09-03 | 11,337 | 5 | 11,332 | 11,256 | 137 | 138 |
| 2025-09-04 | 11,745 | 1 | 11,744 | 11,661 | 236 | 338 |
| 2025-09-05 | 12,184 | 4 | 12,180 | 12,076 | 370 | 333 |
| 2025-09-06 | 11,668 | 1 | 11,667 | 11,600 | 383 | 335 |
| 2025-09-07 | 11,691 | 0 | 11,691 | 11,614 | 405 | 367 |
| 2025-09-08 | 12,037 | 5 | 12,032 | 11,930 | 358 | 326 |
| 2025-09-09 | 11,900 | 4 | 11,896 | 11,799 | 380 | 321 |
| 2025-09-10 | 12,124 | 3 | 12,121 | 12,038 | 248 | 322 |
| 2025-09-11 | 11,751 | 0 | 11,751 | 11,627 | 161 | 151 |

"Different events" is the number of different `request_id` values among the valid rows of the file.

Rejected rows by reason:

| Reason | Rows |
|:---|---:|
| `request_id` is empty | 6 |
| `timestamp` is empty | 6 |
| `page_name` is unknown | 6 |
| `hotel_price` is negative | 6 |

### 5.2. Both targets after the first three files (2, 3 and 4 September)

| | |
|:---|---:|
| `fact_funnel_events` rows | 33,161 |
| `rejected_events` rows | 7 |
| Events of 2025-09-02 | 10,996 |
| Events of 2025-09-03 | 11,076 |
| Events of 2025-09-04 | 11,089 |
| Payments `success` / `failed` / `pending` | 1,957 / 1,616 / 1,146 |

### 5.3. Both targets after all ten files

| | |
|:---|---:|
| `fact_funnel_events` rows | 113,477 |
| Different `funnel_id` | 32,364 |
| `dim_hotel` rows | 101 |
| `rejected_events` rows | 24 |
| Newest `updated_at` | 2025-09-11 12:30:02.777720 |
| Rows without `user_id` | 42 |
| Different `ip_hash` values | 32,364 |

| `event_date` | Events |
|:---|---:|
| 2025-09-02 | 11,093 |
| 2025-09-03 | 11,307 |
| 2025-09-04 | 11,434 |
| 2025-09-05 | 11,746 |
| 2025-09-06 | 11,231 |
| 2025-09-07 | 11,175 |
| 2025-09-08 | 11,604 |
| 2025-09-09 | 11,103 |
| 2025-09-10 | 11,469 |
| 2025-09-11 | 11,315 |

Compare the first three days with section 5.2: the late events filled them up.

| `payment_status` | Events |
|:---|---:|
| success | 7,313 |
| failed | 6,101 |
| pending | 2,825 |

The funnel: how many journeys reached each step.

| Step | Journeys |
|:---|---:|
| search | 32,364 |
| detail_search | 32,364 |
| reservation | 24,383 |
| payment | 16,239 |
| thank_you | 8,127 |

The renamed hotels in `dim_hotel`:

| `hotel_id` | `hotel_name` |
|---:|:---|
| 117 | Grand Hotel_117 |
| 142 | Hotel_142 Resort and Spa |
| 188 | Hotel_188 City Center |

The booked value of the journeys with a successful payment (`nights * price_per_night` of the reservation event, joined to the payment event of the same `funnel_id`):

| Currency | Journeys | Booked value |
|:---|---:|---:|
| EUR | 2,406 | 662,938.84 |
| TRY | 2,428 | 655,263.77 |
| USD | 2,479 | 689,778.84 |

The numbers of this section do not change when a file is loaded again, and they do not depend on the order of the files.

---

## 6. What You Deliver

* A Git repository with your package, your DAG, your tests and a README. The README has:
  * how to start the project and how to load one day,
  * the architecture: your classes and what each one does,
  * how late and updated events are handled,
  * how each target is loaded,
  * your test strategy,
  * the answers to the questions of task 9, and the times of task 8,
  * your results for section 5.
* A live demo:
  1. switch on the DAG and show the backfill of the ten days,
  2. show the same numbers in BigQuery and in MySQL,
  3. show one payment that changed from `pending` to `success`, and the rejected rows with their reasons,
  4. run one day again and show that nothing changed.
