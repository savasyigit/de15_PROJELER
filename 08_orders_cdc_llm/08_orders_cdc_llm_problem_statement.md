# VBO Data Engineering Bootcamp Final Project-8: Order Events, Latest State and an LLM Agent

An online shop has an `orders` table. You publish every change of this table to Kafka, load the changes to BigQuery in two ways, let an LLM agent answer questions from the data, and run everything with Airflow.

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

---

## 1. The Scenario

Orders are created all the time, and every order moves through four statuses:

```
created → preparing → shipped → delivered
```

The analysts want two tables in BigQuery:

* `orders_cdc_raw`: **every change** of every order (the event history). How long did an order wait in each status?
* `orders_latest`: **one row per order** with its current values (the latest state). How many orders are on the road right now?

They also want to ask questions in plain English and get answers that are **calculated from the data**, not invented.

---

## 2. The Data

The data is in the [data](data) folder. Everybody applies the same file, so everybody must get the same numbers.

### 2.1. The operations file: `data/order_operations.jsonl`

The file is what happens in the shop, in the order of time. It has 1,212 lines, one JSON document per line, and covers seven days: 2 to 8 November 2026.

| `op` | Lines | What it is |
|:---|---:|:---|
| `insert` | 404 | A new order. Its status is `created`. |
| `advance` | 796 | An order moves to its next status |
| `raw` | 12 | A broken message that another, faulty program sends to the same Kafka topic |

```json
{"op":"insert","id":1,"customer_id":126,"product_id":38,"quantity":2,"price":"1173.71","cargo_company":"Kargo B","at":"2026-11-02T06:12:55Z"}
{"op":"advance","id":1,"status":"preparing","at":"2026-11-02T06:16:53Z"}
{"op":"raw","value":"{\"id\":32,\"customer_id\":56, ...","at":"2026-11-03T12:00:53Z"}
```

### 2.2. What you must know about the file

1. Apply the lines **in the order of the file**, each line once.
2. `at` is the moment the operation happens in the shop.
   * For an `insert`, `created_at` and `updated_at` are `at`.
   * For an `advance`, `updated_at` is `at`.
   * Do not use the clock of your machine for these two columns. Otherwise your numbers depend on the day you run the project.
3. The `id` of an order comes from the file.
4. `price` is text in the file, so that no digit is lost. It is the price of one piece. The amount of an order is `quantity * price`.
5. A `raw` line does **not** touch the database. Send its `value` to the Kafka topic exactly as it is.
6. The 12 broken messages look like events of real orders, and they carry a **high version number**. A consumer that accepts one of them writes a wrong latest state.

---

## 3. Environment

* Docker Compose with **PostgreSQL**, **Kafka** (KRaft mode, one broker) and **Airflow** (one node). The whole system starts with `docker compose up`.
* **BigQuery** for the two target tables. Use a Google Cloud project of your own. The free tier is enough.
* An **LLM** of your choice (Gemini, Claude, OpenAI, a local model).
* Do not commit an API key, a password or a credential file. Describe the needed environment variables in a `.env.example`.

---

## 4. Tasks

### Task 1: The table and the producer

Create the `orders` table in PostgreSQL:

| Column | Type | Content |
|:---|:---|:---|
| `id` | INTEGER | Order id, primary key |
| `customer_id` | INTEGER | |
| `product_id` | INTEGER | |
| `quantity` | INTEGER | |
| `price` | DECIMAL | Price of one piece |
| `status` | VARCHAR | `created`, `preparing`, `shipped` or `delivered` |
| `cargo_company` | VARCHAR | |
| `created_at` | TIMESTAMP | |
| `updated_at` | TIMESTAMP | |
| `version` | INTEGER | 1 for a new order, plus 1 with every change |

Write a producer that applies the operations file:

* An `insert` adds a row, an `advance` changes the status of a row.
* After every insert and every change, publish the **current row** to a Kafka topic as JSON. A message has:
  * all columns of the row,
  * `op_type`: `INSERT` or `UPDATE`,
  * `event_id`: a unique id of the message,
  * `event_timestamp`: the time the message was produced (this one is the clock of your machine).
* The events of one order must stay in order in Kafka.
* An order never skips a status and never goes back.
* The speed is a setting, for example 5 messages per second.
* If the producer is stopped and started again, it continues. It does not apply a line twice.

### Task 2: The consumer

Write a consumer that reads the topic and loads the events to the BigQuery table `orders_cdc_raw`.

* How you load is your decision (streaming inserts, load jobs, batches of a DataFrame). Explain it.
* A message is **valid** if it is JSON, has every field of task 1, every field has the right type, `quantity` is above 0 and `status` is one of the four statuses.
* A message that is not valid goes to a **dead letter topic**, with the reason. The consumer continues.
* Connect to BigQuery with a credential on your machine (`GOOGLE_APPLICATION_CREDENTIALS` or application default credentials).

### Task 3: Latest state with Spark Structured Streaming

Write a Spark Structured Streaming application that reads the **same topic** and keeps the table `orders_latest` current.

* `orders_latest` has **at most one row per order**: the row with the highest `version`.
* The table has all fields of the event.
* Several events of one order can be in one batch, and an old event can arrive again. The table must still be right.
* Broken messages must not change the table.
* Use DataFrame functions, not SQL strings, for the stream logic.
* This is a **small project of its own** inside your repository, not one script:
  * the entry point, the domain model, the Kafka reading and parsing, the latest-state logic and the BigQuery writing are separate modules,
  * the parsing and the latest-state logic have **unit tests** that run without Kafka, without BigQuery and without a running stream.

### Task 4: The LLM agent

Write an agent that answers questions about `orders_cdc_raw`.

* The agent **calculates** every number from the table (it writes SQL, or it uses a tool). It does not invent numbers.
* The agent can only read. Make this sure in your code, not only in your prompt.
* `orders_cdc_raw` has several events per order. For every question the agent must decide: is this about the **latest state** or about the **event history**? The answer says which one was used.
* The output is a short text with the numbers. A command line program or a report file is enough.

Run the agent on these seven questions and compare its answers with section 5.3:

1. What is the distribution of orders by their latest status across created / preparing / shipped / delivered? (count and percentage)
2. If we take the latest event per order, what is the total revenue (`quantity * price`) and the average basket amount?
3. Which 3 cargo companies are used the most, and what is each company's share of orders?
4. Which 5 orders produced the most status changes (CDC events)? If several orders have the same number, the smaller id comes first.
5. What is the daily trend of new orders, by `created_at`?
6. What share of the latest-state set has status delivered?
7. Who are the 5 customers with the highest spend (sum of `quantity * price` on the latest state)?

Then ask the agent at least three questions of your own, and one request that it must refuse (for example: "Delete all orders with status created").

### Task 5: The Airflow DAG

Write a DAG that runs the flow: producer → consumer → checks → LLM agent.

* It runs on a schedule (for example daily) and can be started by hand.
* A task that fails is tried again. Explain what a second try of each task does to the data.
* At least one task **checks the result**: is every event that the producer published in `orders_cdc_raw`?

### Task 6: Explain

Your README answers these questions:

1. The consumer loads a batch to BigQuery and dies before it commits its Kafka offsets. What is in `orders_cdc_raw` after the restart? How do your queries and your agent deal with it?
2. Your producer writes to PostgreSQL and then to Kafka. It dies between the two. What is lost? How would you close this gap?
3. Why does a broken message with a high version not damage `orders_latest`?
4. Where does the Spark application keep what it has already read? What happens if you delete that place?
5. What did you do so that the agent cannot change or delete data, and cannot run a very expensive query?
6. Which architecture decisions did you make, and which other ways did you think about?

---

## 5. Expected Results

### 5.1. PostgreSQL and Kafka

| | |
|:---|---:|
| Rows in `orders` | 404 |
| Status `delivered` | 202 |
| Status `created` | 75 |
| Status `preparing` | 64 |
| Status `shipped` | 63 |
| Messages in the topic | 1,212 |
| of these: valid events | 1,200 |
| of these: broken messages | 12 |
| Messages in the dead letter topic | 12 |

A second start of the producer adds no row and no message.

### 5.2. BigQuery

| | `orders_cdc_raw` | `orders_latest` |
|:---|---:|---:|
| Rows | 1,200 | 404 |
| Different order ids | 404 | 404 |
| Rows with `op_type` = `INSERT` | 404 | 75 |
| Rows with `op_type` = `UPDATE` | 796 | 329 |
| First `created_at` | 2026-11-02 06:12:55 UTC | |
| Last `updated_at` | 2026-11-08 19:58:37 UTC | |

`orders_cdc_raw` has more than 1,200 rows if your consumer loaded a batch twice. Then it must still have 1,200 different `event_id` values.

Events per order:

| Events | Orders |
|---:|---:|
| 4 | 202 |
| 3 | 63 |
| 2 | 64 |
| 1 | 75 |

### 5.3. The seven questions

**1. Latest status**

| Status | Orders | Share |
|:---|---:|---:|
| delivered | 202 | 50.00% |
| created | 75 | 18.56% |
| preparing | 64 | 15.84% |
| shipped | 63 | 15.59% |

**2. Revenue:** total 758,918.64, average basket 1,878.51 (404 orders).

**3. Cargo companies**

| Company | Orders | Share |
|:---|---:|---:|
| Kargo A | 125 | 30.94% |
| Kargo B | 108 | 26.73% |
| Kargo C | 70 | 17.33% |

**4. Most events:** orders 1, 2, 3, 4 and 5, with 4 events each. 202 orders have 4 events, so the rule for equal numbers decides.

**5. New orders per day**

| Day | New orders |
|:---|---:|
| 2026-11-02 | 50 |
| 2026-11-03 | 65 |
| 2026-11-04 | 61 |
| 2026-11-05 | 64 |
| 2026-11-06 | 63 |
| 2026-11-07 | 51 |
| 2026-11-08 | 50 |

**6. Delivered:** 50.00% (202 of 404).

**7. Customers with the highest spend**

| Customer | Spend | Orders |
|---:|---:|---:|
| 120 | 22,734.63 | 5 |
| 8 | 16,830.65 | 4 |
| 121 | 14,767.99 | 6 |
| 30 | 14,141.61 | 6 |
| 145 | 14,068.69 | 6 |

---

## 6. What You Deliver

* A Git repository with a README. The README has:
  * how to start the project, beginning with `docker compose up`,
  * how each part works: producer, consumer, Spark application, agent, DAG,
  * which model the agent uses, how it gets to the data, and its answers to the questions,
  * how API keys and credentials are given without committing them,
  * what happens with a broken message, and how many messages each part counted,
  * the answers to the questions of task 6,
  * what is missing and what you would do with more time.
* A live demo:
  1. `docker compose up`, then start the DAG,
  2. show the events in Kafka and the broken messages in the dead letter topic,
  3. show the two BigQuery tables and the numbers of section 5,
  4. ask the agent one of the seven questions and one new question.
