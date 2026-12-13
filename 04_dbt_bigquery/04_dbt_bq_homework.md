# VBO Data Engineering Bootcamp Final Project-4: Analytics Engineering with dbt Core and BigQuery

You build the data warehouse of an online sports shop on BigQuery with dbt Core.

The shop sends its data in two loads. After each load you run dbt, and your numbers must match the numbers in this document. The second load is where the work is: it brings new orders, old orders that changed, customers who moved and products with a new price.

```
 CSV exports          BigQuery               dbt Core                                BigQuery
 -----------          --------               --------                                --------
 day1/*.csv   --->    retail_raw    --->     staging  --> snapshots --> marts  --->  retail_marts
 day2/*.csv           (raw tables)           (views)      (history)     (star schema)
```

---

## 1. The Scenario

The analysts of the shop ask questions like these:

* How much revenue did we make per month and per department?
* Which states bring the most revenue?
* Which products sell best?

The shop database is built for the web site, not for reports. It also keeps only the **current** state: when a customer moves, the old address is gone, and when a price changes, the old price is gone. The analysts need the history, because a July order must be counted in the state where the customer lived in July.

Your job is a star schema that keeps this history, loads only what is new, and proves with tests that it is correct.

**Revenue** in this project always means: the sum of the order item totals of the orders with status `COMPLETE` or `CLOSED`.

---

## 2. The Data

The data is in the [data](data) folder. Everybody loads the same files, so everybody must get the same numbers.

### 2.1. The two exports

| Folder | Export time | Content |
|:---|:---|:---|
| `data/day1` | 1 July 2014, 00:00 | Everything up to 30 June 2014 |
| `data/day2` | 25 July 2014, 00:00 | What happened from 1 July to 24 July 2014 |

| File | day1 rows | day2 rows | How it is exported | How you load it |
|:---|---:|---:|:---|:---|
| `departments.csv` | 6 | - | Full export, never changes | Load once |
| `categories.csv` | 58 | - | Full export, never changes | Load once |
| `products.csv` | 1,345 | 1,345 | **Full export** of the current state | **Replace** the raw table |
| `customers.csv` | 12,435 | 12,435 | **Full export** of the current state | **Replace** the raw table |
| `orders.csv` | 64,415 | 5,268 | Only the orders that are **new or changed** since the last export | **Append** to the raw table |
| `order_items.csv` | 160,934 | 11,264 | Only the items of the new orders | **Append** to the raw table |

The first line of each file is the header.

### 2.2. Columns

| File | Columns |
|:---|:---|
| `departments.csv` | departmentId, departmentName |
| `categories.csv` | categoryId, categoryDepartmentId, categoryName |
| `products.csv` | productId, productCategoryId, productName, productDescription, productPrice, productImage, productUpdatedAt |
| `customers.csv` | customerId, customerFName, customerLName, customerEmail, customerPassword, customerStreet, customerCity, customerState, customerZipcode, customerUpdatedAt |
| `orders.csv` | orderId, orderDate, orderCustomerId, orderStatus, orderUpdatedAt |
| `order_items.csv` | orderItemName, orderItemOrderId, orderItemProductId, orderItemQuantity, orderItemSubTotal, orderItemProductPrice |

### 2.3. What you must know about the data

1. `orderItemName` is the **id** of the order item. The column name is wrong in the source system.
2. `customerZipcode` is text. Many zip codes start with zero, for example `00725`. If BigQuery detects the type itself, it makes the column an integer and the zeros are lost.
3. `orderDate` has no time part. It is always `00:00:00`.
4. `customerUpdatedAt` and `productUpdatedAt` are the time of the last change of the row. Every row of day 1 has `2013-07-01 00:00:00`, the day the shop went live. A row that changed has the time of the change, always at `00:00:00`.
5. `orderUpdatedAt` is the time of the last status change of the order.
6. After day 2 the raw `orders` table has **two rows for 800 orders**: the row of day 1 with the old status, and the row of day 2 with the new status. The row with the newest `orderUpdatedAt` is the true one.
7. Order items never change. An item is sold at the product price that was valid on the order date.
8. 11,452 orders have no order items. This is not a mistake of yours.
9. Some products point to a category that does not exist, and some categories point to a department that does not exist. You cannot fix the source. These products must stay in your product dimension with the category or department name `Unknown`.
10. `customerEmail` and `customerPassword` are personal data. They must not go further than the raw layer.

### 2.4. What happens in day 2

* 4,468 new orders with 11,264 order items.
* 800 orders of June 2014 changed their status, for example from `PENDING_PAYMENT` to `COMPLETE`.
* 300 customers moved to another state.
* 15 products have a new price. Items ordered on or after the day of the change have the new price.

---

## 3. Environment

* A Google Cloud project with BigQuery.
  * **The BigQuery sandbox is not enough.** The sandbox does not run DML statements, and both snapshots and incremental models need DML (`MERGE`). Use a project with a billing account. The free trial is enough: the whole project processes a few megabytes.
* dbt Core 1.10 or newer with the `dbt-bigquery` adapter, on your local machine or VM.
* The `dbt_utils` package.
* A Git repository for your dbt project.

Use these data set names, so that the numbers of everybody can be checked in the same way:

| Data set | Content |
|:---|:---|
| `retail_raw` | The raw tables. You load them, dbt only reads them. |
| `retail_staging` | Staging models |
| `retail_snapshots` | Snapshots |
| `retail_marts` | The star schema |

Do not write your project id, a key file or a password in a file that goes to Git.

---

## 4. Tasks

### Task 1: Load day 1

* Create the data set `retail_raw` and load the six files of `data/day1` into six tables with the same names as the files.
* Give the column types yourself. Do not let BigQuery detect them (see rule 2 of section 2.3).
* You may use the console or the `bq` command. dbt seeds are not allowed for this: raw data does not come from the dbt project.

### Task 2: Sources and staging

* Define the six raw tables as dbt **sources**.
* Write one staging model per raw table, materialized as a **view**:
  * rename the columns to `snake_case` and give `orderItemName` its real name,
  * `order_date` is a `DATE`,
  * `stg_orders` has **one row per order**, the newest one (rule 6),
  * `stg_order_items` has one row per order item, even if somebody loads a file twice,
  * no email and no password.
* No model after the staging layer reads a source directly.

### Task 3: History with snapshots

* Keep the history of `customers` and `products` with **dbt snapshots**.
* Use the **timestamp** strategy with the updated-at column. Then the start of a version is the time of the change in the shop, not the time you ran dbt, and your results do not depend on when you work.

### Task 4: The star schema

Build these four tables in `retail_marts`. You may add columns, but these names must exist.

| Table | Grain | Required columns |
|:---|:---|:---|
| `dim_customer` | One row per **version** of a customer (SCD Type 2) | `customer_key`, `customer_id`, `first_name`, `last_name`, `city`, `state`, `zipcode`, `valid_from`, `valid_to`, `is_current` |
| `dim_product` | One row per **version** of a product (SCD Type 2) | `product_key`, `product_id`, `product_name`, `price`, `category_name`, `department_name`, `valid_from`, `valid_to`, `is_current` |
| `dim_date` | One row per day, from 2013-07-01 to 2014-12-31 | `date_day`, `year`, `month`, `year_month` (like `2014-07`), `day_name`, `is_weekend` (Saturday and Sunday) |
| `fct_order_items` | One row per order item | `order_item_id`, `order_id`, `order_date`, `order_status`, `customer_key`, `product_key`, `quantity`, `unit_price`, `line_total` |

Rules:

* `customer_key` and `product_key` are surrogate keys of the **version**.
* A fact row points to the customer version and the product version that were valid **on the order date**: `valid_from <= order date < valid_to`. The current version has no `valid_to`.
* `fct_order_items` is an **incremental** model:
  * a normal run reads only the orders that are new or changed since the last run,
  * a changed order **updates** its rows in the fact table, it does not add new ones,
  * the table is **partitioned by month** of `order_date`.

### Task 5: Tests

Your project must have at least these tests, and `dbt build` must finish without an error.

* `unique` and `not_null` on the key of every staging model and every mart table.
* `relationships` from the fact table to the three dimensions.
* `accepted_values` on the order status.
* A test that shows that zip codes kept their leading zeros.
* The broken references of rule 9: test them on the sources, and decide what the test does. A test that you delete or that is always red is not a decision. Explain yours in the README.
* Three **singular** tests:
  1. `line_total` is `quantity` x `unit_price`,
  2. the `unit_price` of every fact row is the `price` of the product version it points to,
  3. every customer has exactly one current version.
* One **unit test** for the logic of `stg_orders`: an order with two raw rows comes out once, with the newest status.

### Task 6: Run 1 and checkpoint

* Run `dbt build`.
* Write the six queries of section 5 in the `analyses` folder and compare your results with the column **After run 1**.

### Task 7: Load day 2, run 2 and checkpoint

* Load `data/day2`: **replace** `customers` and `products`, **append** `orders` and `order_items`.
* Run `dbt build` again. Do **not** use `--full-refresh`.
* Compare your results with the column **After run 2**.

The order matters. If you load day 2 before your first `dbt build`, the snapshots never see the old addresses and prices, and the history is lost.

### Task 8: Show that the pipeline is safe to repeat

Do these three things one after the other. After each of them, all the numbers of **After run 2** must stay the same.

1. Run `dbt build` once more, with no new data.
2. Load `data/day2/orders.csv` and `data/day2/order_items.csv` a second time (append), then run `dbt build`.
3. Run `dbt build --full-refresh`.

Answer in your README: why does `--full-refresh` not destroy the history in the snapshots? What would happen if you dropped the data set `retail_snapshots`?

### Task 9: What does partitioning save?

* Create a copy of the fact table without partitions, for example `retail_marts.fct_order_items_flat`.
* Run the same query on both tables: the revenue of June 2014, filtered on `order_date`.
* Write the **bytes processed** of both queries in your README and explain the difference. A dry run is enough to see the bytes.

### Task 10: Documentation

* Give every mart table and its key columns a description.
* Run `dbt docs generate` and `dbt docs serve`, and show the lineage graph in your presentation.

### Bonus: CI

* On every pull request, GitHub Actions builds the staging layer and runs its tests in a separate data set, for example `retail_ci_staging`.
* Explain in your README why the CI job cannot simply build the snapshots and the marts in an empty data set and expect the tests to pass.

---

## 5. Expected Results

### 5.1. Row counts

| | After run 1 | After run 2 |
|:---|---:|---:|
| `stg_orders` | 64,415 | 68,883 |
| `stg_order_items` | 160,934 | 172,198 |
| `dim_customer` | 12,435 | 12,735 |
| `dim_customer` where `is_current` | 12,435 | 12,435 |
| `dim_product` | 1,345 | 1,360 |
| `dim_product` where `is_current` and `category_name = 'Unknown'` | 24 | 24 |
| `dim_product` where `is_current` and `department_name = 'Unknown'` | 264 | 264 |
| `dim_date` | 549 | 549 |
| `fct_order_items` | 160,934 | 172,198 |
| Distinct orders in `fct_order_items` | 53,659 | 57,431 |
| Orders without items (in `stg_orders`, not in the fact table) | 10,756 | 11,452 |

### 5.2. Q1: Revenue per month

| Month | Orders, run 1 | Revenue, run 1 | Orders, run 2 | Revenue, run 2 |
|:---|---:|---:|---:|---:|
| 2013-07 | 564 | 333,465.45 | 564 | 333,465.45 |
| 2013-08 | 2,073 | 1,221,828.90 | 2,073 | 1,221,828.90 |
| 2013-09 | 2,167 | 1,302,255.80 | 2,167 | 1,302,255.80 |
| 2013-10 | 1,996 | 1,171,686.92 | 1,996 | 1,171,686.92 |
| 2013-11 | 2,336 | 1,379,935.33 | 2,336 | 1,379,935.33 |
| 2013-12 | 2,130 | 1,277,719.60 | 2,130 | 1,277,719.60 |
| 2014-01 | 2,114 | 1,230,221.74 | 2,114 | 1,230,221.74 |
| 2014-02 | 2,044 | 1,217,770.09 | 2,044 | 1,217,770.09 |
| 2014-03 | 2,121 | 1,271,350.97 | 2,121 | 1,271,350.97 |
| 2014-04 | 2,106 | 1,249,723.52 | 2,106 | 1,249,723.52 |
| 2014-05 | 2,031 | 1,221,679.33 | 2,031 | 1,221,679.33 |
| 2014-06 | 1,954 | 1,179,754.06 | **2,467** | **1,497,049.70** |
| 2014-07 | - | - | 1,630 | 965,094.77 |
| **Total** | **23,636** | **14,057,391.71** | **25,779** | **15,339,782.12** |

> If June 2014 is still 1,179,754.06 after run 2, your fact table took the new orders but not the orders that changed.

### 5.3. Q2: Revenue per department

| Department | Run 1 | Run 2 |
|:---|---:|---:|
| Fan Shop | 6,982,749.41 | 7,604,843.65 |
| Apparel | 3,002,607.48 | 3,284,020.47 |
| Golf | 1,891,062.25 | 2,064,635.72 |
| Footwear | 1,668,406.31 | 1,822,759.98 |
| Outdoors | 404,730.96 | 443,333.39 |
| Fitness | 107,835.30 | 120,188.91 |

### 5.4. Q3: Revenue per state in July 2014, top 5 (only after run 2)

The state is the state where the customer lived **on the order date**.

| State | Revenue |
|:---|---:|
| PR | 370,036.19 |
| CA | 152,698.27 |
| NY | 68,327.37 |
| TX | 49,097.04 |
| IL | 38,309.49 |

> If you get 370,875.99 for PR and 154,458.05 for CA, you joined the **current** address of the customer, not the address of the order date.

### 5.5. Q4: Top 5 products by revenue

| product_id | Product | Quantity, run 1 | Revenue, run 1 | Quantity, run 2 | Revenue, run 2 |
|---:|:---|---:|---:|---:|---:|
| 1004 | Field & Stream Sportsman 16 Gun Fire Safe | 7,103 | 2,841,057.94 | 7,711 | 3,084,245.78 |
| 365 | Perfect Fitness Perfect Rip Deck | 30,033 | 1,801,679.67 | 32,888 | 1,972,951.12 |
| 957 | Diamondback Women's Serene Classic Comfort Bi | 5,630 | 1,688,887.40 | 6,124 | 1,837,077.52 |
| 191 | Nike Men's Free 5.0+ Running Shoe | 15,247 | 1,524,547.53 | 16,660 | 1,665,833.40 |
| 502 | Nike Men's Dri-FIT Victory Golf Polo | 26,009 | 1,300,450.00 | 28,340 | 1,422,745.00 |

Group by `product_id`, not by the name: different products have the same name.

Product 502 is one of the products with a new price. After run 2 your `dim_product` must have these two rows for it:

| product_id | price | valid_from | valid_to |
|---:|---:|:---|:---|
| 502 | 50.00 | 2013-07-01 00:00:00 | 2014-07-15 00:00:00 |
| 502 | 57.50 | 2014-07-15 00:00:00 | (empty) |

### 5.6. Q5: Weekend and weekday revenue

| | Days with revenue, run 1 | Revenue, run 1 | Days with revenue, run 2 | Revenue, run 2 |
|:---|---:|---:|---:|---:|
| Weekday | 243 | 10,041,131.25 | 261 | 11,005,247.39 |
| Weekend | 97 | 4,016,260.46 | 103 | 4,334,534.73 |

### 5.7. Q6: Orders per status in the fact table

| Status | Run 1 | Run 2 |
|:---|---:|---:|
| COMPLETE | 17,760 | 19,458 |
| PENDING_PAYMENT | 11,757 | 12,294 |
| PROCESSING | 6,427 | 6,735 |
| CLOSED | 5,876 | 6,321 |
| PENDING | 5,944 | 6,240 |
| ON_HOLD | 3,003 | 3,129 |
| CANCELED | 1,104 | 1,353 |
| SUSPECTED_FRAUD | 1,226 | 1,310 |
| PAYMENT_REVIEW | 562 | 591 |

---

## 6. What You Deliver

* A Git repository with your dbt project and a README. The README has:
  * how to load the data and run the project,
  * your decisions and the answers to the questions of tasks 5, 8 and 9,
  * your results for section 5.
* A live demo:
  1. start from the state after run 1,
  2. load day 2 and run `dbt build`,
  3. show the numbers of section 5, the two versions of a customer who moved, and the lineage graph.
