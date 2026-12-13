# VBO Data Engineering Bootcamp Final Project-6: Data Modeling for a Car Rental Company

A car rental company gives you the export files of its old system. You design an operational database for them, load the files, and then build a data warehouse on top of it.

```
 export files    -->  staging   -->  operational model (3NF)  -->  data warehouse (star schema)  -->  reports
 day 1, day 2         as they are    schema "rental"               schema "rental_dwh"
```

---

## 1. The Scenario

Pusula Car Rental has 5 branches in 4 cities and about 60 vehicles. Until now the company worked with one old program. The program can only export wide CSV files, made for people, not for databases.

The company wants two things:

1. A clean **operational database** for a new booking system.
2. A **data warehouse** for the management, with answers to questions like: how much do we earn per branch, how many days are our vehicles on the road, which extras sell.

You get two exports. The first one was taken on **1 October 2026 at 00:00**, the second one a month later, on **1 November 2026 at 00:00**. Your model and your load must work for both, one after the other.

Pusula, its customers, the plates and the licence numbers are invented.

### How the business works

1. A customer **books** a vehicle **category** (not a vehicle) for a period, at a pickup branch and a return branch. A customer is known by the number of the driving licence.
2. The **price** of a rental is the daily price of the category **at the moment of the booking**. The prices of the categories change from time to time.
3. A booking can have **extras**: GPS, child seat and so on. Every extra has a price per day.
4. At the **pickup** the customer gets a vehicle of the booked category. A pickup is always at the home branch of the vehicle.
5. At the **return** the rental is billed:
   * billed days = the time between the real pickup and the real return, in days. A started day counts as a whole day. At least 1.
   * total amount = billed days × (daily price + the prices of the extras).
6. The customer pays the total amount at the return. A payment can fail and be tried again.
7. A booking can be **cancelled**. A customer who does not come is a **no show**. In both cases there is no vehicle and no amount.
8. A vehicle is in **one rental at a time**.
9. A vehicle has a **home branch**. The company can move a vehicle to another home branch.
10. A vehicle can be in **maintenance** for some days. It is not rented on these days.

The status of a rental:

| Status | Meaning |
|:---|:---|
| `Booked` | The pickup is in the future. No vehicle yet. |
| `Cancelled` | The booking was cancelled. |
| `No Show` | The customer did not come. |
| `Active` | The customer has the vehicle now. No return, no amount yet. |
| `Returned` | The vehicle is back and the rental is billed. |

---

## 2. The Data

The data is in the [data](data) folder. Everybody uses the same files, so everybody must get the same numbers.

| File | Day 1 | Day 2 | Content of a day file |
|:---|---:|---:|:---|
| `rentals_export.csv` | 890 | 395 | Day 1: all bookings. Day 2: only the rows that are **new or changed** since day 1. |
| `fleet_export.csv` | 57 | 60 | The **whole** fleet, as it is at the moment of the export |
| `price_list.csv` | 6 | 7 | The **whole** price list, with all old prices |
| `payments.csv` | 716 | 254 | Only the **new** payments |
| `maintenance.csv` | 32 | 11 | Only the **new** maintenance stops |
| `extras.csv` (one file, not per day) | 5 | | The extras and their prices per day |

* The first line of each file is the header. An empty value means "not known" or "not yet".
* All amounts are in TRY. All times are Turkey time, without a time zone.

### 2.1. The rentals file

One row is one booking, with everything the old program knows about it:

```
rental_no,booked_at,status,customer_name,customer_email,customer_phone,driving_licence_no,customer_city,pickup_branch,pickup_branch_city,return_branch,return_branch_city,category,daily_rate,extras,planned_pickup,planned_return,plate,make,model,actual_pickup,actual_return,km_out,km_in,total_amount
R-000515,2026-08-18 05:54:23,Active,Selin Demir,selin.demir92@example.com,5476283784,513238,Konya,Istanbul Airport,Istanbul,Istanbul Airport,Istanbul,Economy,1400,Winter Tyres; Full Insurance; Additional Driver,2026-09-17 08:30:00,2026-10-01 08:30:00,34 SYS 376,Fiat,Egea,2026-09-17 08:48:00,,74482,,
```

This is the row of day 1. In the file of day 2 the same `rental_no` comes again, with the status `Returned`, a return time, `km_in` and a total amount.

### 2.2. What you must know about the files

1. **The customer is repeated on every row**, as somebody typed it at the moment of the booking:
   * The name has different cases and extra spaces: `Ali Tekin`, `ALI TEKIN`, `  Ali  Tekin`.
   * The phone number has three formats: `+90 544 929 44 21`, `05449294421`, `5449294421`.
   * The email sometimes has capital letters.
   * A customer can change email, phone or city. Older rows still have the old values.
2. **The extras are one text**, separated by `; `, in any order: `Winter Tyres; Full Insurance`.
3. **The branch and the vehicle are repeated** too: the city of a branch, the make and the model of a vehicle.
4. **Some rows break a rule.** A row is wrong when:
   * its plate is not in the fleet file of that day, or
   * its return is not after its pickup, or
   * it has an extra that is not in `extras.csv`.

   A wrong row does not go into your tables. Keep it in a table for rejected rows, with the reason. Do not use it for anything else, also not for the customer.
5. A `rental_no` of day 1 can come again on day 2. Then the row of day 2 is the new state of the same rental.

### 2.3. The cleaning rules

So that everybody has the same customers:

| Column | Rule | Example |
|:---|:---|:---|
| Name | No spaces at the start or the end, one space between the words, every word starts with a capital letter | `  ALI  TEKIN` → `Ali Tekin` |
| Email | Lower case | `Hasan.arslan167@example.com` → `hasan.arslan167@example.com` |
| Phone | `+90` and the 10 digits | `0544 929 44 21` → `+905449294421` |
| Which row? | The row with the **newest** `booked_at` gives the name, email, phone and city of a customer. An older row never overwrites newer values. | |

---

## 3. Environment

* **PostgreSQL 16 or newer**, in Docker, with your own `docker-compose.yaml`.
* Three schemas in one database: `staging` (the files as they are), `rental` (the operational model), `rental_dwh` (the warehouse).
* Everything is SQL in files, in your repository. Somebody else must be able to build your database from zero with your files, in the order that your README gives.

---

## 4. Tasks

### Part 1: The operational model

**Task 1: From files to entities**

* Read the files and find the entities, their attributes and the relationships between them.
* Draw the conceptual model (draw.io or Mermaid).
* For the rentals file, name at least **four** things that are against the normal forms. Say which normal form, and what can go wrong in the old program because of it.

**Task 2: The physical model**

* Write the DDL for the schema `rental`, in third normal form.
* The database must protect the rules of section 1. At least:
  * the status values, and which columns are filled for which status,
  * return after pickup, `km_in` not below `km_out`,
  * a clean phone number and a lower case email,
  * a vehicle is in one rental at a time (rule 8),
  * a rental has at most one successful payment.
* Decide where the price history of a category lives, and how a rental keeps its own price.

**Task 3: Load day 1**

* Load the files of day 1 into `staging`, then fill `rental` from `staging` with SQL.
* Apply the cleaning rules of section 2.3 and reject the wrong rows of section 2.2.
* The load is **safe to repeat**: if you run it again with the same files, nothing changes.
* Write check queries that return 0 problem rows. At least:
  * every row of the rentals file is in your rental table or in your rejected table, never in both,
  * `total_amount` of every returned rental is billed days × (daily price + extras),
  * `daily_rate` of every rental is the price of its category at the moment of the booking,
  * every returned rental has exactly one successful payment with the same amount,
  * the kilometres of a vehicle continue: `km_out` of a rental is `km_in` of the rental before.
* Compare with section 5.1.

### Part 2: The data warehouse

**Task 4: The dimensional model**

Design a star schema in the schema `rental_dwh` with **three fact tables**:

| Fact | Kind | Grain |
|:---|:---|:---|
| Rentals | **Accumulating snapshot** | One row per rental. The row is updated when the rental moves on: booked, picked up, returned. |
| Extras | Transaction | One row per returned rental and extra |
| Vehicle days | **Periodic snapshot** | One row per vehicle and day, with the status of the vehicle on that day |

* The status of a vehicle on a day:
  * `Rented`: a rental has its pickup on or before this day, and its return on or after this day (or no return yet),
  * `Maintenance`: else, if the day is in a maintenance stop,
  * `Idle`: else.
* The vehicle days start on 1 July 2026, or on the day the vehicle came into the fleet (`in_fleet_since`), and end on the day before the export.
* The vehicle dimension is **SCD Type 2** for the home branch. A fact row points to the version of the vehicle that was valid on the day of the fact: the pickup day for a rental, the day itself for a vehicle day.
* The date dimension and the branch dimension are used more than once by the rental fact (**role-playing**).
* A rental without a vehicle must not have a NULL vehicle key.
* Draw the star schema and say, for every measure, if it can be summed.

**Task 5: The ETL**

* Write the ETL from `rental` to `rental_dwh` with SQL. It runs after every load.
* It is **incremental** and **safe to repeat**:
  * the vehicle dimension is never emptied: old versions are closed, new ones are added,
  * the rental fact is updated, not doubled,
  * vehicle days that are already in the table are not changed.
* Run it after day 1 and compare with section 5.1.

**Task 6: Day 2**

* Load the files of day 2 with the **same** scripts, then run the ETL again.
* Run your checks again. Compare with section 5.2.
* Show for one rental that was `Active` on day 1 how its row in the rental fact changed.

**Task 7: The reports**

Write one query for each report, on the warehouse. "Revenue" is the total amount of the returned rentals.

1. Revenue and number of rentals per pickup month and pickup branch.
2. Per month and category: vehicle days, rented days, and the rented days in percent.
3. The same per **home branch**, for October 2026. A vehicle that moved counts for the old branch before the move and for the new branch after it.
4. Per pickup branch: returned rentals, one-way rentals (the return branch is not the pickup branch) and late returns (more than one hour after the planned return).
5. Per extra: rentals, days and revenue.
6. The five customers with the highest revenue.
7. A reconciliation: the warehouse against the operational model. Every difference is 0.

**Task 8: Explain**

Answer in your README, in a few sentences each:

1. Report 3 with a Type 1 vehicle dimension: which numbers are wrong, and why?
2. Why is the rental fact an accumulating snapshot and not a transaction fact? What is the price of this choice?
3. Why can the vehicle days not be calculated from the rental fact alone?
4. The amount of the extras is in two fact tables. When do you use which, and what happens if you join the two?
5. What happens if somebody loads day 1 again **after** day 2?

---

## 5. Expected Results

### 5.1. After day 1

| Table or number | |
|:---|---:|
| Branches | 5 |
| Categories | 5 |
| Category prices | 6 |
| Vehicles | 57 |
| Customers | 362 |
| Rentals | 878 |
| Rejected rows | 12 (4 for each reason) |
| Rental and extra pairs | 908 |
| Payments | 716 |
| Maintenance stops | 32 |
| Versions in the vehicle dimension | 57 |
| Rows of the extras fact | 682 |
| Vehicle days | 5,150 |

| Status | Rentals |
|:---|---:|
| Returned | 676 |
| Active | 43 |
| Booked | 74 |
| Cancelled | 65 |
| No Show | 20 |

| | |
|:---|---:|
| Revenue | 9,281,680 |
| of this: the daily prices | 8,479,600 |
| of this: the extras | 802,080 |
| Billed days | 3,870 |
| Kilometres | 752,113 |
| Vehicle days `Rented` / `Maintenance` / `Idle` | 4,520 / 64 / 566 |

The rental `R-000515` is `Active`, with the vehicle `34 SYS 376` and no amount.

### 5.2. After day 2

| Table or number | |
|:---|---:|
| Category prices | 7 |
| Vehicles | 60 |
| Customers | 392 |
| Rentals | 1,150 |
| Rejected rows | 18 (6 for each reason) |
| Rental and extra pairs | 1,179 |
| Payments | 970 |
| Maintenance stops | 43 |
| Versions in the vehicle dimension | 64 |
| Rows of the extras fact | 952 |
| Vehicle days | 6,977 |

| Status | Rentals |
|:---|---:|
| Returned | 915 |
| Active | 41 |
| Booked | 80 |
| Cancelled | 84 |
| No Show | 30 |

| | |
|:---|---:|
| Revenue | 12,974,370 |
| of this: the daily prices | 11,779,800 |
| of this: the extras | 1,194,570 |
| Billed days | 5,350 |
| Kilometres | 1,029,789 |
| Vehicle days `Rented` / `Maintenance` / `Idle` | 6,147 / 90 / 740 |

The rental `R-000515` is `Returned` on 2026-10-01 09:05:00, with 15 billed days and a total amount of 32,250.

The customer with the licence `138979` is `Mehmet Kaya`, `mehmet.kaya113@example.org`, `+905449294421`, `Mersin`.

**Report 1, the rows of October 2026**

| Pickup branch | Rentals | Revenue |
|:---|---:|---:|
| Ankara Center | 33 | 394,070 |
| Antalya Airport | 47 | 614,680 |
| Istanbul Airport | 68 | 881,470 |
| Istanbul Kadikoy | 28 | 368,610 |
| Izmir Airport | 20 | 369,580 |

**Report 2, the rows of October 2026**

| Category | Vehicle days | Rented | Rented % |
|:---|---:|---:|---:|
| Compact | 447 | 386 | 86.4 |
| Economy | 616 | 562 | 91.2 |
| Premium | 186 | 162 | 87.1 |
| SUV | 361 | 319 | 88.4 |
| Van | 217 | 198 | 91.2 |

**Report 3**

| Home branch | Vehicles | Vehicle days | Rented | Rented % |
|:---|---:|---:|---:|---:|
| Ankara Center | 9 | 279 | 237 | 84.9 |
| Antalya Airport | 14 | 393 | 354 | 90.1 |
| Istanbul Airport | 22 | 631 | 557 | 88.3 |
| Istanbul Kadikoy | 11 | 276 | 250 | 90.6 |
| Izmir Airport | 8 | 248 | 229 | 92.3 |

The vehicles add up to 64, not 60: four vehicles moved in October and count for two branches.

**Report 4**

| Pickup branch | Returned | One-way | Late |
|:---|---:|---:|---:|
| Ankara Center | 150 | 18 | 16 |
| Antalya Airport | 204 | 28 | 25 |
| Istanbul Airport | 310 | 39 | 38 |
| Istanbul Kadikoy | 128 | 22 | 20 |
| Izmir Airport | 123 | 24 | 19 |

**Report 5**

| Extra | Rentals | Days | Revenue |
|:---|---:|---:|---:|
| Full Insurance | 195 | 1,210 | 544,500 |
| Additional Driver | 184 | 1,112 | 222,400 |
| Child Seat | 216 | 1,277 | 191,550 |
| GPS | 183 | 1,111 | 133,320 |
| Winter Tyres | 174 | 1,028 | 102,800 |

**Report 6**

| Licence | Name | City | Rentals | Revenue |
|:---|:---|:---|---:|---:|
| 138979 | Mehmet Kaya | Mersin | 7 | 185,980 |
| 782315 | Seda Bulut | Trabzon | 7 | 145,000 |
| 861615 | Selin Korkmaz | Konya | 4 | 139,210 |
| 927485 | Hasan Yilmaz | Izmir | 6 | 136,100 |
| 904938 | Huseyin Celik | Istanbul | 6 | 127,050 |

**The vehicles that moved**

| Plate | Home branch | Valid from | Valid to | Vehicle days | Rentals | Revenue |
|:---|:---|:---|:---|---:|---:|---:|
| 07 LFF 815 | Antalya Airport | 2026-01-01 | 2026-10-12 | 103 | 14 | 268,400 |
| 07 LFF 815 | Istanbul Kadikoy | 2026-10-12 | (current) | 20 | 4 | 42,290 |
| 34 USV 672 | Istanbul Airport | 2026-01-01 | 2026-10-20 | 111 | 15 | 279,790 |
| 34 USV 672 | Istanbul Kadikoy | 2026-10-20 | (current) | 12 | 1 | 3,250 |
| 34 VLM 152 | Istanbul Kadikoy | 2026-01-01 | 2026-10-08 | 99 | 13 | 147,080 |
| 34 VLM 152 | Antalya Airport | 2026-10-08 | (current) | 24 | 4 | 16,400 |
| 34 VLM 221 | Istanbul Airport | 2026-01-01 | 2026-10-15 | 106 | 14 | 126,690 |
| 34 VLM 221 | Antalya Airport | 2026-10-15 | (current) | 17 | 3 | 9,020 |

"Rentals" counts the rentals that were picked up while the version was valid, in every status.

---

## 6. What You Deliver

* A Git repository with your compose file, your SQL files and a README. The README has:
  * the conceptual model, the diagram of the operational model and the diagram of the star schema,
  * your answers to tasks 1 and 8,
  * the order in which to run your files,
  * your results for section 5.
* A live demo:
  1. build the database from zero and load day 1, then show the numbers of section 5.1,
  2. run the load of day 1 again and show that nothing changed,
  3. load day 2, run the ETL and show the numbers of section 5.2,
  4. show the rental `R-000515` and one vehicle that moved, in the operational model and in the warehouse,
  5. show report 3 and explain what a Type 1 dimension would show.
