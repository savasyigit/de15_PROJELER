# VBO Data Engineering Bootcamp Final Project-5: From an API to a Dashboard

You load movies from the API of TMDB (The Movie Database) into ClickHouse with Airflow, and you show them on a Superset dashboard.

```
 TMDB API            -->  Airflow DAG   -->  ClickHouse                        -->  Superset
 (or the saved            fetch pages        landing table (raw responses)          dashboard
  responses)                                 movie table (one row per movie)
```

---

## 1. The Scenario

A streaming platform wants to know what kind of movies people like: which genres have the most movies, which get the best votes, which movies are popular now. The content team wants a dashboard that is updated every time new data is loaded.

The data comes from the public API of TMDB. An API is not a file:

* It gives the data in **pages**, 20 movies per page.
* It needs a **token**, and the token is a secret.
* It answers "too many requests" when you ask too fast.
* The data **changes** all the time: the popularity and the votes of a movie are different tomorrow.
* The same movie can be on **two pages**, when its popularity changes between two of your requests.

Because the data changes all the time, two people who call the API never get the same numbers. So this project has two sources:

| Source | What it is | Why |
|:---|:---|:---|
| `file` | Responses of the API that were saved to files. They are in the [data](data) folder. | Everybody gets the same numbers. You compare your results with section 5. |
| `api` | The real API. | The real work: token, pages, limits. There are no fixed numbers, only checks. |

Your pipeline is the same for both. Only the task that fetches the responses is different.

---

## 2. The Data

### 2.1. The API

You need a free TMDB account. The token is the **API Read Access Token** on <https://www.themoviedb.org/settings/api>.

Two requests are enough for this project:

| Request | What it gives |
|:---|:---|
| `GET https://api.themoviedb.org/3/genre/movie/list?language=en` | The genres: an id and a name |
| `GET https://api.themoviedb.org/3/discover/movie?include_adult=false&include_video=false&language=en-US&sort_by=popularity.desc&page=1` | One page of movies, the most popular first |

Both need the header `Authorization: Bearer <your token>`.

```python
import requests

url = "https://api.themoviedb.org/3/discover/movie?include_adult=false&include_video=false&language=en-US&page=1&sort_by=popularity.desc"
headers = {"accept": "application/json", "Authorization": "Bearer <your token>"}
response = requests.get(url, headers=headers)
print(response.status_code, response.text[:300])
```

What you must know about the API:

1. `page` goes from 1 to 500. The API does not give page 501, also when `total_pages` is bigger.
2. Status `429` means "too many requests". The header `Retry-After` says how many seconds to wait.
3. Status `401` means that the token is wrong. Trying again does not help.

### 2.2. The saved responses

| File | Content |
|:---|:---|
| `data/saved_responses/genre_movie_list.json` | The response of the genre request: 19 genres |
| `data/saved_responses/2017-09-27/discover_movie.jsonl` | Day 1: 236 pages. One line is the response of one page, in the order 1, 2, 3, ... |
| `data/saved_responses/2017-09-28/discover_movie.jsonl` | Day 2: 25 pages, fetched one day later |

The lines have exactly the format of the real API. The movies are the public "TMDB 5000" data set.

* Day 1 has 4,763 results, but only 4,703 different movies.
* Day 2 has 500 movies: 100 are new, 400 are movies of day 1 with a new `popularity`, `vote_count` and `vote_average`.

### 2.3. A response

```json
{
  "page": 1,
  "results": [
    {
      "adult": false,
      "backdrop_path": null,
      "genre_ids": [12, 18, 878],
      "id": 157336,
      "original_language": "en",
      "original_title": "Interstellar",
      "overview": "Interstellar chronicles the adventures of a group of explorers ...",
      "popularity": 724.248,
      "poster_path": null,
      "release_date": "2014-11-05",
      "title": "Interstellar",
      "video": false,
      "vote_average": 8.1,
      "vote_count": 10867
    }
  ],
  "total_pages": 236,
  "total_results": 4763
}
```

### 2.4. What you must know about the responses

1. A movie has `genre_ids`, not genre names. The names are in the genre list.
2. Some movies have a genre id that is **not** in the genre list. TMDB removed the genre, but old movies still have the id. Example: the movie `7509` has the ids `[18, 10769, 10749]`, and `10769` is not in the list. Leave such an id out.
3. Some movies have no genre at all: `"genre_ids": []`.
4. `release_date` is an empty text when the date is not known.
5. The same movie can be on two pages of the same day. Example: on day 1 the movie `36557` is the last result of page 6 and the first result of page 7.
6. A page has 20 results in most cases, but not always.

---

## 3. Environment

Write your **own** `docker-compose.yaml` with:

* **Airflow 3**
* **ClickHouse**
* **Superset**, with a driver for ClickHouse

Every setting must be visible in your compose file, in your code or in your commands. If you build an image, the Dockerfile is in your repository.

**No secret in the code.** The TMDB token and the passwords are not in the DAG, not in the compose file and not in Git. Keep them in a `.env` file that Git does not see, and give them to Airflow as connections or variables.

---

## 4. Tasks

### Task 1: The landing table

Write an Airflow DAG with a parameter `source` (`file` or `api`).

* For `file`, a second parameter chooses the day (`2017-09-27` or `2017-09-28`).
* For `api`, a second parameter is the number of pages. The default is 250 pages: at least 5,000 movies.

The DAG writes every response **without any change** into a landing table in ClickHouse: one row per page, the body of the response as text. Also store:

* the **batch**: which load the page belongs to, for example `file-2017-09-27`,
* **when** the response was fetched. For the saved responses this is the day of the folder, at 00:00:00.

For `api`:

* When the API answers `429`, wait the seconds of `Retry-After` and try the same page again.
* When the API has a server error (status 500 or above), wait and try again, a few times.
* When the token is wrong or missing, the task fails at once with a clear message.
* Do not keep 250 responses in memory until the end. Write them to the table in parts.

### Task 2: The movie table

Build the table `tmdb.tmdb_movie_discover` from the landing table, **with SQL in ClickHouse**. Do not parse the movies in Python.

| Column | Type | Content |
|:---|:---|:---|
| `id` | Int64 | The key of the table |
| `original_language` | String | |
| `original_title` | String | |
| `title` | String | |
| `genres` | Array(String) | The **names** of the genres, in the order of `genre_ids`. Empty if the movie has no genre. |
| `overview` | String | |
| `popularity` | Float64 | |
| `release_date` | Nullable(Date) | NULL if not known |
| `vote_average` | Float64 | |
| `vote_count` | Int32 | |
| `fetched_at` | DateTime | When the response with this movie was fetched |

Rules:

* **One row per movie.** When a movie comes again, in the same load or in a later one, the values with the newest `fetched_at` win.
* **Safe to repeat.** If you run the DAG for the same day again, nothing changes.
* **Safe in any order.** If you run day 1 again *after* day 2, the values of day 2 stay.

Use a table engine of ClickHouse that does this for you. Think about what `SELECT count()` shows right after an insert, and why.

### Task 3: The quality check

The last task of the DAG fails the run when:

* the load has no movies,
* a movie of the load is not in the movie table,
* the movie table has two rows with the same `id` (read correctly, see task 2),
* a movie has no title, or an empty text as a genre name.

### Task 4: Run it with the saved responses

1. Run the DAG with `file` and day 1. Compare with section 5.1.
2. Run the same day again. The numbers must be the same.
3. Run day 2. Compare with section 5.2.
4. Run day 1 again. The numbers of section 5.2 must stay.

### Task 5: Run it with the real API

Run the DAG with `api` and at least 250 pages. There are no fixed numbers for this run, but your quality check must pass, and you must be able to answer:

* How many pages and how many results did you fetch, and how many different movies are they?
* How many movies of this load were already in the table?
* Did the API answer `429`? How do you know?

### Task 6: The dashboard

Connect Superset to ClickHouse and build a dashboard with at least these charts:

1. The number of movies (one big number).
2. Movies per genre. A movie with three genres counts for each of them.
3. Movies per release year, from 1980 on.
4. The average vote per genre.
5. A table of the 10 most popular movies.

The charts must show the **current** row of every movie. Do not let the dashboard read a table that can show a movie twice.

### Task 7: Explain

Answer in your README, in a few sentences each:

1. Why do you store the raw responses, and not only the movie table?
2. Your movie table can hold two rows of the same movie for some time. Why is this not a problem, and what must every query do?
3. You run the DAG with `api` today and again tomorrow. What happens to a movie that is in both loads? What happens to a movie that is only in the first one?
4. Where is the TMDB token, and who can see it?

---

## 5. Expected Results

These are the results for the source `file`. All numbers are for the current row of every movie.

### 5.1. After day 1

| | |
|:---|---:|
| Pages in the landing table | 236 |
| Results in these pages | 4,763 |
| Movies | 4,703 |
| Movies without `release_date` | 1 |
| Movies without a genre | 28 |
| Sum of `vote_count` | 3,250,979 |
| Sum of `popularity` | 101,260.852 |
| Genres in the genre list | 19 |

| Genre | Movies | Average vote |
|:---|---:|---:|
| Drama | 2,253 | 6.393 |
| Comedy | 1,683 | 5.944 |
| Thriller | 1,242 | 6.018 |
| Action | 1,126 | 5.994 |
| Romance | 874 | 6.210 |

| Decade of the release | Movies |
|:---|---:|
| 1980 | 271 |
| 1990 | 757 |
| 2000 | 2,003 |
| 2010 | 1,422 |

| id | Title | Popularity | Votes | Average vote |
|---:|:---|---:|---:|---:|
| 93456 | Despicable Me 2 | 136.887 | 4,637 | 7.0 |
| 102899 | Ant-Man | 120.094 | 5,880 | 7.0 |

The genres of the movie `7509` (Water) are `['Drama','Romance']`.

### 5.2. After day 2

| | |
|:---|---:|
| Pages in the landing table | 261 |
| Movies | 4,803 |
| Movies without `release_date` | 1 |
| Movies without a genre | 28 |
| Sum of `vote_count` | 3,374,743 |
| Sum of `popularity` | 104,673.090 |

| Genre | Movies | Average vote |
|:---|---:|---:|
| Drama | 2,297 | 6.388 |
| Comedy | 1,722 | 5.945 |
| Thriller | 1,274 | 6.011 |
| Action | 1,154 | 5.990 |
| Romance | 894 | 6.207 |

| Decade of the release | Movies |
|:---|---:|
| 1980 | 278 |
| 1990 | 778 |
| 2000 | 2,048 |
| 2010 | 1,446 |

| id | Title | Popularity | Votes | Average vote |
|---:|:---|---:|---:|---:|
| 93456 | Despicable Me 2 | 200.629 | 4,648 | 7.1 |
| 102899 | Ant-Man | 177.954 | 6,034 | 7.1 |

The five most popular movies, on both days:

| id | Title | Popularity |
|---:|:---|---:|
| 211672 | Minions | 875.581 |
| 157336 | Interstellar | 724.248 |
| 293660 | Deadpool | 514.570 |
| 118340 | Guardians of the Galaxy | 481.099 |
| 76341 | Mad Max: Fury Road | 434.279 |

---

## 6. What You Deliver

* A Git repository with your compose file, your DAG, your SQL and a README. The README has:
  * how to start the environment and the DAG,
  * your results for section 5,
  * your answers to the questions of tasks 5 and 7,
  * a picture of your dashboard.
* No token and no password in the repository.
* A live demo:
  1. start from empty tables and run day 1, then show the numbers of section 5.1,
  2. run day 2 and show how one movie changed, and that the dashboard follows,
  3. run the DAG with the real API, a few pages are enough,
  4. show one movie in the landing table, in the movie table and on the dashboard.
