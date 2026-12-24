# Movie Data Engineering Pipeline

A reproducible ETL project that combines the MovieLens `movies.csv` and `ratings.csv` datasets with additional movie metadata from the OMDb API and stores the processed data in SQLite.

## 1. Architecture

1. **Extract:** Read MovieLens CSV files using pandas.
2. **Enrich:** Retrieve additional movie metadata from OMDb using movie title and release year.
3. **Transform:** Clean invalid records, normalize genres, parse release years and runtime, and convert Unix timestamps to UTC.
4. **Load:** Store movies, genres, movie-genre relationships, and ratings in SQLite.
5. **Analyze:** Execute four analytical SQL queries.

## 2. Project Structure

```text
tsworks_movie_data_pipeline/
|-- data/
|   |-- movies.csv
|   |-- ratings.csv
|   `-- movies.db
|-- .env.example
|-- .gitignore
|-- etl.py
|-- queries.sql
|-- README.md
|-- requirements.txt
`-- schema.sql
```

The downloaded dataset and generated database are stored locally and excluded from Git.

## 3. Requirements

- Python 3.10 or newer
- Internet connection for OMDb enrichment
- OMDb API key for metadata enrichment
- SQLite

## 4. Setup

### Create a virtual environment

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### Download MovieLens

1. Visit https://grouplens.org/datasets/movielens/latest/
2. Download the MovieLens Latest Small dataset.
3. Extract the ZIP file.
4. Copy `movies.csv` and `ratings.csv` into the `data/` folder.

Expected files:

```text
data/movies.csv
data/ratings.csv
```

### Configure OMDb

1. Request an API key at https://www.omdbapi.com/apikey.aspx.
2. Copy `.env.example` to `.env`.
3. Add your API key:

```env
OMDB_API_KEY=your_api_key
DATABASE_PATH=data/movies.db
MOVIE_CSV=data/movies.csv
RATINGS_CSV=data/ratings.csv
API_DELAY_SECONDS=0.25
```

Keep `.env` private. Never commit your API key to GitHub.

## 5. Run the Pipeline

Run the complete pipeline:

```powershell
python etl.py
```

Load MovieLens data without API calls:

```powershell
python etl.py --skip-api
```

Refresh OMDb metadata:

```powershell
python etl.py --refresh-api
```

The SQLite database is created at `data/movies.db`.

The script limits OMDb calls to 900 requests per execution. This is a per-run safeguard, not a persistent daily quota tracker.

API failures and unmatched movie titles are logged. The pipeline continues processing MovieLens records when enrichment fails.

## 6. Database Design

The database contains four tables:

- **movies:** Stores movie details, release year, director, runtime, and optional OMDb metadata.
- **ratings:** Stores user ratings and timestamps.
- **genres:** Stores unique genre names.
- **movie_genres:** Implements the many-to-many relationship between movies and genres.

Primary keys, foreign keys, constraints, and indexes maintain data integrity.

MovieLens `movieId` is used as the movie primary key. It is different from an IMDb ID.

## 7. Data Quality and Reliability

- Allows NULL release years when a year cannot be reliably extracted from a movie title.
- Validates required CSV columns.
- Removes invalid movie IDs, missing titles, and invalid ratings.
- Normalizes movie genres.
- Parses release years from movie titles.
- Converts blank and `N/A` API values to SQL NULL.
- Converts rating timestamps to UTC ISO-8601 format.
- Uses parameterized SQL statements.
- Uses upserts to support repeatable ETL execution.
- Handles API failures without stopping the complete MovieLens load.

## 8. Analytical SQL Queries

The `queries.sql` file answers the following questions:

1. Which movie has the highest average user rating?
2. What are the top five genres by average rating?
3. Which director has directed the most movies?
4. What is the average rating for each release year?

For genre averages, a movie's rating contributes to each genre associated with that movie.

The director query depends on successful OMDb metadata enrichment. Movies without director information are excluded.

The highest-rated movie query considers all movies with at least one rating.

## 9. Current Execution Status

The MovieLens ETL load has been successfully tested.

Latest verified execution:

| Metric | Result |
|---|---:|
| Movies loaded | 9,742 |
| Ratings loaded | 100,836 |
| Genres loaded | 20 |
| OMDb successful lookups | 0 |

The MovieLens-only pipeline runs successfully using `--skip-api`.

OMDb enrichment remains pending because the API key configuration needs to be corrected. Consequently, director information is not yet populated in the current database.

## 10. Challenges and Assumptions

- MovieLens and OMDb titles may not match exactly.
- OMDb has API request limits.
- API failures and unmatched titles are handled without stopping the pipeline.
- Box Office values are stored as text because they include currency symbols and formatting.
- SQLite was selected because the assignment permits it and it does not require a separate database server.
- MovieLens ratings timestamps are converted to UTC.

## 11. Future Improvements

- Add structured logging and monitoring.
- Implement persistent API quota tracking.
- Add retry and exponential backoff.
- Use IMDb IDs from MovieLens `links.csv` for better metadata matching.
- Introduce incremental data loading.
- Migrate to PostgreSQL for larger workloads.
- Add automated data-quality checks and CI tests.

## 12. Submission Notes

Do not submit `.env`, API keys, downloaded datasets, or the local SQLite database unless specifically requested.

Be prepared to explain:

- ETL architecture.
- Database schema and relationships.
- Data cleaning and transformations.
- API integration and error handling.
- SQL analytical queries.
- Scalability and possible improvements.