# Movie Data Engineering Pipeline

A reproducible ETL pipeline that combines MovieLens movie and rating datasets with additional movie metadata from the OMDb API. The processed data is stored in a relational SQLite database for analysis using SQL.

## 1. Architecture

The project follows four main ETL stages:

1. **Extract:** Read MovieLens movies, ratings, and IMDb links CSV files using pandas.
2. **Enrich:** Retrieve movie metadata from OMDb using IMDb IDs for accurate matching.
3. **Transform:** Clean records, normalize genres, extract release years, parse runtime, and handle missing values.
4. **Load:** Store movies, genres, movie-genre relationships, and ratings in SQLite.

Analytical SQL queries are executed to answer the assignment questions.

## 2. Project Structure

```text
tsworks_movie_data_pipeline/
|
|-- data/
|   |-- ml-latest-small/
|   |   |-- movies.csv
|   |   |-- ratings.csv
|   |   |-- links.csv
|   |   `-- tags.csv
|   `-- movies.db
|
|-- .env.example
|-- .gitignore
|-- etl.py
|-- queries.sql
|-- schema.sql
|-- test_queries.py
|-- requirements.txt
`-- README.md
```

The downloaded dataset, generated database, virtual environment, and API credentials are excluded from Git.

## 3. Technologies Used

- Python
- Pandas
- SQLite
- SQL
- OMDb API
- Requests
- Python-dotenv
- Git and GitHub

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
4. Place the extracted folder inside the project's `data/` directory.

Ensure these files are available:

```text
data/ml-latest-small/movies.csv
data/ml-latest-small/ratings.csv
data/ml-latest-small/links.csv
```

The `links.csv` file provides IMDb IDs used for accurate OMDb matching.

### Configure OMDb API

1. Request an API key from https://www.omdbapi.com/apikey.aspx.
2. Copy `.env.example` and rename the copy to `.env`.
3. Add your API key and configuration:

```env
OMDB_API_KEY=your_api_key
DATABASE_PATH=data/movies.db
API_DELAY_SECONDS=0.25
```

Never commit `.env` or expose your API key publicly.

## 5. Run the Pipeline

Run the ETL pipeline with OMDb enrichment:

```powershell
python etl.py
```

Load MovieLens data without making API requests:

```powershell
python etl.py --skip-api
```

Refresh existing OMDb metadata:

```powershell
python etl.py --refresh-api
```

The SQLite database is generated at:

```text
data/movies.db
```

The pipeline uses a configurable maximum API request limit per execution. The current testing configuration is limited to 10 requests per run.

The request limit is a per-execution safeguard and does not track the API's daily quota.

API failures and unavailable metadata are handled without stopping the MovieLens data-loading process.

## 6. Database Design

The database contains four relational tables:

- **movies:** Stores movie information, release year, director, runtime, IMDb ID, and OMDb metadata.
- **ratings:** Stores user ratings and timestamps.
- **genres:** Stores unique genre names.
- **movie_genres:** Implements the many-to-many relationship between movies and genres.

MovieLens `movieId` is used as the primary key for movies. IMDb IDs are stored separately for external metadata matching.

Primary keys, foreign keys, constraints, and indexes help maintain data integrity.

## 7. Data Cleaning and Transformation

The pipeline performs the following operations:

- Validates required CSV columns.
- Removes invalid movie IDs and missing movie titles.
- Filters invalid ratings.
- Extracts release years from movie titles when available.
- Normalizes movie genres.
- Maps MovieLens movie IDs to IMDb IDs using `links.csv`.
- Converts blank and `N/A` API values to SQL NULL.
- Parses runtime and rating values.
- Converts rating timestamps to UTC ISO-8601 format.
- Uses parameterized SQL statements.
- Uses database upserts to support repeatable execution.
- Validates returned IMDb IDs before accepting OMDb metadata.

Missing or unreliable release years are stored as NULL rather than guessed.

## 8. Analytical SQL Queries

The `queries.sql` file contains queries answering four assignment questions:

1. Which movie has the highest average user rating?
2. What are the top five genres by average rating?
3. Which director has directed the most movies?
4. What is the average rating for each release year?

For genre averages, a movie's ratings contribute to each genre associated with that movie.

The director query depends on successful OMDb enrichment. Movies without director information are excluded.

Run the query tests using:

```powershell
python test_queries.py
```

## 9. Execution and Testing Results

The MovieLens dataset was successfully loaded into SQLite.

Latest verified dataset statistics:

| Metric | Result |
|---|---:|
| Movies loaded | 9,742 |
| Ratings loaded | 100,836 |
| Genres loaded | 20 |
| Movies with IMDb IDs | 9,742 |
| OMDb successful lookups in test run | 10 |
| OMDb unsuccessful lookups in test run | 0 |
| Foreign key errors | 0 |

The first 10 OMDb lookups were successfully tested using IMDb IDs.

Sample enriched records:

| Movie | Director | IMDb Rating |
|---|---|---:|
| Toy Story (1995) | John Lasseter | 8.3 |
| Jumanji (1995) | Joe Johnston | 7.1 |
| Heat (1995) | Michael Mann | 8.3 |
| GoldenEye (1995) | Martin Campbell | 7.2 |

All four analytical SQL queries executed successfully.

**Note:** OMDb enrichment is currently a 10-record test, not a complete enrichment of all 9,742 movies. Therefore, the director query currently reflects only the enriched subset.

## 10. Challenges and Assumptions

- MovieLens and OMDb may use different movie titles.
- Title-based matching can return incorrect movie records.
- IMDb IDs from MovieLens `links.csv` provide more reliable matching.
- OMDb has daily API request limits.
- API failures are handled without stopping the complete ETL process.
- Box Office values are stored as text because they include currency symbols and formatting.
- SQLite was selected because it is supported by the assignment and does not require a separate database server.
- Missing release years are allowed when they cannot be reliably extracted.

## 11. Future Improvements

- Complete metadata enrichment across the full dataset while respecting API limits.
- Implement persistent API quota tracking.
- Add structured logging and monitoring.
- Implement retry mechanisms and exponential backoff.
- Introduce incremental data loading.
- Migrate to PostgreSQL for larger workloads.
- Add automated data-quality checks and continuous integration tests.

## 12. Submission Notes

Do not submit `.env`, API keys, downloaded datasets, or the local SQLite database unless specifically requested.

Be prepared to explain:

- ETL architecture and workflow.
- Database schema and relationships.
- Data cleaning and transformation.
- IMDb ID-based API integration.
- API error handling and request limits.
- Analytical SQL queries.
- Data quality and scalability improvements.
