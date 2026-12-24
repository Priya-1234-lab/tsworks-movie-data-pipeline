
"""
MovieLens + OMDb ETL Pipeline

Usage:
    python etl.py
    python etl.py --skip-api
    python etl.py --refresh-api

Loads MovieLens movies, ratings and IMDb links into SQLite.
Uses IMDb IDs for accurate OMDb enrichment.
"""

from __future__ import annotations

import argparse
import os
import re
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from dotenv import load_dotenv


# --------------------------------------------------
# Configuration
# --------------------------------------------------

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")

DATABASE_PATH = Path(os.getenv("DATABASE_PATH", "data/movies.db"))
MOVIE_CSV = Path(os.getenv("MOVIE_CSV", "data/movies.csv"))
RATINGS_CSV = Path(os.getenv("RATINGS_CSV", "data/ratings.csv"))
LINKS_CSV = Path(
    os.getenv("LINKS_CSV", "data/ml-latest-small/links.csv")
)

OMDB_API_KEY = os.getenv("OMDB_API_KEY", "").strip()

API_DELAY_SECONDS = float(os.getenv("API_DELAY_SECONDS", "0.25"))
MAX_OMDB_REQUESTS = 10

OMDB_URL = "https://www.omdbapi.com/"


# --------------------------------------------------
# Helper functions
# --------------------------------------------------

def resolve_path(path: Path) -> Path:
    """Resolve relative paths from the project root."""
    return path if path.is_absolute() else ROOT / path


def parse_release_year(title: str) -> int | None:
    """Extract release year from a MovieLens title."""
    match = re.search(r"\((\d{4})\)\s*$", str(title))
    return int(match.group(1)) if match else None


def clean_text(value: Any) -> str | None:
    """Convert blank or null-like values to None."""
    if value is None or pd.isna(value):
        return None

    text = str(value).strip()

    if text in {"", "N/A", "nan", "None"}:
        return None

    return text


def parse_int(value: Any) -> int | None:
    """Extract an integer, for example 142 from '142 min'."""
    text = clean_text(value)

    if not text:
        return None

    match = re.search(r"\d+", text.replace(",", ""))

    return int(match.group()) if match else None


def parse_float(value: Any) -> float | None:
    """Convert a value into a float."""
    text = clean_text(value)

    if not text:
        return None

    try:
        return float(text)
    except ValueError:
        return None


# --------------------------------------------------
# Read and validate CSV files
# --------------------------------------------------

def load_csv_files(
    movies_path: Path,
    ratings_path: Path,
    links_path: Path,
) -> tuple[pd.DataFrame, pd.DataFrame]:

    """Read, validate, clean and merge MovieLens CSV files."""

    for path in (movies_path, ratings_path, links_path):
        if not path.exists():
            raise FileNotFoundError(
                f"Required CSV file not found: {path}"
            )

    movies = pd.read_csv(movies_path)
    ratings = pd.read_csv(ratings_path)
    links = pd.read_csv(links_path, dtype={"imdbId": "string"})

    required_movie_cols = {"movieId", "title", "genres"}
    required_rating_cols = {
        "userId", "movieId", "rating", "timestamp"
    }
    required_link_cols = {"movieId", "imdbId"}

    if not required_movie_cols.issubset(movies.columns):
        raise ValueError("Invalid movies.csv columns.")

    if not required_rating_cols.issubset(ratings.columns):
        raise ValueError("Invalid ratings.csv columns.")

    if not required_link_cols.issubset(links.columns):
        raise ValueError("Invalid links.csv columns.")

    # Clean movies
    movies = movies.dropna(
        subset=["movieId", "title"]
    ).copy()

    movies["movieId"] = pd.to_numeric(
        movies["movieId"], errors="coerce"
    )

    movies = movies.dropna(subset=["movieId"])
    movies["movieId"] = movies["movieId"].astype(int)

    movies["title"] = movies["title"].astype(str).str.strip()

    movies = movies.drop_duplicates(
        subset=["movieId"], keep="last"
    )

    # Clean IMDb links
    links = links.dropna(subset=["movieId"]).copy()

    links["movieId"] = pd.to_numeric(
        links["movieId"], errors="coerce"
    )

    links = links.dropna(subset=["movieId"])
    links["movieId"] = links["movieId"].astype(int)

    def make_imdb_id(value: Any) -> str | None:
        text = clean_text(value)

        if not text or not text.isdigit():
            return None

        return "tt" + text.zfill(7)

    links["imdb_id"] = links["imdbId"].apply(make_imdb_id)

    links = links.drop_duplicates(
        subset=["movieId"], keep="last"
    )

    # Attach IMDb IDs to movies
    movies = movies.merge(
        links[["movieId", "imdb_id"]],
        on="movieId",
        how="left",
    )

    # Clean ratings
    ratings = ratings.dropna(
        subset=["userId", "movieId", "rating"]
    ).copy()

    for column in ("userId", "movieId", "rating"):
        ratings[column] = pd.to_numeric(
            ratings[column], errors="coerce"
        )

    ratings = ratings.dropna(
        subset=["userId", "movieId", "rating"]
    )

    ratings["userId"] = ratings["userId"].astype(int)
    ratings["movieId"] = ratings["movieId"].astype(int)

    ratings = ratings[
        ratings["rating"].between(0, 5)
    ]

    ratings = ratings.drop_duplicates(
        subset=["userId", "movieId"], keep="last"
    )

    valid_movie_ids = set(movies["movieId"])

    ratings = ratings[
        ratings["movieId"].isin(valid_movie_ids)
    ].copy()

    return movies, ratings


# --------------------------------------------------
# OMDb API
# --------------------------------------------------

def fetch_omdb_details(
    imdb_id: str,
    session: requests.Session,
) -> dict[str, Any]:

    """Fetch movie details using its IMDb ID."""

    if not OMDB_API_KEY:
        return {
            "Response": "Not queried",
            "Error": "OMDB_API_KEY is not configured",
        }

    params = {
        "apikey": OMDB_API_KEY,
        "i": imdb_id,
    }

    try:
        response = session.get(
            OMDB_URL,
            params=params,
            timeout=15,
        )

        response.raise_for_status()

        payload = response.json()

        if payload.get("Response") != "True":
            return {
                "Response": "False",
                "Error": payload.get(
                    "Error", "Movie not found"
                ),
            }

        # Verify that OMDb returned the requested IMDb ID.
        returned_id = clean_text(payload.get("imdbID"))

        if returned_id != imdb_id:
            return {
                "Response": "False",
                "Error": "IMDb ID mismatch",
            }

        return payload

    except (requests.RequestException, ValueError) as exc:
        return {
            "Response": "Error",
            "Error": str(exc),
        }


# --------------------------------------------------
# Database initialization
# --------------------------------------------------

def initialize_database(
    connection: sqlite3.Connection,
    schema_path: Path,
) -> None:

    """Create database tables using schema.sql."""

    schema_sql = schema_path.read_text(
        encoding="utf-8"
    )

    connection.executescript(schema_sql)


# --------------------------------------------------
# Insert or update movies and genres
# --------------------------------------------------

def upsert_movie(
    connection: sqlite3.Connection,
    movie: pd.Series,
    omdb: dict[str, Any],
    enrich: bool,
) -> None:

    """Insert or update a movie and its genres."""

    movie_id = int(movie["movieId"])

    title = (
        clean_text(movie["title"])
        or f"Unknown movie {movie_id}"
    )

    year = parse_release_year(title)

    source_imdb_id = clean_text(movie.get("imdb_id"))

    if enrich and omdb.get("Response") == "True":

        imdb_id = (
            clean_text(omdb.get("imdbID"))
            or source_imdb_id
        )

        director = clean_text(omdb.get("Director"))
        plot = clean_text(omdb.get("Plot"))
        box_office = clean_text(omdb.get("BoxOffice"))
        runtime = parse_int(omdb.get("Runtime"))
        imdb_rating = parse_float(omdb.get("imdbRating"))
        rated = clean_text(omdb.get("Rated"))

        response_status = "Success"

        enriched_at = datetime.now(
            timezone.utc
        ).isoformat(timespec="seconds")

        year = year or parse_int(omdb.get("Year"))

    else:

        imdb_id = source_imdb_id

        director = None
        plot = None
        box_office = None
        runtime = None
        imdb_rating = None
        rated = None

        response_status = (
            str(omdb.get("Response", "Skipped"))
            if enrich
            else "Skipped"
        )

        enriched_at = None

    connection.execute(
        """
        INSERT INTO movies (
            movie_id,
            title,
            release_year,
            imdb_id,
            director,
            plot,
            box_office,
            runtime_minutes,
            imdb_rating,
            rated,
            response_status,
            last_enriched_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)

        ON CONFLICT(movie_id) DO UPDATE SET

            title = excluded.title,

            release_year = COALESCE(
                excluded.release_year,
                movies.release_year
            ),

            imdb_id = COALESCE(
                excluded.imdb_id,
                movies.imdb_id
            ),

            director = CASE
                WHEN movies.imdb_id IS NOT NULL
                     AND excluded.imdb_id IS NOT NULL
                     AND movies.imdb_id != excluded.imdb_id
                THEN excluded.director
                ELSE COALESCE(excluded.director, movies.director)
            END,

            plot = CASE
                WHEN movies.imdb_id IS NOT NULL
                     AND excluded.imdb_id IS NOT NULL
                     AND movies.imdb_id != excluded.imdb_id
                THEN excluded.plot
                ELSE COALESCE(excluded.plot, movies.plot)
            END,

            box_office = CASE
                WHEN movies.imdb_id IS NOT NULL
                     AND excluded.imdb_id IS NOT NULL
                     AND movies.imdb_id != excluded.imdb_id
                THEN excluded.box_office
                ELSE COALESCE(excluded.box_office, movies.box_office)
            END,

            runtime_minutes = CASE
                WHEN movies.imdb_id IS NOT NULL
                     AND excluded.imdb_id IS NOT NULL
                     AND movies.imdb_id != excluded.imdb_id
                THEN excluded.runtime_minutes
                ELSE COALESCE(
                    excluded.runtime_minutes,
                    movies.runtime_minutes
                )
            END,

            imdb_rating = CASE
                WHEN movies.imdb_id IS NOT NULL
                     AND excluded.imdb_id IS NOT NULL
                     AND movies.imdb_id != excluded.imdb_id
                THEN excluded.imdb_rating
                ELSE COALESCE(excluded.imdb_rating, movies.imdb_rating)
            END,

            rated = CASE
                WHEN movies.imdb_id IS NOT NULL
                     AND excluded.imdb_id IS NOT NULL
                     AND movies.imdb_id != excluded.imdb_id
                THEN excluded.rated
                ELSE COALESCE(excluded.rated, movies.rated)
            END,

            response_status = excluded.response_status,

            last_enriched_at = COALESCE(
                excluded.last_enriched_at,
                movies.last_enriched_at
            )
        """,
        (
            movie_id,
            title,
            year,
            imdb_id,
            director,
            plot,
            box_office,
            runtime,
            imdb_rating,
            rated,
            response_status,
            enriched_at,
        ),
    )

    # Replace movie genres
    raw_genres = (
        clean_text(movie.get("genres"))
        or "(no genres listed)"
    )

    genre_names = [
        genre.strip()
        for genre in raw_genres.split("|")
        if genre.strip()
    ]

    connection.execute(
        "DELETE FROM movie_genres WHERE movie_id = ?",
        (movie_id,),
    )

    for genre_name in genre_names:

        connection.execute(
            """
            INSERT INTO genres (genre_name)
            VALUES (?)
            ON CONFLICT(genre_name) DO NOTHING
            """,
            (genre_name,),
        )

        genre_id = connection.execute(
            """
            SELECT genre_id
            FROM genres
            WHERE genre_name = ?
            """,
            (genre_name,),
        ).fetchone()[0]

        connection.execute(
            """
            INSERT OR IGNORE INTO movie_genres
            (movie_id, genre_id)
            VALUES (?, ?)
            """,
            (movie_id, genre_id),
        )


# --------------------------------------------------
# Load ratings
# --------------------------------------------------

def load_ratings(
    connection: sqlite3.Connection,
    ratings: pd.DataFrame,
) -> int:

    """Insert or update ratings."""

    rows = []

    for row in ratings.itertuples(index=False):

        timestamp = getattr(row, "timestamp", None)

        rated_at = None

        if timestamp is not None and not pd.isna(timestamp):

            try:
                rated_at = datetime.fromtimestamp(
                    int(timestamp),
                    tz=timezone.utc,
                ).isoformat(timespec="seconds")

            except (
                ValueError,
                TypeError,
                OSError,
                OverflowError,
            ):
                rated_at = None

        rows.append(
            (
                int(row.userId),
                int(row.movieId),
                float(row.rating),
                rated_at,
            )
        )

    connection.executemany(
        """
        INSERT INTO ratings (
            user_id,
            movie_id,
            rating,
            rated_at
        )
        VALUES (?, ?, ?, ?)

        ON CONFLICT(user_id, movie_id) DO UPDATE SET

            rating = excluded.rating,
            rated_at = excluded.rated_at
        """,
        rows,
    )

    return len(rows)


# --------------------------------------------------
# Main ETL pipeline
# --------------------------------------------------

def run_pipeline(
    skip_api: bool = False,
    refresh_api: bool = False,
) -> None:

    movies_path = resolve_path(MOVIE_CSV)
    ratings_path = resolve_path(RATINGS_CSV)
    links_path = resolve_path(LINKS_CSV)

    database_path = resolve_path(DATABASE_PATH)

    database_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    print("Step 1/4: Reading MovieLens CSV files...")

    movies, ratings = load_csv_files(
        movies_path,
        ratings_path,
        links_path,
    )

    print(
        f"Loaded {len(movies):,} movies "
        f"and {len(ratings):,} ratings."
    )

    print(
        "Movies with IMDb IDs:",
        f"{movies['imdb_id'].notna().sum():,}",
    )

    print("Step 2/4: Initializing database...")

    connection = sqlite3.connect(database_path)

    connection.execute("PRAGMA foreign_keys = ON")

    initialize_database(
        connection,
        ROOT / "schema.sql",
    )

    session = requests.Session()

    enriched_count = 0
    failed_count = 0
    api_requests_made = 0

    try:

        print("Step 3/4: Transforming and enriching movies...")

        for index, movie in movies.iterrows():

            movie_id = int(movie["movieId"])
            title = str(movie["title"])

            imdb_id = clean_text(movie.get("imdb_id"))

            existing = connection.execute(
                """
                SELECT response_status, imdb_id
                FROM movies
                WHERE movie_id = ?
                """,
                (movie_id,),
            ).fetchone()

            # Retry old records if their stored IMDb ID
            # does not match the MovieLens links.csv ID.
            id_mismatch = (
                existing is not None
                and imdb_id is not None
                and existing[1] != imdb_id
            )

            should_call_api = (
                not skip_api
                and bool(OMDB_API_KEY)
                and api_requests_made < MAX_OMDB_REQUESTS
                and (
                    refresh_api
                    or existing is None
                    or existing[0] != "Success"
                    or id_mismatch
                )
            )

            omdb: dict[str, Any] = {
                "Response": "Skipped"
            }

            if should_call_api:

                if imdb_id:

                    omdb = fetch_omdb_details(
                        imdb_id,
                        session,
                    )

                    api_requests_made += 1

                    time.sleep(
                        max(0.0, API_DELAY_SECONDS)
                    )

                    if omdb.get("Response") == "True":

                        enriched_count += 1

                    else:

                        failed_count += 1

                        print(
                            f"  OMDb: {title} -> "
                            f"{omdb.get('Error', omdb.get('Response'))}"
                        )

                else:

                    omdb = {
                        "Response": "No IMDb ID",
                        "Error": "IMDb ID missing in links.csv",
                    }

                    failed_count += 1

            upsert_movie(
                connection,
                movie,
                omdb,
                enrich=should_call_api,
            )

            if (index + 1) % 250 == 0:

                connection.commit()

                print(
                    f"  Processed {index + 1:,}/"
                    f"{len(movies):,} movies"
                )

        print("Step 4/4: Loading ratings...")

        loaded_ratings = load_ratings(
            connection,
            ratings,
        )

        connection.commit()

        movie_count = connection.execute(
            "SELECT COUNT(*) FROM movies"
        ).fetchone()[0]

        rating_count = connection.execute(
            "SELECT COUNT(*) FROM ratings"
        ).fetchone()[0]

        print("\nETL completed successfully.")

        print(f"Database: {database_path}")

        print(f"Movies in database: {movie_count:,}")

        print(f"Ratings in database: {rating_count:,}")

        print(
            "OMDb successful lookups this run:",
            f"{enriched_count:,}",
        )

        print(
            "OMDb unsuccessful lookups this run:",
            f"{failed_count:,}",
        )

        print(
            "OMDb API requests made:",
            f"{api_requests_made:,}",
        )

        print(
            "Ratings processed this run:",
            f"{loaded_ratings:,}",
        )

        if not OMDB_API_KEY and not skip_api:

            print(
                "NOTE: OMDB_API_KEY is missing. "
                "MovieLens data was loaded without OMDb enrichment."
            )

    except Exception:

        connection.rollback()

        raise

    finally:

        connection.close()
        session.close()


# --------------------------------------------------
# Command-line arguments
# --------------------------------------------------

def main() -> None:

    parser = argparse.ArgumentParser(
        description="Build the MovieLens + OMDb movie data pipeline."
    )

    parser.add_argument(
        "--skip-api",
        action="store_true",
        help="Load CSV data without calling OMDb.",
    )

    parser.add_argument(
        "--refresh-api",
        action="store_true",
        help="Re-query OMDb for every movie.",
    )

    args = parser.parse_args()

    run_pipeline(
        skip_api=args.skip_api,
        refresh_api=args.refresh_api,
    )


if __name__ == "__main__":
    main()
