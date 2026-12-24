"""
MovieLens + OMDb ETL pipeline.

Usage:
    python etl.py
    python etl.py --skip-api
    python etl.py --refresh-api

The script is idempotent: movies and ratings are inserted/updated using stable
primary keys, and movie genres are replaced for each movie on each run.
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

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")

DATABASE_PATH = Path(os.getenv("DATABASE_PATH", "data/movies.db"))
MOVIE_CSV = Path(os.getenv("MOVIE_CSV", "data/movies.csv"))
RATINGS_CSV = Path(os.getenv("RATINGS_CSV", "data/ratings.csv"))
OMDB_API_KEY = os.getenv("OMDB_API_KEY", "").strip()
API_DELAY_SECONDS = float(os.getenv("API_DELAY_SECONDS", "0.25"))
MAX_OMDB_REQUESTS = 900
OMDB_URL = "https://www.omdbapi.com/"


def resolve_path(path: Path) -> Path:
    """Resolve relative paths from the project root."""
    return path if path.is_absolute() else ROOT / path


def parse_release_year(title: str) -> int | None:
    """Extract a four-digit release year from MovieLens titles, if present."""
    match = re.search(r"\((\d{4})\)\s*$", str(title))
    return int(match.group(1)) if match else None


def clean_text(value: Any) -> str | None:
    """Convert blank/null-like values to None."""
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    return None if text in {"", "N/A", "nan", "None"} else text


def parse_int(value: Any) -> int | None:
    text = clean_text(value)
    if not text:
        return None
    match = re.search(r"\d+", text.replace(",", ""))
    return int(match.group()) if match else None


def parse_float(value: Any) -> float | None:
    text = clean_text(value)
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def load_csv_files(movies_path: Path, ratings_path: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read and validate the two required MovieLens CSV files."""
    if not movies_path.exists():
        raise FileNotFoundError(f"Movie CSV not found: {movies_path}")
    if not ratings_path.exists():
        raise FileNotFoundError(f"Ratings CSV not found: {ratings_path}")

    movies = pd.read_csv(movies_path)
    ratings = pd.read_csv(ratings_path)

    required_movie_cols = {"movieId", "title", "genres"}
    required_rating_cols = {"userId", "movieId", "rating", "timestamp"}
    if not required_movie_cols.issubset(movies.columns):
        raise ValueError(f"movies.csv must contain columns: {sorted(required_movie_cols)}")
    if not required_rating_cols.issubset(ratings.columns):
        raise ValueError(f"ratings.csv must contain columns: {sorted(required_rating_cols)}")

    movies = movies.dropna(subset=["movieId", "title"]).copy()
    movies["movieId"] = pd.to_numeric(movies["movieId"], errors="coerce")
    movies = movies.dropna(subset=["movieId"])
    movies["movieId"] = movies["movieId"].astype(int)
    movies["title"] = movies["title"].astype(str).str.strip()
    movies = movies.drop_duplicates(subset=["movieId"], keep="last")

    ratings = ratings.dropna(subset=["userId", "movieId", "rating"]).copy()
    for column in ("userId", "movieId"):
        ratings[column] = pd.to_numeric(ratings[column], errors="coerce")
    ratings["rating"] = pd.to_numeric(ratings["rating"], errors="coerce")
    ratings = ratings.dropna(subset=["userId", "movieId", "rating"])
    ratings["userId"] = ratings["userId"].astype(int)
    ratings["movieId"] = ratings["movieId"].astype(int)
    ratings = ratings[ratings["rating"].between(0, 5)]
    ratings = ratings.drop_duplicates(subset=["userId", "movieId"], keep="last")

    valid_movie_ids = set(movies["movieId"])
    ratings = ratings[ratings["movieId"].isin(valid_movie_ids)].copy()
    return movies, ratings


def fetch_omdb_details(title: str, year: int | None, session: requests.Session) -> dict[str, Any]:
    """Fetch OMDb details by title. Return a safe empty result on API failures."""
    if not OMDB_API_KEY:
        return {"Response": "Not queried", "Error": "OMDB_API_KEY is not configured"}

    params = {"apikey": OMDB_API_KEY, "t": title}
    if year:
        params["y"] = str(year)

    try:
        response = session.get(OMDB_URL, params=params, timeout=15)
        response.raise_for_status()
        payload = response.json()
        if payload.get("Response") != "True":
            return {"Response": "False", "Error": payload.get("Error", "Movie not found")}
        return payload
    except (requests.RequestException, ValueError) as exc:
        return {"Response": "Error", "Error": str(exc)}


def initialize_database(connection: sqlite3.Connection, schema_path: Path) -> None:
    schema_sql = schema_path.read_text(encoding="utf-8")
    connection.executescript(schema_sql)


def upsert_movie(connection: sqlite3.Connection, movie: pd.Series,
                 omdb: dict[str, Any], enrich: bool) -> None:
    movie_id = int(movie["movieId"])
    title = clean_text(movie["title"]) or f"Unknown movie {movie_id}"
    year = parse_release_year(title)

    if enrich and omdb.get("Response") == "True":
        imdb_id = clean_text(omdb.get("imdbID"))
        director = clean_text(omdb.get("Director"))
        plot = clean_text(omdb.get("Plot"))
        box_office = clean_text(omdb.get("BoxOffice"))
        runtime = parse_int(omdb.get("Runtime"))
        imdb_rating = parse_float(omdb.get("imdbRating"))
        rated = clean_text(omdb.get("Rated"))
        response_status = "Success"
        enriched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        # Prefer the year supplied by MovieLens title; otherwise use OMDb year.
        year = year or parse_int(omdb.get("Year"))
    else:
        imdb_id = director = plot = box_office = runtime = imdb_rating = rated = None
        response_status = str(omdb.get("Response", "Skipped")) if enrich else "Skipped"
        enriched_at = None

    connection.execute(
        """
        INSERT INTO movies (
            movie_id, title, release_year, imdb_id, director, plot, box_office,
            runtime_minutes, imdb_rating, rated, response_status, last_enriched_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(movie_id) DO UPDATE SET
            title = excluded.title,
            release_year = COALESCE(excluded.release_year, movies.release_year),
            imdb_id = COALESCE(excluded.imdb_id, movies.imdb_id),
            director = COALESCE(excluded.director, movies.director),
            plot = COALESCE(excluded.plot, movies.plot),
            box_office = COALESCE(excluded.box_office, movies.box_office),
            runtime_minutes = COALESCE(excluded.runtime_minutes, movies.runtime_minutes),
            imdb_rating = COALESCE(excluded.imdb_rating, movies.imdb_rating),
            rated = COALESCE(excluded.rated, movies.rated),
            response_status = excluded.response_status,
            last_enriched_at = COALESCE(excluded.last_enriched_at, movies.last_enriched_at)
        """,
        (movie_id, title, year, imdb_id, director, plot, box_office,
         runtime, imdb_rating, rated, response_status, enriched_at),
    )

    raw_genres = clean_text(movie.get("genres")) or "(no genres listed)"
    genre_names = [g.strip() for g in raw_genres.split("|") if g.strip()]
    connection.execute("DELETE FROM movie_genres WHERE movie_id = ?", (movie_id,))
    for genre_name in genre_names:
        connection.execute(
            "INSERT INTO genres (genre_name) VALUES (?) ON CONFLICT(genre_name) DO NOTHING",
            (genre_name,),
        )
        genre_id = connection.execute(
            "SELECT genre_id FROM genres WHERE genre_name = ?", (genre_name,)
        ).fetchone()[0]
        connection.execute(
            "INSERT OR IGNORE INTO movie_genres (movie_id, genre_id) VALUES (?, ?)",
            (movie_id, genre_id),
        )


def load_ratings(connection: sqlite3.Connection, ratings: pd.DataFrame) -> int:
    rows = []
    for row in ratings.itertuples(index=False):
        timestamp = getattr(row, "timestamp", None)
        rated_at = None
        if timestamp is not None and not pd.isna(timestamp):
            try:
                rated_at = datetime.fromtimestamp(int(timestamp), tz=timezone.utc).isoformat(timespec="seconds")
            except (ValueError, TypeError, OSError, OverflowError):
                rated_at = None
        rows.append((int(row.userId), int(row.movieId), float(row.rating), rated_at))

    connection.executemany(
        """
        INSERT INTO ratings (user_id, movie_id, rating, rated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(user_id, movie_id) DO UPDATE SET
            rating = excluded.rating,
            rated_at = excluded.rated_at
        """,
        rows,
    )
    return len(rows)


def run_pipeline(skip_api: bool = False, refresh_api: bool = False) -> None:
    movies_path = resolve_path(MOVIE_CSV)
    ratings_path = resolve_path(RATINGS_CSV)
    database_path = resolve_path(DATABASE_PATH)
    database_path.parent.mkdir(parents=True, exist_ok=True)

    print("Step 1/4: Reading MovieLens CSV files...")
    movies, ratings = load_csv_files(movies_path, ratings_path)
    print(f"Loaded {len(movies):,} movies and {len(ratings):,} ratings.")

    print("Step 2/4: Initializing database...")
    connection = sqlite3.connect(database_path)
    connection.execute("PRAGMA foreign_keys = ON")
    initialize_database(connection, ROOT / "schema.sql")

    session = requests.Session()
    enriched_count = 0
    failed_count = 0
    try:
        print("Step 3/4: Transforming and enriching movies...")
        api_requests_made = 0
        for index, movie in movies.iterrows():
            movie_id = int(movie["movieId"])
            existing = connection.execute(
                "SELECT response_status FROM movies WHERE movie_id = ?", (movie_id,)
            ).fetchone()

            should_call_api = (
                not skip_api
                and bool(OMDB_API_KEY)
                and api_requests_made < MAX_OMDB_REQUESTS
                and (refresh_api or existing is None or existing[0] not in {"Success"})
)

            omdb: dict[str, Any] = {"Response": "Skipped"}
            if should_call_api:
                title = str(movie["title"])
                omdb = fetch_omdb_details(title, parse_release_year(title), session)
                api_requests_made += 1
                time.sleep(max(0.0, API_DELAY_SECONDS))
                if omdb.get("Response") == "True":
                    enriched_count += 1
                else:
                    failed_count += 1
                    print(f"  OMDb: {title} -> {omdb.get('Error', omdb.get('Response'))}")

            upsert_movie(connection, movie, omdb, enrich=should_call_api)
            if (index + 1) % 250 == 0:
                connection.commit()
                print(f"  Processed {index + 1:,}/{len(movies):,} movies")

        print("Step 4/4: Loading ratings...")
        loaded_ratings = load_ratings(connection, ratings)
        connection.commit()

        movie_count = connection.execute("SELECT COUNT(*) FROM movies").fetchone()[0]
        rating_count = connection.execute("SELECT COUNT(*) FROM ratings").fetchone()[0]
        print("\nETL completed successfully.")
        print(f"Database: {database_path}")
        print(f"Movies in database: {movie_count:,}")
        print(f"Ratings in database: {rating_count:,}")
        print(f"OMDb successful lookups this run: {enriched_count:,}")
        print(f"OMDb unsuccessful/skipped lookups this run: {failed_count:,}")
        print(f"Ratings processed this run: {loaded_ratings:,}")
        if not OMDB_API_KEY and not skip_api:
            print("NOTE: OMDB_API_KEY is missing. MovieLens data was loaded without OMDb enrichment.")
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
        session.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the MovieLens + OMDb movie data pipeline.")
    parser.add_argument("--skip-api", action="store_true", help="Load CSV data without calling OMDb.")
    parser.add_argument("--refresh-api", action="store_true", help="Re-query OMDb for every movie.")
    args = parser.parse_args()
    run_pipeline(skip_api=args.skip_api, refresh_api=args.refresh_api)


if __name__ == "__main__":
    main()
