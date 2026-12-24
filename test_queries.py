import sqlite3

connection = sqlite3.connect("data/movies.db")

queries = {
    "Highest Rated Movie": """
        SELECT m.title, ROUND(AVG(r.rating), 2) AS avg_rating
        FROM movies m
        JOIN ratings r ON m.movie_id = r.movie_id
        GROUP BY m.movie_id
        ORDER BY avg_rating DESC
        LIMIT 1;
    """,

    "Top 5 Genres": """
        SELECT g.genre_name, ROUND(AVG(r.rating), 2) AS avg_rating
        FROM genres g
        JOIN movie_genres mg ON g.genre_id = mg.genre_id
        JOIN ratings r ON mg.movie_id = r.movie_id
        GROUP BY g.genre_id
        ORDER BY avg_rating DESC
        LIMIT 5;
    """,

    "Director with Most Movies": """
        SELECT director, COUNT(*) AS movie_count
        FROM movies
        WHERE director IS NOT NULL
        GROUP BY director
        ORDER BY movie_count DESC
        LIMIT 1;
    """,

    "Average Rating by Year": """
        SELECT release_year, ROUND(AVG(r.rating), 2)
        FROM movies m
        JOIN ratings r ON m.movie_id = r.movie_id
        WHERE release_year IS NOT NULL
        GROUP BY release_year
        ORDER BY release_year;
    """
}

for title, query in queries.items():
    print(f"\n--- {title} ---")
    for row in connection.execute(query).fetchall():
        print(row)

connection.close()