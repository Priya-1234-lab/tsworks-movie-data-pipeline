-- 1. Which movie has the highest average rating?
-- Minimum rating count is not specified in the assignment.
SELECT
    m.movie_id,
    m.title,
    ROUND(AVG(r.rating), 2) AS average_rating,
    COUNT(*) AS rating_count
FROM movies AS m
JOIN ratings AS r ON r.movie_id = m.movie_id
GROUP BY m.movie_id, m.title
ORDER BY average_rating DESC, rating_count DESC, m.title
LIMIT 1;


-- 2. Top 5 genres with the highest average rating.
-- Each rating contributes to every genre assigned to that movie.
SELECT
    g.genre_name,
    ROUND(AVG(r.rating), 2) AS average_rating,
    COUNT(*) AS rating_count
FROM genres AS g
JOIN movie_genres AS mg ON mg.genre_id = g.genre_id
JOIN ratings AS r ON r.movie_id = mg.movie_id
GROUP BY g.genre_id, g.genre_name
ORDER BY average_rating DESC, rating_count DESC, g.genre_name
LIMIT 5;


-- 3. Director with the most movies in this dataset.
-- Movies without a director are excluded.
SELECT
    director,
    COUNT(*) AS movie_count
FROM movies
WHERE director IS NOT NULL
  AND TRIM(director) <> ''
GROUP BY director
ORDER BY movie_count DESC, director
LIMIT 1;


-- 4. Average rating of movies released each year.
SELECT
    m.release_year,
    ROUND(AVG(r.rating), 2) AS average_rating,
    COUNT(*) AS rating_count
FROM movies AS m
JOIN ratings AS r ON r.movie_id = m.movie_id
WHERE m.release_year IS NOT NULL
GROUP BY m.release_year
ORDER BY m.release_year;
