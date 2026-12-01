-- ============================================================================
-- Phase 0 / Step 0.3: Comprehensive Data Quality Audit
-- Datasets: Netflix Titles (v_netflix) & MovieLens 25M (v_ml_*)
-- Engine:   DuckDB over ZSTD-compressed Parquet views (out-of-core execution)
--
-- Purpose:
--   Audit volume, temporal coverage, missingness, referential integrity,
--   duplicate keys, and domain anomalies BEFORE writing business SQL or ML
--   pipelines. Identifying quirks up front prevents silent bias downstream
--   (e.g., misplaced duration strings in Netflix `rating`, unparseable dates,
--   negative acquisition lags, or '(no genres listed)' sentinels).
-- ============================================================================


-- @section: 1. Table Volume & Entity Cardinality
SELECT
    'v_netflix' AS dataset,
    COUNT(*) AS total_rows,
    'show_id' AS primary_entity,
    COUNT(DISTINCT show_id) AS distinct_primary,
    'title' AS secondary_entity,
    COUNT(DISTINCT title) AS distinct_secondary
FROM v_netflix

UNION ALL

SELECT
    'v_ml_ratings' AS dataset,
    COUNT(*) AS total_rows,
    'userId' AS primary_entity,
    COUNT(DISTINCT userId) AS distinct_primary,
    'movieId' AS secondary_entity,
    COUNT(DISTINCT movieId) AS distinct_secondary
FROM v_ml_ratings

UNION ALL

SELECT
    'v_ml_movies' AS dataset,
    COUNT(*) AS total_rows,
    'movieId' AS primary_entity,
    COUNT(DISTINCT movieId) AS distinct_primary,
    'title' AS secondary_entity,
    COUNT(DISTINCT title) AS distinct_secondary
FROM v_ml_movies

UNION ALL

SELECT
    'v_ml_tags' AS dataset,
    COUNT(*) AS total_rows,
    'userId' AS primary_entity,
    COUNT(DISTINCT userId) AS distinct_primary,
    'movieId' AS secondary_entity,
    COUNT(DISTINCT movieId) AS distinct_secondary
FROM v_ml_tags;


-- @section: 2. Date & UNIX Timestamp Range Audit
-- Performance note: Computing MIN/MAX on raw integer UNIX timestamps BEFORE
-- calling TO_TIMESTAMP allows DuckDB to leverage Parquet row-group statistics
-- instead of converting 25M timestamps row-by-row.
WITH netflix_dates AS (
    SELECT
        date_added,
        -- TRY_STRPTIME safely returns NULL on malformed strings instead of failing;
        -- TRIM handles leading whitespace present in Kaggle's raw date_added field.
        TRY_STRPTIME(TRIM(date_added), '%B %d, %Y')::DATE AS parsed_date_added,
        release_year
    FROM v_netflix
)
SELECT
    'v_netflix (date_added)' AS source_field,
    CAST(MIN(parsed_date_added) AS VARCHAR) AS min_value,
    CAST(MAX(parsed_date_added) AS VARCHAR) AS max_value,
    COUNT(*) FILTER (WHERE date_added IS NULL OR TRIM(date_added) = '') AS null_or_blank_rows,
    COUNT(*) FILTER (
        WHERE date_added IS NOT NULL
          AND TRIM(date_added) <> ''
          AND parsed_date_added IS NULL
    ) AS invalid_or_unparseable_rows
FROM netflix_dates

UNION ALL

SELECT
    'v_netflix (release_year)' AS source_field,
    CAST(MIN(release_year) AS VARCHAR) AS min_value,
    CAST(MAX(release_year) AS VARCHAR) AS max_value,
    COUNT(*) FILTER (WHERE release_year IS NULL) AS null_or_blank_rows,
    COUNT(*) FILTER (WHERE release_year < 1900 OR release_year > 2026) AS invalid_or_unparseable_rows
FROM v_netflix

UNION ALL

SELECT
    'v_ml_ratings (timestamp -> UTC date)' AS source_field,
    CAST(CAST(TO_TIMESTAMP(MIN("timestamp")) AS DATE) AS VARCHAR) AS min_value,
    CAST(CAST(TO_TIMESTAMP(MAX("timestamp")) AS DATE) AS VARCHAR) AS max_value,
    COUNT(*) FILTER (WHERE "timestamp" IS NULL) AS null_or_blank_rows,
    COUNT(*) FILTER (WHERE "timestamp" <= 0) AS invalid_or_unparseable_rows
FROM v_ml_ratings

UNION ALL

SELECT
    'v_ml_tags (timestamp -> UTC date)' AS source_field,
    CAST(CAST(TO_TIMESTAMP(MIN("timestamp")) AS DATE) AS VARCHAR) AS min_value,
    CAST(CAST(TO_TIMESTAMP(MAX("timestamp")) AS DATE) AS VARCHAR) AS max_value,
    COUNT(*) FILTER (WHERE "timestamp" IS NULL) AS null_or_blank_rows,
    COUNT(*) FILTER (WHERE "timestamp" <= 0) AS invalid_or_unparseable_rows
FROM v_ml_tags;


-- @section: 3. Null & Blank Profile — Netflix Catalog (v_netflix)
-- Checking both IS NULL and TRIM(col) = '' catches empty strings exported by CSV tools.
WITH stats AS (
    SELECT
        COUNT(*) AS n,
        COUNT(*) FILTER (WHERE director IS NULL OR TRIM(director) = '') AS director_miss,
        COUNT(*) FILTER (WHERE "cast" IS NULL OR TRIM("cast") = '') AS cast_miss,
        COUNT(*) FILTER (WHERE country IS NULL OR TRIM(country) = '') AS country_miss,
        COUNT(*) FILTER (WHERE date_added IS NULL OR TRIM(date_added) = '') AS date_added_miss,
        COUNT(*) FILTER (WHERE release_year IS NULL) AS release_year_miss,
        COUNT(*) FILTER (WHERE rating IS NULL OR TRIM(rating) = '') AS rating_miss,
        COUNT(*) FILTER (WHERE duration IS NULL OR TRIM(duration) = '') AS duration_miss,
        COUNT(*) FILTER (WHERE listed_in IS NULL OR TRIM(listed_in) = '') AS listed_in_miss
    FROM v_netflix
)
SELECT column_name, missing_rows, ROUND(100.0 * missing_rows / NULLIF(n, 0), 2) AS missing_pct
FROM (
    SELECT 'director' AS column_name, director_miss AS missing_rows, n FROM stats
    UNION ALL SELECT 'cast', cast_miss, n FROM stats
    UNION ALL SELECT 'country', country_miss, n FROM stats
    UNION ALL SELECT 'date_added', date_added_miss, n FROM stats
    UNION ALL SELECT 'release_year', release_year_miss, n FROM stats
    UNION ALL SELECT 'rating', rating_miss, n FROM stats
    UNION ALL SELECT 'duration', duration_miss, n FROM stats
    UNION ALL SELECT 'listed_in', listed_in_miss, n FROM stats
) AS unpivoted
ORDER BY missing_pct DESC, column_name;


-- @section: 4. Null Profile & Referential Integrity — MovieLens 25M
SELECT
    'v_ml_ratings: null userId/movieId/rating/timestamp' AS check_name,
    COUNT(*) FILTER (
        WHERE userId IS NULL OR movieId IS NULL OR rating IS NULL OR "timestamp" IS NULL
    ) AS issue_rows,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE userId IS NULL OR movieId IS NULL OR rating IS NULL OR "timestamp" IS NULL
        ) / NULLIF(COUNT(*), 0),
        4
    ) AS issue_pct
FROM v_ml_ratings

UNION ALL

SELECT
    'v_ml_movies: null title or genres' AS check_name,
    COUNT(*) FILTER (WHERE title IS NULL OR TRIM(title) = '' OR genres IS NULL OR TRIM(genres) = '') AS issue_rows,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE title IS NULL OR TRIM(title) = '' OR genres IS NULL OR TRIM(genres) = ''
        ) / NULLIF(COUNT(*), 0),
        4
    ) AS issue_pct
FROM v_ml_movies

UNION ALL

SELECT
    'v_ml_movies: sentinel "(no genres listed)"' AS check_name,
    COUNT(*) FILTER (WHERE genres = '(no genres listed)') AS issue_rows,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE genres = '(no genres listed)') / NULLIF(COUNT(*), 0),
        4
    ) AS issue_pct
FROM v_ml_movies

UNION ALL

SELECT
    'v_ml_tags: null or blank tag text' AS check_name,
    COUNT(*) FILTER (WHERE tag IS NULL OR TRIM(tag) = '') AS issue_rows,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE tag IS NULL OR TRIM(tag) = '') / NULLIF(COUNT(*), 0),
        4
    ) AS issue_pct
FROM v_ml_tags

UNION ALL

-- Referential integrity: ratings pointing to a movieId absent from v_ml_movies
SELECT
    'v_ml_ratings: orphan movieId (not in v_ml_movies)' AS check_name,
    COUNT(*) AS issue_rows,
    ROUND(100.0 * COUNT(*) / NULLIF((SELECT COUNT(*) FROM v_ml_ratings), 0), 4) AS issue_pct
FROM v_ml_ratings r
WHERE NOT EXISTS (
    SELECT 1 FROM v_ml_movies m WHERE m.movieId = r.movieId
)

UNION ALL

SELECT
    'v_ml_tags: orphan movieId (not in v_ml_movies)' AS check_name,
    COUNT(*) AS issue_rows,
    ROUND(100.0 * COUNT(*) / NULLIF((SELECT COUNT(*) FROM v_ml_tags), 0), 4) AS issue_pct
FROM v_ml_tags t
WHERE NOT EXISTS (
    SELECT 1 FROM v_ml_movies m WHERE m.movieId = t.movieId
);


-- @section: 5. Duplicate Key Audit (Primary & Semantic Business Keys)
SELECT
    'v_netflix: duplicate show_id (PK)' AS duplicate_check,
    COUNT(*) - COUNT(DISTINCT show_id) AS excess_duplicate_rows
FROM v_netflix

UNION ALL

SELECT
    'v_netflix: duplicate (title, type, release_year)' AS duplicate_check,
    COALESCE(SUM(cnt - 1), 0) AS excess_duplicate_rows
FROM (
    SELECT COUNT(*) AS cnt
    FROM v_netflix
    GROUP BY LOWER(TRIM(title)), type, release_year
    HAVING COUNT(*) > 1
) AS dup_netflix

UNION ALL

SELECT
    'v_ml_movies: duplicate movieId (PK)' AS duplicate_check,
    COUNT(*) - COUNT(DISTINCT movieId) AS excess_duplicate_rows
FROM v_ml_movies

UNION ALL

-- Different movieIds occasionally map to the exact same title string in MovieLens;
-- flagging this avoids double-counting titles if aggregating by title instead of movieId.
SELECT
    'v_ml_movies: duplicate exact title across movieIds' AS duplicate_check,
    COUNT(*) - COUNT(DISTINCT title) AS excess_duplicate_rows
FROM v_ml_movies

UNION ALL

SELECT
    'v_ml_ratings: duplicate (userId, movieId) pair' AS duplicate_check,
    COALESCE(SUM(cnt - 1), 0) AS excess_duplicate_rows
FROM (
    SELECT COUNT(*) AS cnt
    FROM v_ml_ratings
    GROUP BY userId, movieId
    HAVING COUNT(*) > 1
) AS dup_ratings

UNION ALL

SELECT
    'v_ml_tags: duplicate (userId, movieId, lower(tag))' AS duplicate_check,
    COALESCE(SUM(cnt - 1), 0) AS excess_duplicate_rows
FROM (
    SELECT COUNT(*) AS cnt
    FROM v_ml_tags
    WHERE tag IS NOT NULL
    GROUP BY userId, movieId, LOWER(TRIM(tag))
    HAVING COUNT(*) > 1
) AS dup_tags;


-- @section: 6. Domain & Out-of-Range Anomaly Checks
WITH netflix_parsed AS (
    SELECT
        show_id,
        type,
        rating,
        duration,
        release_year,
        EXTRACT(YEAR FROM TRY_STRPTIME(TRIM(date_added), '%B %d, %Y')) AS year_added
    FROM v_netflix
)
SELECT
    'v_netflix: negative acquisition lag (year_added < release_year)' AS anomaly_check,
    COUNT(*) FILTER (WHERE year_added IS NOT NULL AND year_added < release_year) AS flagged_rows,
    'Handle explicitly in Step 1.3 (pre-release/catalog metadata quirk)' AS analytical_action
FROM netflix_parsed

UNION ALL

-- Famous Kaggle Netflix anomaly: a few rows have duration ('74 min') shifted into `rating`
SELECT
    'v_netflix: duration string misplaced in rating column' AS anomaly_check,
    COUNT(*) FILTER (WHERE rating LIKE '%min%') AS flagged_rows,
    'Exclude or clean when profiling maturity ratings / duration' AS analytical_action
FROM netflix_parsed

UNION ALL

SELECT
    'v_netflix: unexpected content type (not Movie or TV Show)' AS anomaly_check,
    COUNT(*) FILTER (WHERE type NOT IN ('Movie', 'TV Show') OR type IS NULL) AS flagged_rows,
    'Verify binary catalog taxonomy before YoY mix metrics' AS analytical_action
FROM netflix_parsed

UNION ALL

SELECT
    'v_ml_ratings: rating outside [0.5, 5.0]' AS anomaly_check,
    COUNT(*) FILTER (WHERE rating < 0.5 OR rating > 5.0) AS flagged_rows,
    'Must be zero for valid MovieLens half-star scale' AS analytical_action
FROM v_ml_ratings

UNION ALL

SELECT
    'v_ml_ratings: rating not on 0.5-star grid' AS anomaly_check,
    COUNT(*) FILTER (
        WHERE rating IS NOT NULL
          AND MOD(CAST(ROUND(rating * 10) AS INTEGER), 5) <> 0
    ) AS flagged_rows,
    'Validates clean discrete scale prior to variance & Bayesian ranking' AS analytical_action
FROM v_ml_ratings;


-- @section: 7. MovieLens Ratings Empirical Distribution Snapshot (Baseline Reference)
-- Establishes empirical mean/dispersion early (used later as Bayesian prior C in Step 2.2
-- and baseline variance reference for Power Analysis in Phase 3).
SELECT
    COUNT(*) AS total_ratings,
    MIN(rating) AS min_rating,
    QUANTILE_CONT(rating, 0.25) AS p25_rating,
    MEDIAN(rating) AS median_rating,
    ROUND(AVG(rating), 4) AS mean_rating,
    QUANTILE_CONT(rating, 0.75) AS p75_rating,
    MAX(rating) AS max_rating,
    ROUND(STDDEV_SAMP(rating), 4) AS stddev_rating
FROM v_ml_ratings;
