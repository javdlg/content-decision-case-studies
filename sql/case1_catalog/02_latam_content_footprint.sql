-- ============================================================================
-- Phase 1 / Step 1.2: LATAM Content Footprint vs. US & Global Benchmarks
-- Source View: v_netflix (Parquet-backed DuckDB view)
--
-- Business Question:
--   How large is Netflix's production footprint across core LATAM markets
--   (Mexico, Brazil, Argentina, Colombia, Chile) compared to the US and Global
--   catalog in volume, Movie/TV Show mix, co-production intensity, and top genres?
--
-- Key Analytical Safeguards (informed by Phase 0 Data Quality Audit):
--   1. Explicit Denominator Hygiene: 831 titles (9.44%) have NULL `country`.
--      Catalog shares are computed over country-attributed titles (~7,976) rather
--      than silently diluting shares with unattributed records.
--   2. Safe Multi-Value Normalization: `country` and `listed_in` contain comma-
--      separated lists (including leading/trailing commas that create blank tokens).
--      We split, TRIM, and filter empty tokens explicitly.
--   3. Prevent Double-Explosion Fan-Out: Exploding `country` AND `listed_in` in
--      the same table before counting titles would inflate multi-genre titles by
--      2x-3x. We keep country-level volume/mix isolated from genre explosion.
--   4. Deduplicated Regional Rollups: `LATAM Core (5 Markets)` uses DISTINCT
--      `show_id` so intra-LATAM co-productions (e.g., Argentina + Mexico) are
--      counted once at the regional level instead of summed across countries.
-- ============================================================================

-- @section: LATAM Markets vs. US & Global Benchmarks (Volume, Mix & Top 3 Genres)

-- [STEP 1] Country Normalization: split comma-separated `country` into 1 row per (title, country)
-- Business logic: co-productions credit every participating country; filtering empty
-- tokens handles malformed raw strings such as ", South Korea" or "United States, ".
WITH exploded_countries AS (
    SELECT DISTINCT
        show_id,
        type,
        TRIM(UNNEST(STRING_SPLIT(country, ','))) AS country_clean
    FROM v_netflix
    WHERE country IS NOT NULL
      AND TRIM(country) <> ''
),

clean_countries AS (
    SELECT
        show_id,
        type,
        country_clean
    FROM exploded_countries
    WHERE country_clean <> ''
),

-- [STEP 2] Co-Production Metadata & Attributed Catalog Denominator
-- Business logic: count participating countries per title to measure cross-border
-- co-production reliance, and capture the exact non-null country catalog denominator.
title_country_counts AS (
    SELECT
        show_id,
        COUNT(DISTINCT country_clean) AS num_countries
    FROM clean_countries
    GROUP BY show_id
),

global_denominator AS (
    SELECT COUNT(DISTINCT show_id) AS total_attributed_titles
    FROM clean_countries
),

-- [STEP 3] Market & Benchmark Assignment (1 unique row per market x show_id)
-- Business logic: stack individual LATAM markets, a deduplicated LATAM Core rollup,
-- the US hub, and the Global attributed baseline into one comparable grain.
market_assignments AS (
    SELECT DISTINCT
        country_clean AS market,
        CASE country_clean
            WHEN 'Mexico'        THEN 1
            WHEN 'Brazil'        THEN 2
            WHEN 'Argentina'     THEN 3
            WHEN 'Colombia'      THEN 4
            WHEN 'Chile'         THEN 5
            WHEN 'United States' THEN 7
        END AS sort_order,
        show_id,
        type
    FROM clean_countries
    WHERE country_clean IN (
        'Argentina', 'Mexico', 'Brazil', 'Colombia', 'Chile', 'United States'
    )

    UNION ALL

    -- Deduplicated regional rollup prevents double-counting intra-LATAM co-productions
    SELECT DISTINCT
        'LATAM Core (5 Markets)' AS market,
        6 AS sort_order,
        show_id,
        type
    FROM clean_countries
    WHERE country_clean IN ('Argentina', 'Mexico', 'Brazil', 'Colombia', 'Chile')

    UNION ALL

    SELECT DISTINCT
        'Global (All Attributed)' AS market,
        8 AS sort_order,
        show_id,
        type
    FROM clean_countries
),

-- [STEP 4] Volume, Movie/TV Show Mix & Co-Production Rate (isolated from genres)
-- Business logic: compute all title-level KPIs BEFORE joining exploded genres so
-- multi-genre tags never cause multiplicative fan-out in volume or mix ratios.
market_volume_mix AS (
    SELECT
        ma.market,
        ma.sort_order,
        COUNT(DISTINCT ma.show_id) AS total_titles,
        COUNT(DISTINCT ma.show_id) FILTER (WHERE ma.type = 'Movie') AS movies,
        COUNT(DISTINCT ma.show_id) FILTER (WHERE ma.type = 'TV Show') AS tv_shows,
        COUNT(DISTINCT ma.show_id) FILTER (WHERE tcc.num_countries > 1) AS coproductions
    FROM market_assignments ma
    INNER JOIN title_country_counts tcc
        ON ma.show_id = tcc.show_id
    GROUP BY ma.market, ma.sort_order
),

-- [STEP 5] Genre Normalization & Top-3 Ranking per Market (separate branch)
-- Business logic: normalize `listed_in` independently, count distinct titles per
-- (market, genre), rank with ROW_NUMBER(), and collapse the Top 3 into one executive string.
exploded_genres AS (
    SELECT DISTINCT
        show_id,
        TRIM(UNNEST(STRING_SPLIT(listed_in, ','))) AS genre_clean
    FROM v_netflix
    WHERE listed_in IS NOT NULL
      AND TRIM(listed_in) <> ''
),

genre_ranked AS (
    SELECT
        ma.market,
        eg.genre_clean,
        COUNT(DISTINCT ma.show_id) AS genre_titles,
        ROW_NUMBER() OVER (
            PARTITION BY ma.market
            ORDER BY COUNT(DISTINCT ma.show_id) DESC, eg.genre_clean ASC
        ) AS genre_rank
    FROM market_assignments ma
    INNER JOIN exploded_genres eg
        ON ma.show_id = eg.show_id
    WHERE eg.genre_clean <> ''
    GROUP BY ma.market, eg.genre_clean
),

market_top_genres AS (
    SELECT
        market,
        STRING_AGG(
            genre_clean || ' (' || CAST(genre_titles AS VARCHAR) || ')',
            ', '
            ORDER BY genre_rank
        ) AS top_3_genres
    FROM genre_ranked
    WHERE genre_rank <= 3
    GROUP BY market
)

-- [STEP 6] Executive Benchmark Output
SELECT
    mv.market,
    mv.total_titles,
    ROUND(100.0 * mv.total_titles / NULLIF(gd.total_attributed_titles, 0), 2) AS share_of_attributed_pct,
    mv.movies,
    mv.tv_shows,
    ROUND(100.0 * mv.movies / NULLIF(mv.total_titles, 0), 2) AS movie_share_pct,
    ROUND(100.0 * mv.tv_shows / NULLIF(mv.total_titles, 0), 2) AS tv_show_share_pct,
    ROUND(100.0 * mv.coproductions / NULLIF(mv.total_titles, 0), 2) AS coproduction_share_pct,
    mtg.top_3_genres
FROM market_volume_mix mv
CROSS JOIN global_denominator gd
LEFT JOIN market_top_genres mtg
    ON mv.market = mtg.market
ORDER BY mv.sort_order;
