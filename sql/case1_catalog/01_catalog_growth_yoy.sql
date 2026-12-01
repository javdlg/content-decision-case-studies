-- ============================================================================
-- Phase 1 / Step 1.1: Netflix Catalog Growth, YoY Momentum & Rolling 3-Year Mix
-- Source View: v_netflix (Parquet-backed DuckDB view)
--
-- Business Question:
--   How fast has Netflix expanded its Movie vs. TV Show catalog year-over-year,
--   and how has the structural content mix shifted on a smoothed 3-year basis?
--
-- Key Analytical Safeguards (informed by Phase 0 Data Quality Audit):
--   1. Exclude 10 rows (0.11%) with NULL date_added explicitly documented here.
--   2. Build a dense (year_added x type) calendar spine BEFORE applying LAG()
--      and rolling windows. Without a dense spine, early sparse years where TV
--      Show additions = 0 would cause LAG() to jump multi-year gaps instead of
--      true YoY comparisons.
--   3. Compute rolling 3-year share as a ratio of rolling sums (weighted by
--      volume) rather than an unweighted average of annual percentages, avoiding
--      distortion from low-volume bootstrap years.
--   4. Flag the final calendar year dynamically as `is_partial_year` whenever
--      the dataset ends before Dec 31 (here: 2021-09-25, ~9 months of data) so
--      right-censoring is never misread as a true YoY catalog contraction.
-- ============================================================================

-- @section: Netflix Annual Catalog Additions, YoY Growth & Rolling 3-Year Mix

-- [STEP 1] Staging & Hygiene: parse raw text dates safely and isolate null records
-- Business logic: keep data-quality filters explicit at the top of the query so
-- stakeholders can audit exactly how many rows (10 rows = 0.11%) are excluded.
WITH parsed_catalog AS (
    SELECT
        show_id,
        type,
        TRY_STRPTIME(TRIM(date_added), '%B %d, %Y')::DATE AS added_date
    FROM v_netflix
    WHERE date_added IS NOT NULL
      AND TRIM(date_added) <> ''
),

-- [STEP 2] Calendar Spine & Temporal Bounds: generate every year without gaps
-- Business logic: missing years mean "0 additions", not "non-existent year".
-- Also captures max_observed_date dynamically to detect right-censoring in 2021.
date_bounds AS (
    SELECT
        CAST(EXTRACT(YEAR FROM MIN(added_date)) AS BIGINT) AS min_year,
        CAST(EXTRACT(YEAR FROM MAX(added_date)) AS BIGINT) AS max_year,
        MAX(added_date) AS max_observed_date
    FROM parsed_catalog
),

year_spine AS (
    SELECT
        CAST(UNNEST(GENERATE_SERIES(min_year, max_year)) AS INTEGER) AS year_added,
        max_year,
        max_observed_date
    FROM date_bounds
),

content_types AS (
    SELECT DISTINCT type
    FROM parsed_catalog
    WHERE type IS NOT NULL
),

-- [STEP 3] Base Aggregation & Dense Grain (1 row = 1 year_added x 1 content type)
-- Business logic: lock exact output grain and zero-fill missing (year, type)
-- combinations BEFORE applying LAG() so YoY never jumps multi-year gaps.
annual_counts AS (
    SELECT
        CAST(EXTRACT(YEAR FROM added_date) AS INTEGER) AS year_added,
        type,
        COUNT(*) AS additions
    FROM parsed_catalog
    WHERE added_date IS NOT NULL
    GROUP BY 1, 2
),

dense_annual AS (
    SELECT
        ys.year_added,
        ct.type,
        (
            ys.year_added = ys.max_year
            AND (
                EXTRACT(MONTH FROM ys.max_observed_date) < 12
                OR EXTRACT(DAY FROM ys.max_observed_date) < 31
            )
        ) AS is_partial_year,
        COALESCE(ac.additions, 0) AS additions
    FROM year_spine ys
    CROSS JOIN content_types ct
    LEFT JOIN annual_counts ac
        ON ys.year_added = ac.year_added
       AND ct.type = ac.type
),

-- [STEP 4] Annual Mix Denominator (Partition Window Function)
-- Business logic: absolute volume hides portfolio shifts; attach total catalog
-- additions per year on every row without requiring a self-join.
annual_with_totals AS (
    SELECT
        year_added,
        type,
        is_partial_year,
        additions,
        SUM(additions) OVER (PARTITION BY year_added) AS annual_total_additions
    FROM dense_annual
),

-- [STEP 5] Temporal Dynamics: Tactical YoY (LAG) + Structural 3-Year Rolling Sums
-- Business logic: pair short-term YoY momentum with a 3-year rolling window that
-- smooths multi-year licensing/production noise. Accumulate numerator & denominator
-- separately to compute a volume-weighted share (ratio of sums, not mean of shares).
windowed_metrics AS (
    SELECT
        year_added,
        type,
        is_partial_year,
        additions,
        annual_total_additions,
        LAG(additions, 1) OVER (
            PARTITION BY type
            ORDER BY year_added
        ) AS prev_year_additions,
        -- RANGE BETWEEN 2 PRECEDING AND CURRENT ROW enforces an exact 3-calendar-year
        -- window [t-2, t] aligned with our dense integer year spine.
        SUM(additions) OVER (
            PARTITION BY type
            ORDER BY year_added
            RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS rolling_3y_type_additions,
        SUM(annual_total_additions) OVER (
            PARTITION BY type
            ORDER BY year_added
            RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS rolling_3y_total_additions
    FROM annual_with_totals
)

-- [STEP 6] Executive Output & Safe Ratios (guard against division by zero)
SELECT
    year_added,
    type,
    is_partial_year,
    additions,
    annual_total_additions,
    ROUND(100.0 * additions / NULLIF(annual_total_additions, 0), 2) AS annual_type_share_pct,
    prev_year_additions,
    -- NULLIF prevents division-by-zero when prior-year additions were 0
    ROUND(
        100.0 * (additions - prev_year_additions) / NULLIF(prev_year_additions, 0),
        2
    ) AS yoy_growth_pct,
    rolling_3y_type_additions,
    rolling_3y_total_additions,
    -- Volume-weighted 3-year rolling share (ratio of rolling sums, not mean of shares)
    ROUND(
        100.0 * rolling_3y_type_additions / NULLIF(rolling_3y_total_additions, 0),
        2
    ) AS rolling_3y_share_pct
FROM windowed_metrics
ORDER BY year_added, type;
