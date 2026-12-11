-- ============================================================================
-- Phase 1 / Step 1.3: Content Acquisition Lag & Catalog Freshness Analysis
-- Source View: v_netflix (Parquet-backed DuckDB view)
--
-- Business Question:
--   How "fresh" is Netflix's catalog across Movies vs. TV Shows and across
--   genres? Which categories rely on fresh originals/Pay-1 releases (0-1 yr lag)
--   versus deep back-catalog licensing (6+ yr lag)?
--
-- Key Analytical Safeguards (informed by Phase 0 Data Quality Audit):
--   1. Quarantine Negative Acquisition Lags: Phase 0 uncovered 14 titles where
--      `year_added < release_year` (typically multi-season TV shows whose
--      `release_year` reflects a newer season than initial onboarding). We count
--      and expose these anomalies explicitly instead of letting negative numbers
--      contaminate percentiles or silently dropping them.
--   2. Percentiles Over Means: Release years span back to 1925, creating heavy
--      right-skew. We report P25, Median (P50), P75, and P90 via PERCENTILE_CONT
--      alongside Mean so the skew gap is visible.
--   3. Minimum Sample Guardrail (n >= 50): Genre-level percentiles require enough
--      titles to be decision-grade and avoid small-sample volatility.
-- ============================================================================


-- @section: 1. Acquisition Lag & Freshness Tiers by Content Type

-- [STEP 1] Staging & Lag Calculation: parse `date_added` and compute calendar-year lag
-- Business logic: exclude the 10 rows (0.11%) with NULL `date_added`; keep negative
-- lags temporarily so Step 2 can quantify and report them transparently.
WITH base_lags AS (
    SELECT
        show_id,
        type,
        release_year,
        CAST(EXTRACT(YEAR FROM TRY_STRPTIME(TRIM(date_added), '%B %d, %Y')::DATE) AS INTEGER) AS year_added,
        CAST(EXTRACT(YEAR FROM TRY_STRPTIME(TRIM(date_added), '%B %d, %Y')::DATE) AS INTEGER)
            - release_year AS acquisition_lag
    FROM v_netflix
    WHERE date_added IS NOT NULL
      AND TRIM(date_added) <> ''
      AND release_year IS NOT NULL
),

-- [STEP 2] Anomaly Accounting: isolate negative acquisition lags (year_added < release_year)
-- Business logic: surfacing excluded anomaly counts per content type demonstrates
-- auditability and confirms whether anomalies cluster in TV Shows (season renewals).
lag_anomalies AS (
    SELECT
        type,
        COUNT(*) AS excluded_negative_lags
    FROM base_lags
    WHERE acquisition_lag < 0
    GROUP BY type
),

-- [STEP 3] Clean Distribution & Strategic Freshness Buckets (lag >= 0)
-- Business logic: 0-1 yr = Fresh Originals / Pay-1 releases; 2-5 yr = Recent Library;
-- 6+ yr = Deep Back-Catalog licensing.
valid_lags AS (
    SELECT
        show_id,
        type,
        acquisition_lag
    FROM base_lags
    WHERE acquisition_lag >= 0
)

-- [STEP 4] Executive Summary by Content Type (Percentiles + Mean + Freshness Mix)
SELECT
    v.type,
    COUNT(*) AS valid_titles,
    COALESCE(a.excluded_negative_lags, 0) AS excluded_negative_lags,
    ROUND(100.0 * COUNT(*) FILTER (WHERE v.acquisition_lag <= 1) / NULLIF(COUNT(*), 0), 2) AS fresh_0_1y_pct,
    ROUND(100.0 * COUNT(*) FILTER (WHERE v.acquisition_lag BETWEEN 2 AND 5) / NULLIF(COUNT(*), 0), 2) AS recent_2_5y_pct,
    ROUND(100.0 * COUNT(*) FILTER (WHERE v.acquisition_lag >= 6) / NULLIF(COUNT(*), 0), 2) AS back_catalog_6y_plus_pct,
    ROUND(PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY v.acquisition_lag), 1) AS p25_lag_yrs,
    ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY v.acquisition_lag), 1) AS median_lag_yrs,
    ROUND(PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY v.acquisition_lag), 1) AS p75_lag_yrs,
    ROUND(PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY v.acquisition_lag), 1) AS p90_lag_yrs,
    ROUND(AVG(v.acquisition_lag), 2) AS mean_lag_yrs
FROM valid_lags v
LEFT JOIN lag_anomalies a
    ON v.type = a.type
GROUP BY v.type, a.excluded_negative_lags
ORDER BY v.type;


-- @section: 2. Acquisition Lag Percentiles by Content Type & Genre (n >= 50 titles)

-- [STEP 1] Clean Valid Titles (excluding 10 null dates and 14 negative-lag anomalies)
WITH valid_titles AS (
    SELECT
        show_id,
        type,
        listed_in,
        CAST(EXTRACT(YEAR FROM TRY_STRPTIME(TRIM(date_added), '%B %d, %Y')::DATE) AS INTEGER)
            - release_year AS acquisition_lag
    FROM v_netflix
    WHERE date_added IS NOT NULL
      AND TRIM(date_added) <> ''
      AND release_year IS NOT NULL
      AND (
          CAST(EXTRACT(YEAR FROM TRY_STRPTIME(TRIM(date_added), '%B %d, %Y')::DATE) AS INTEGER)
          - release_year
      ) >= 0
),

-- [STEP 2] Genre Normalization: 1 unique row per (show_id, type, genre)
-- Business logic: deduplicating per (show_id, genre) guarantees exact title-level
-- percentiles within each genre bucket without row duplication.
exploded_genre_lags AS (
    SELECT DISTINCT
        show_id,
        type,
        acquisition_lag,
        TRIM(UNNEST(STRING_SPLIT(listed_in, ','))) AS genre_clean
    FROM valid_titles
    WHERE listed_in IS NOT NULL
      AND TRIM(listed_in) <> ''
),

-- [STEP 3] Genre-Level Freshness & Percentile Aggregation (sample guardrail n >= 50)
-- Business logic: distinguish genres fueled by fresh originals/first-window buys
-- from genres built predominantly via back-catalog studio licensing.
genre_freshness AS (
    SELECT
        type,
        genre_clean AS genre,
        COUNT(*) AS titles,
        ROUND(100.0 * COUNT(*) FILTER (WHERE acquisition_lag <= 1) / NULLIF(COUNT(*), 0), 2) AS fresh_0_1y_pct,
        ROUND(100.0 * COUNT(*) FILTER (WHERE acquisition_lag >= 6) / NULLIF(COUNT(*), 0), 2) AS back_catalog_6y_plus_pct,
        ROUND(PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY acquisition_lag), 1) AS p25_lag_yrs,
        ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY acquisition_lag), 1) AS median_lag_yrs,
        ROUND(PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY acquisition_lag), 1) AS p75_lag_yrs,
        ROUND(PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY acquisition_lag), 1) AS p90_lag_yrs,
        ROUND(AVG(acquisition_lag), 2) AS mean_lag_yrs
    FROM exploded_genre_lags
    WHERE genre_clean <> ''
    GROUP BY type, genre_clean
    HAVING COUNT(*) >= 50
)

-- [STEP 4] Ranked Executive Profile (deepest back-catalog to freshest genres per type)
SELECT
    type,
    genre,
    titles,
    fresh_0_1y_pct,
    back_catalog_6y_plus_pct,
    p25_lag_yrs,
    median_lag_yrs,
    p75_lag_yrs,
    p90_lag_yrs,
    mean_lag_yrs,
    CASE
        WHEN median_lag_yrs <= 1.0 THEN 'Fresh / Originals-Heavy'
        WHEN median_lag_yrs <= 4.0 THEN 'Hybrid (Fresh + Recent Library)'
        ELSE 'Back-Catalog / Library-Heavy'
    END AS catalog_role
FROM genre_freshness
ORDER BY type, median_lag_yrs DESC, p75_lag_yrs DESC, titles DESC;
