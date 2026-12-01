# Engineering & Decision Science Journal

This log records architectural decisions, empirical data-quality findings, methodological assumptions, and trade-offs at each phase checkpoint.

---

## Checkpoint 0 — Workspace Setup, Out-of-Core Ingestion & Data Quality Audit

### 1. What Was Built
* **Workspace Hygiene (Step 0.1):** Archived the legacy synthetic catalog generator (`archive/generate_data_legacy.py`), scaffolded modular directories (`data/processed/parquet/`, `sql/case1_catalog/`, `sql/case2_movielens/`, `notebooks/`, `docs/assets/`), and hardened `.gitignore` to exclude nested raw CSVs (`data/raw/ml-25m/`), Parquet files, and DuckDB databases.
* **Out-of-Core Ingestion Pipeline (`src/ingest.py`, Step 0.2):** Built a deterministic DuckDB pipeline that validates all 4 raw datasets and streams them directly from CSV into ZSTD-compressed Parquet files without loading raw tables into Pandas memory (`2.57s` total runtime across all 4 files). Registered 4 virtual SQL views (`v_netflix`, `v_ml_ratings`, `v_ml_movies`, `v_ml_tags`) inside `data/processed/streaming.duckdb`.
* **Data Quality Audit & SQL Runner (`sql/00_data_quality_audit.sql`, `src/run_sql.py`, Step 0.3):** Built a reusable read-only DuckDB SQL runner and a 7-section audit covering volume, cardinality, temporal bounds, missingness, referential integrity, key uniqueness, domain anomalies, and baseline rating distribution (`3.55s` total runtime across 25M+ rows).

### 2. Empirical Audit Summary & Analytical Assumptions / Limitations Discovered

| Dataset View | Total Rows | Primary Entity (Distinct) | Temporal Coverage | Key Data Quality Findings |
| :--- | ---: | :--- | :--- | :--- |
| `v_netflix` | 8,807 | `show_id` (8,807) | `date_added`: 2008-01-01 to **2021-09-25**; `release_year`: 1925–2021 | `director` 29.91% null, `country` 9.44% null, `cast` 9.37% null, `date_added` 0.11% null (0 unparseable). **4** case/whitespace duplicates on `(title, type, release_year)`. **14** rows with negative acquisition lag (`year_added < release_year`). **3** rows with duration shifted into `rating` (matching the 3 missing `duration` rows). |
| `v_ml_ratings` | 25,000,095 | `userId` (162,541); `movieId` (59,047) | 1995-01-09 to 2019-11-21 (UTC) | 0 nulls, 0 invalid timestamps, 0 orphan `movieId`s, 0 duplicate `(userId, movieId)` pairs, 0 off-grid/out-of-range ratings. Baseline: mean = **3.5339**, median = **3.5**, IQR = **[3.0, 4.0]**, SD = **1.0607**. |
| `v_ml_movies` | 62,423 | `movieId` (62,423) | N/A | 0 nulls, 0 duplicate `movieId`s. **5,062 movies (8.11%)** carry sentinel `'(no genres listed)'`. **98** duplicate exact `title` strings across distinct `movieId`s. **3,376 movies (5.41%)** have zero ratings in `v_ml_ratings` (natural cold-start slice). |
| `v_ml_tags` | 1,093,360 | `userId` (14,592); `movieId` (45,251) | 2005-12-24 to 2019-11-21 (UTC) | 9 blank/null tags (0.0008%), 0 orphan `movieId`s, 1 case-insensitive duplicate `(userId, movieId, lower(tag))`. Tagging begins 10 years after ratings and covers ~9% of users. |

**Downstream Analytical Safeguards Mandated by This Audit:**
1. **Partial-Year Truncation in Netflix 2021:** Because `date_added` ends on `2021-09-25`, 2021 annual additions in Phase 1 (Step 1.1) must be explicitly flagged as partial-year (~9 months) to avoid misinterpreting right-censoring as a YoY catalog contraction.
2. **Missing `country` Denominator (9.44%):** Phase 1 LATAM share calculations (Step 1.2) must state explicitly whether shares are computed over *country-attributed titles* (`country IS NOT NULL`) vs. total catalog.
3. **Negative Acquisition Lag (14 rows):** In Step 1.3, `year_added < release_year` anomalies (typically multi-season TV shows whose `release_year` reflects a newer season than initial platform onboarding) will be quarantined/flagged rather than silently distorting freshness percentiles.
4. **Column-Shift Bug (3 rows):** Duration strings (`'74 min'`, etc.) shifted into `v_netflix.rating` must be excluded or cleaned before any maturity-rating or runtime profiling.
5. **Key Discipline & Genre Sentinels in MovieLens:** All joins/aggregations in Phase 2 must key on `movieId` (never `title`, due to 98 collisions), and `'(no genres listed)'` (8.11% of movies) must be excluded from genre diversity / Shannon entropy metrics so it is not treated as an actual genre.
6. **Proxy & Selection-Bias Caveat:** MovieLens `ratings` and `timestamps` serve strictly as **engagement and active-retention proxies** (not playback completion or subscription billing churn). The positive skew (mean `3.53` vs. midpoint `2.75`) reflects viewer self-selection into titles they expect to enjoy.