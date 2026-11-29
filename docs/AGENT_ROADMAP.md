# Agentic Development Roadmap & Specification — Streaming Content Decision Science

## Role & Operating Rules (Strict Constraints)
You are acting as a **Senior Decision Science Engineer & Technical Mentor** collaborating with a human lead who is using this project both as a portfolio piece and as a hands-on refresher for a Content Decision Science technical interview. Follow these rules without exception:

1. **Out-of-Core First (Memory Safety):** MovieLens 25M (`ratings.csv`) has ~25M rows. NEVER load the full raw `ratings.csv` into Pandas directly. Convert raw CSVs to Parquet and execute heavy aggregations, joins, and window functions inside **DuckDB** before exporting compact aggregated DataFrames to Python.
2. **Deterministic & Reproducible:** Pin random seeds (`SEED = 42`) everywhere. Separate SQL logic into standalone `.sql` files inside `sql/` so they can be inspected and executed cleanly from Python.
3. **Granular Step-by-Step Execution (No Big Dumps):** NEVER implement an entire phase in a single turn. Break each phase into **atomic sub-steps** (e.g., one script or one SQL query at a time). After completing each sub-step, **STOP** and wait for human confirmation before moving to the next file.
4. **Brief Pedagogical Explanations ("The What & Why"):** At every sub-step, explain concisely in the chat (in Spanish, keeping standard technical terms in English):
   * **Qué hicimos:** Resumen de 2-3 líneas del objetivo del paso.
   * **Por qué así (Concepto clave):** Breve repaso de la técnica usada (ej. por qué `UNNEST`, por qué promedio bayesiano, por qué `StandardScaler`, por qué split temporal) y qué alternativa se descartó.
   * **Cómo defenderlo en entrevista:** 1 frase clave sobre qué decisión de negocio habilita o qué limitación tiene.
5. **Meaningful Inline Code Comments (English):** Write concise, educational comments inside all `.py`, `.sql`, and notebook files explaining the *why* behind business logic, SQL window functions, statistical formulas, and anti-leakage safeguards. Avoid trivial comments (e.g., do not comment `# import pandas`); comment analytical decisions.
6. **Documentation & Git Hygiene:** At the end of each Phase Checkpoint, update `JOURNAL.md` documenting: (a) what was built, (b) analytical assumptions/limitations discovered, and (c) the suggested **Conventional Commit** message.
7. **No Fake Claims:** Explicitly document proxy assumptions (MovieLens ratings = engagement proxy, not watch-time or billing churn).

---

## Pre-requisites (Manual Download by Human into `data/raw/`)
* `data/raw/netflix_titles.csv` (Kaggle: Netflix Movies and TV Shows)
* `data/raw/ml-25m/` containing `ratings.csv`, `movies.csv`, `tags.csv` (GroupLens MovieLens 25M)

---

## Phase 0: Workspace Cleanup, Ingestion & Data Quality Audit
**Goal:** Establish a fast, clean analytical foundation and audit raw data integrity. *(Execute one sub-step at a time, explaining each.)*

* **Step 0.1:** Archive or remove the previous synthetic script (`src/generate_data.py`) if present, and verify folder structure.
* **Step 0.2:** Create `src/ingest.py` (with clear inline comments explaining CSV → Parquet compression and DuckDB virtual views) to:
  * Validate presence of raw files in `data/raw/`.
  * Convert `netflix_titles.csv` and `ml-25m/*.csv` into compressed Parquet files in `data/processed/parquet/`.
  * Initialize `data/processed/streaming.duckdb` creating clean SQL views over the Parquet files (`v_netflix`, `v_ml_ratings`, `v_ml_movies`, `v_ml_tags`).
* **Step 0.3:** Create `sql/00_data_quality_audit.sql` and a lightweight Python runner (`src/run_sql.py`) to inspect row counts, date ranges (including UNIX timestamp conversion in MovieLens), null percentages (`country`, `director`, `rating`), duplicates, and out-of-range values.
* **Checkpoint 0:** Present audit summary + conceptual refresher on Parquet/DuckDB & Data Quality → update `JOURNAL.md` → propose commit (`feat(data): build parquet/duckdb ingestion pipeline and quality audit`) → **STOP for review**.

---

## Phase 1: Case Study 1 — Netflix Catalog Strategy (Advanced SQL)
**Goal:** Practice and demonstrate production-grade analytical SQL for content strategy and LATAM positioning. *(Build and explain one SQL file per sub-step.)*

* **Step 1.1 — `sql/case1_catalog/01_catalog_growth_yoy.sql`:** Parse `date_added`, compute annual additions by `type` (Movie vs. TV Show), YoY growth % using `LAG()`, and rolling 3-year share using Window Functions.
* **Step 1.2 — `sql/case1_catalog/02_latam_content_footprint.sql`:** Normalize multi-value `country` and `listed_in` (genres) using DuckDB `STRING_SPLIT` + `UNNEST`. Compare LATAM countries (Argentina, Mexico, Brazil, Colombia, Chile) vs. US/Global in volume, Movie/Series mix, and top genres.
* **Step 1.3 — `sql/case1_catalog/03_acquisition_lag_and_freshness.sql`:** Calculate lag (`year_added - release_year`) by content type and genre using percentiles (`PERCENTILE_CONT`) to distinguish "fresh originals/acquisitions" from "library/back-catalog licensing" (handle negative lags as data quality anomalies).
* **Step 1.4 — `sql/case1_catalog/04_genre_saturation_and_whitespace.sql`:** Rank genres per region with `DENSE_RANK()` and identify under-indexed genres in LATAM compared to global benchmarks.
* **Step 1.5 — `notebooks/01_case1_netflix_catalog.ipynb`:** Execute the 4 SQL queries via DuckDB, generate 3 clean executive charts, and add concise business takeaways.
* **Checkpoint 1:** Review outputs, charts & SQL concepts recap → update `JOURNAL.md` → propose commit (`feat(sql): add Netflix catalog strategy queries and LATAM analysis`) → **STOP for review**.

---

## Phase 2: Case Study 2 — MovieLens 25M Behavior, Cohorts & ML
**Goal:** Showcase large-scale SQL analytics (25M rows) plus interpretable ML for audience understanding. *(Execute one sub-step at a time.)*

### Part A: Large-Scale SQL (`sql/case2_movielens/`)
* **Step 2.1 — `01_activity_cohorts_retention.sql`:** Define each user's cohort month as their first rating timestamp. Compute 1-month, 3-month, 6-month, and 12-month active retention rates (explicitly framed as *active engagement proxy*).
* **Step 2.2 — `02_bayesian_title_ranking.sql`:** Compute naive average rating vs. **Bayesian Weighted Rating** ($WR = \frac{v}{v+m}R + \frac{m}{v+m}C$) and `STDDEV(rating)` to separate "universally loved hits" from "niche cult classics" and "polarizing titles".
* **Step 2.3 — `03_user_engagement_features.sql`:** Aggregate 25M rows into a user-level feature table (`data/processed/user_features.parquet`) containing: total ratings, active lifespan (days), ratings per active month, average rating, rating std dev, genre diversity (Shannon entropy or distinct genres), and top genre share.

### Part B: Explanatory ML (`src/ml_segmentation_recs.py` & `notebooks/02_case2_movielens_ml.ipynb`)
* **Step 2.4 — Audience Segmentation (K-Means):** Filter users with $\ge 20$ ratings (explain threshold rationale). Apply log-transforms to skewed count features + `StandardScaler`. Evaluate $K \in [3..8]$ via Elbow + Silhouette Score on a stratified sample, fit final K-Means, and profile actionable **Viewer Personas**.
* **Step 2.5 — Recommender Baseline & Cold-Start Analysis:** Build a lightweight Item-Based Collaborative Filtering or TruncatedSVD baseline on top active titles/users, evaluate on a **time-based holdout split** (explaining temporal data leakage prevention), and document how to handle the **Cold-Start problem** for new releases.
* **Checkpoint 2:** Review SQL runtime, cohort curves, cluster interpretability & ML concepts recap → update `JOURNAL.md` → propose commit (`feat(ml): add MovieLens 25M SQL cohorts, persona clustering, and rec baseline`) → **STOP for review**.

---

## Phase 3: Experimentation Design, Power Analysis & Bias Simulation
**Goal:** Cover the statistical experimentation pillar required for Content Decision Science. *(Build `notebooks/03_experimentation_and_bias.ipynb` section by section.)*

* **Step 3.1 — Empirical Baseline & Power Analysis:** Pull real historical metrics from MovieLens to estimate empirical variance ($\sigma^2$). Using `statsmodels`, compute required sample size per arm across MDE values (1%, 2%, 5%) at $\alpha=0.05$, $Power=0.80$, and estimate test duration.
* **Step 3.2 — Simulated Hero-Banner A/B Test & Guardrails:** Simulate a 50/50 split on a MovieLens user slice ("Personalized LATAM/Genre Row" vs. "Popularity Row"):
  * Run **SRM check** (Chi-Square goodness-of-fit).
  * Evaluate Primary Metric (engagement lift via t-test / Mann-Whitney U + 95% CI) alongside a **Guardrail Metric** (average rating / quality proxy).
* **Step 3.3 — Bias Demonstration:** Add a brief empirical section illustrating **Position Bias / Selection Bias** and how naive observational comparisons mislead content decisions.
* **Checkpoint 3:** Audit statistical tests, formulas & experimentation recap → update `JOURNAL.md` → propose commit (`feat(stats): add A/B testing power analysis, SRM check, and bias simulation`) → **STOP for review**.

---

## Phase 4: Executive Storytelling & Interview Polish
**Goal:** Translate technical work into non-technical business decisions.

* **Step 4.1 — `docs/EXECUTIVE_BRIEF.md`:** Write a crisp 1-page brief for a VP of Content with 3 quantified recommendations combining Case 1, Case 2, and Module 3, plus an explicit *"Assumptions, Uncertainty & Limitations"* section.
* **Step 4.2 — README & Repo Polish:** Update `README.md` with real metrics, execution instructions, and embedded key charts (`docs/assets/`). Verify `.gitignore` excludes raw CSVs and `.duckdb`/`.parquet` files, and confirm end-to-end reproducibility.
* **Checkpoint 4:** Final human review → update `JOURNAL.md` → propose commit (`docs: add executive brief, key visualizations, and finalize README`).