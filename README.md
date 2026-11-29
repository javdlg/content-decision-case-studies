# Streaming Content Decision Science: Dual Case Study (Netflix Catalog & MovieLens 25M)

## Project Overview
This repository presents a **Content Decision Science** portfolio project built on two real-world entertainment datasets, designed to mirror the analytical workflows of a global SVOD platform (with a spotlight on LATAM market dynamics).

To handle 25M+ behavioral records efficiently on local hardware, the analytical layer uses **DuckDB over Parquet** for out-of-core SQL processing, paired with deterministic Python pipelines for statistical validation and machine learning. The project was developed using an **AI-assisted agentic workflow (Google Antigravity)** with strict human-in-the-loop auditing of SQL logic, statistical assumptions, and data limitations.

## Case Studies & Business Questions

### Case 1: Catalog Strategy & Market Positioning (*Netflix Movies & TV Shows*)
* **Catalog Mix & Expansion:** How has the Movie vs. TV Show ratio evolved YoY, and what is the release-to-platform lag time across genres?
* **LATAM Footprint:** How does Latin American content representation compare against global production hubs, and where are the genre whitespace opportunities?

### Case 2: Audience Behavior, Retention Proxies & Segmentation (*MovieLens 25M*)
* **Engagement & Activity Cohorts (SQL at Scale):** What do user activity cohorts and retention curves look like across 25 million interactions?
* **Quality Beyond Naive Averages:** Which titles show high engagement vs. high polarization (using Bayesian weighted averages and rating dispersion)?
* **Audience Segmentation & Recommendations (ML):** What distinct viewer personas emerge via K-Means clustering, and how does an item-based/collaborative baseline handle the *Cold Start* problem?

### Module 3: Experimentation Design & Causal Rigor
* **A/B Test Design on Real Baseline Variance:** Power analysis, Minimum Detectable Effect (MDE), and sample size estimation grounded in empirical MovieLens distributions.
* **Bias & Guardrails:** Simulating a homepage recommendation test to detect Sample Ratio Mismatch (SRM), novelty effects, and position bias.

## Methodological Caveats & Proxy Assumptions
In real-world Decision Science, acknowledging data limitations is as critical as modeling:
* **No true playback or billing logs:** MovieLens `ratings` and `timestamps` are used as **behavioral proxies** for engagement and active retention, not true viewing completion or subscription churn.
* **Selection bias:** Users who rate titles are typically more engaged or opinionated than silent viewers. All recommendations explicitly account for this bias.

## Repository Structure

```text
streaming-content-decision-science/
├── data/
│   ├── raw/                  # Local Kaggle/GroupLens CSVs (gitignored)
│   └── processed/            # Parquet files & local DuckDB database (gitignored)
├── sql/
│   ├── case1_catalog/        # Advanced SQL: CTEs, UNNEST, Window Functions
│   └── case2_movielens/      # Large-scale SQL: 25M rows cohorts, Bayesian scores
├── src/                      # Ingestion (CSV -> Parquet/DuckDB) & ML scripts
├── notebooks/                # Statistical analysis, clustering, A/B design
├── docs/                     # Agent roadmap & Executive Brief for stakeholders
├── JOURNAL.md                # Development log: technical decisions & trade-offs
├── requirements.txt
└── README.md
```

## Tech Stack

* **SQL & Big Data (Local Scale):** DuckDB, Parquet

* **Python Analytics & ML:** Pandas, NumPy, SciPy, Statsmodels, Scikit-learn

* **Visualization:** Matplotlib, Seaborn

* **Workflow:** Google Antigravity (Agentic IDE), Conventional Commits

## Project Roadmap

[x] Dual-dataset architecture & documentation setup

[ ] Phase 0: Data ingestion (CSV to Parquet/DuckDB) & Data Quality Audit

[ ] Phase 1: Case 1 — Netflix Catalog Advanced SQL Analytics

[ ] Phase 2: Case 2 — MovieLens 25M SQL Analytics, Clustering & Recommender Baseline

[ ] Phase 3: Experimentation Design, Power Analysis & Bias Simulation

[ ] Phase 4: Executive Brief & Final Visual Storytelling