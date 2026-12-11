# Case Study 1 — Netflix Catalog Strategy & LATAM Positioning: Analytical Findings Report

> **Document Type:** Living Decision Science Analysis Memo (updated incrementally across Phase 1)
> **Source Dataset:** Kaggle Netflix Movies & TV Shows (`v_netflix`: 8,807 titles; `date_added` through `2021-09-25`)
> **Engine:** DuckDB over ZSTD Parquet (reproducible repo layer) + BigQuery Standard SQL verification
> **Status:** Steps 1.1, 1.2, and 1.3 completed | Step 1.4 (Genre Saturation & Whitespace) pending

---

## 1. Catalog Growth, YoY Momentum & Movie/TV Mix (`01_catalog_growth_yoy.sql`)

### Key Quantitative Findings
* **Hyper-Expansion Era (2015–2019):** Total annual catalog additions scaled nearly 25x from **82 titles (2015)** to a full-year peak of **2,016 titles (2019)** (`1,424` Movies; `592` TV Shows).
* **2020 Inflection — TV Shows Proved Resilient While Movies Contracted:** During 2020, Movie additions declined **-9.83% YoY** (`1,424` → `1,284`), whereas TV Show additions held positive at **+0.51% YoY** (`592` → `595`).
* **Structural Shift Toward Serialized Retention Assets:** Smoothed over a volume-weighted 3-year rolling window (`rolling_3y_share_pct`), TV Shows steadily expanded their share of total additions from **27.88% (2019)** → **28.84% (2020)** → **31.37% (2021 YTD)** (reaching **33.71%** on an annual basis in 2021 YTD).
* **Right-Censoring Safeguard (2021 Partial Year):** Naive YoY figures for 2021 show an apparent contraction (`-22.66%` Movies, `-15.13%` TV Shows; `1,498` total titles). Because `date_added` truncates on **`2021-09-25`** (~73.4% of the calendar year), linear annualization (`1,498 / 0.734 ≈ 2,040` titles/yr) indicates Netflix was actually pacing at or above its 2019 historical peak—with TV Shows pacing roughly **+15% YoY**.

### Decision Implications
* Never evaluate incomplete calendar years on raw YoY totals; flagging `is_partial_year` prevents misdiagnosing data truncation as a strategic pullback.
* The multi-year upward drift in TV Show mix aligns with SVOD unit economics: serialized titles drive higher repeat sessions and lower subscriber churn than standalone feature films.

---

## 2. LATAM Content Footprint vs. US & Global Benchmarks (`02_latam_content_footprint.sql`)

*Denominator Note: 831 titles (9.44%) have NULL `country`. All regional shares below are measured over the **7,976 country-attributed titles**.*

| Market / Benchmark | Total Titles | Share of Attributed Catalog | Movies | TV Shows | TV Show Share | Co-Production Share | Top 3 Tags (`listed_in`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **Mexico** | 169 | 2.12% | 111 | 58 | 34.32% | 34.91% | International Movies (70), Spanish-Language TV Shows (47), Dramas (44) |
| **Brazil** | 97 | 1.22% | 66 | 31 | 31.96% | 20.62% | International Movies (43), Dramas (26), International TV Shows (26) |
| **Argentina** | 91 | 1.14% | 71 | 20 | 21.98% | 38.46% | International Movies (58), Dramas (35), Spanish-Language TV Shows (18) |
| **Colombia** | 52 | 0.65% | 20 | 32 | **61.54%** | 32.69% | International TV Shows (31), Spanish-Language TV Shows (30), Crime TV Shows (18) |
| **Chile** | 29 | 0.36% | 24 | 5 | 17.24% | **51.72%** | International Movies (17), Dramas (12), Independent Movies (8) |
| **LATAM Core (5 Markets, Deduped)** | **418** | **5.24%** | **279** | **139** | **33.25%** | **30.14%** | International Movies (191), International TV Shows (117), Dramas (113) |
| **United States** | 3,690 | 46.26% | 2,752 | 938 | 25.42% | 23.60% | Dramas (835), Comedies (680), Documentaries (512) |
| **Global (All Attributed)** | 7,976 | 100.00% | 5,691 | 2,285 | 28.65% | 16.49% | International Movies (2,543), Dramas (2,317), Comedies (1,580) |

### Key Strategic Findings
1. **Deduplication Avoided a ~4.8% Regional Inflation:** Summing the 5 country totals naively yields `438` titles vs. **`418` unique titles** in `LATAM Core`—revealing **20 intra-LATAM co-production overlaps**.
2. **Small Share, Higher Retention-Format Mix:** While `LATAM Core` represents only **5.24%** of attributed titles (vs. **46.26%** US), LATAM significantly **over-indexes in TV Shows (`33.25%`)** relative to both the US (`25.42%`) and Global (`28.65%`) benchmarks.
3. **LATAM Is Not a Monolith — Sharp Sub-Regional Divergence:**
   * **Colombia (`61.54%` TV Shows):** Acts as a serialized crime/drama studio hub (`Crime TV Shows` appears in its Top 3), inverting the global movie-heavy ratio.
   * **Argentina (`78.02%` Movies) & Chile (`82.76%` Movies):** Heavily cinema/indie-skewed ecosystems (`Independent Movies` in Chile's Top 3) with thin serialized TV volume (`20` TV Shows in Argentina; only `5` in Chile)—highlighting a potential **local serialized retention whitespace**.
   * **Brazil (`20.62%` co-production rate) vs. Chile (`51.72%`) & Argentina (`38.46%`):** Portuguese-speaking Brazil operates as a large, relatively self-contained domestic studio market, whereas Spanish-speaking LATAM markets rely far more heavily on cross-border co-productions (with Spain, the US, and neighboring LATAM hubs).
4. **Taxonomy Alert for Downstream Genre Analysis (Step 1.4):** Netflix's `listed_in` mixes true editorial genres (`Dramas`, `Comedies`, `Documentaries`) with US-centric geographic/language meta-tags (`International Movies`, `International TV Shows`, `Spanish-Language TV Shows`). Step 1.4 must separate or account for these meta-tags so LATAM vs. US whitespace comparisons reflect genuine content gaps rather than labeling artifacts.

---

## 3. Acquisition Lag & Catalog Freshness Strategy (`03_acquisition_lag_and_freshness.sql`)

*Audit Note: Excluding 10 null `date_added` rows and quarantining **14 negative-lag anomalies** (`year_added < release_year`). Confirming our Phase 0 hypothesis, **12 of the 14 anomalies (85.7%) are TV Shows**—a known metadata artifact when multi-season shows update `release_year` to their latest season while retaining their original platform onboarding date.*

### Content-Type Freshness Summary

| Content Type | Valid Titles | Excluded Negative Lags | Fresh (0–1 yr) | Recent Library (2–5 yr) | Back-Catalog (6+ yr) | P25 Lag | Median (P50) | P75 Lag | P90 Lag | Mean Lag |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Movie** | 6,129 | 2 | **49.60%** | 21.24% | **29.16%** | 0.0 yr | **2.0 yr** | 7.0 yr | 17.0 yr | **5.73 yr** |
| **TV Show** | 2,654 | 12 | **67.29%** | 20.01% | **12.70%** | 0.0 yr | **0.0 yr** | 2.0 yr | 7.0 yr | **2.31 yr** |

### Key Strategic Findings
1. **Why Percentiles Beat Averages Here:** Movie lag exhibits heavy right-skew—its **mean (`5.73 yrs`) is nearly 3x its median (`2.0 yrs`)**, pulled upward by licensed classics dating back to 1925 (`P90 = 17.0 yrs`). Relying on mean lag would falsely portray the typical Netflix movie as nearly 6 years old.
2. **Two-Speed Movie Strategy vs. Fresh-First TV Engine:**
   * **TV Shows (`67.29%` fresh; `median = 0.0 yrs`, `P75 = 2.0 yrs`):** Overwhelmingly driven by fresh originals and first-window acquisitions; only **12.70%** is deep back-catalog (`6+ yrs`).
   * **Movies (`49.60%` fresh; `29.16%` back-catalog `6+ yrs`):** Operates as a barbell—half fresh releases, nearly one-third deep licensed studio library.
3. **Capital-Allocation Signature Across Movie Genres (`n >= 50`):**
   * **Fresh / Originals-Heavy (lower CapEx, fast turnaround):** `Stand-Up Comedy` (**78.36%** fresh; `P75 = 0.0 yrs`), `Documentaries` (**70.43%** fresh; only `9.78%` back-catalog), `LGBTQ Movies` (**67.65%** fresh), and `Sports Movies` (**60.27%** fresh).
   * **Back-Catalog / Library-Heavy (high-CapEx blockbuster genres):** Outside explicit archive tags (`Classic Movies` `99.14%`, `Cult Movies` `92.96%`), major commercial movie categories lean heavily on licensed studio libraries—`Action & Adventure` (**46.62%** back-catalog; `median = 4.0`, `P90 = 27.3 yrs`), `Sci-Fi & Fantasy` (**44.63%** back-catalog; `median = 4.0`), `Comedies` (**39.01%**), and `Romantic Movies` (**37.34%**). Historically, licensing older studio hits in VFX-heavy categories was more capital-efficient than producing them all in-house.
4. **TV Show Genres — Fresh Across the Board, With Two Evergreen Exceptions:**
   * **Freshest TV formats:** `Stand-Up Comedy & Talk Shows` (**89.29%** fresh), `TV Mysteries` (**87.63%** fresh; `2.06%` back-catalog), `TV Action & Adventure` (**79.64%**), `TV Horror` (**78.67%**), `TV Thrillers` (**77.19%**), and `Crime TV Shows` (**76.87%**).
   * **LATAM Relevance — `Spanish-Language TV Shows`:** **74.42% fresh** (`median = 0.0 yrs`, `P75 = 2.0 yrs`, only `8.72%` back-catalog), demonstrating that Netflix's Spanish-language TV slate is overwhelmingly **fresh/original investment** rather than legacy telenovela library filler.
   * **Evergreen Back-Catalog TV Exceptions:** `Anime Series` (**28.57%** back-catalog; `P75 = 6.0 yrs`) and `Kids' TV` (**18.79%** back-catalog; `P75 = 4.0 yrs`) carry older libraries because both categories generate high repeat-viewing value regardless of release year.

---

## 4. Genre Saturation & LATAM Whitespace (`04_genre_saturation_and_whitespace.sql`)

*Pending Step 1.4 execution.*

---

## Methodological Caveats & Data Limitations (No Fake Claims)
* **Production Country ≠ Regional Availability:** `country` indicates where a title was produced/co-produced, not which territories hold streaming distribution rights or where viewers watched it.
* **Freshness Proxy ≠ Confirmed Original IP:** Because the public Kaggle catalog lacks an `is_netflix_original` flag, `acquisition_lag <= 1 year` serves as a **proxy for fresh originals and Pay-1 exclusives**, not a strict legal classification of owned IP.
* **Supply-Side Only (No Demand Telemetry):** Case Study 1 evaluates *catalog supply strategy* only; audience demand, engagement proxies, and rating quality are modeled separately in Case Study 2 (MovieLens 25M).
