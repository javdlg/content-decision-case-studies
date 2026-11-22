# Streaming Content Decision Science (LATAM Case Study)

## Project Overview
This project simulates an end-to-end **Content Decision Science** workflow for a subscription video-on-demand (SVOD) platform operating in Latin America (Argentina, Mexico, Brazil, Colombia, and Chile). 

Rather than focusing solely on predictive accuracy, the analysis prioritizes **statistical rigor, causal thinking, and executive storytelling** to answer core business questions around catalog performance, audience retention, and experimentation.

## Business Questions Addressed
1. **Catalog & Retention Analytics (SQL):** Which titles drive initial subscriptions (*Acquisition Drivers*), which retain users over time, and where do viewers drop off across series episodes?
2. **Experimentation & Bias Detection (Statistics):** Did a homepage hero-banner A/B test genuinely increase engagement, or is observed lift driven by position bias and novelty effects?
3. **Churn Drivers (Explanatory ML):** What viewing behaviors best explain 30-day subscriber churn, and what are the limitations of the model?
4. **Executive Recommendations:** Translating quantitative findings into clear, non-technical catalog decisions.

## Repository Structure
```text
streaming-content-decision-science/
├── data/
│   ├── raw/            # Synthetic CSV datasets generated via script
│   └── processed/      # Local DuckDB/SQLite analytical database
├── src/                # Python scripts for data generation & modeling
├── sql/                # Analytical SQL queries (cohorts, funnels, window functions)
├── notebooks/          # Exploratory analysis, A/B testing, and churn modeling
├── docs/               # Executive summary & non-technical recommendations
├── requirements.txt
└── README.md