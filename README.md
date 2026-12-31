# DataFlow 360: An End-to-End E-Commerce Data Engineering & Analytics Platform

## Overview

**DataFlow 360** is an end-to-end e-commerce data engineering and analytics platform designed around the **Medallion Architecture** (`Raw -> Bronze -> Silver -> Gold`). It establishes a clean, modular foundation for ingesting raw e-commerce datasets (such as the Instacart dataset), transforming and enriching data with distributed processing, modeling analytical tables with SQL, validating data quality, and surfacing insights through an interactive dashboard.

> **Status:** Initial project scaffolding complete. Modules are intentionally empty starter files and will be implemented phase by phase.

---

## Objectives

- **Structured Data Ingestion:** Inspect, validate, and ingest raw e-commerce datasets into a reproducible Bronze layer.
- **Scalable Data Transformation:** Clean, standardize, join, and aggregate data across Silver and Gold layers using Apache Spark (PySpark).
- **Analytical Data Modeling:** Define structured schemas and write business-facing analytical SQL queries covering customer behavior, order patterns, and product performance.
- **Data Quality Assurance:** Automate schema, null, uniqueness, and referential integrity checks across pipeline outputs.
- **Interactive Analytics:** Present curated Gold-layer KPIs and trends through an analytics dashboard.
- **Cloud-Ready Foundation:** Keep environments, credentials, and raw datasets decoupled from source control to support future cloud (e.g., AWS) integration.

---

## Proposed Architecture

```mermaid
flowchart LR
    Raw["Raw Layer<br/>(data/raw/instacart)"] --> Bronze["Bronze Layer<br/>(data/bronze)"]
    Bronze --> Silver["Silver Layer<br/>(PySpark Cleaning & Enrichment)"]
    Silver --> Gold["Gold Layer<br/>(Business Aggregations & Marts)"]
    Gold --> SQL["SQL Layer<br/>(Schema & Analytics Queries)"]
    Gold --> BI["Analytics Dashboard<br/>(analytics/dashboard.py)"]
    Bronze -.-> Tests["Data Quality Tests<br/>(tests/test_data_quality.py)"]
    Silver -.-> Tests
    Gold -.-> Tests
```

| Layer | Directory | Responsibility |
| :--- | :--- | :--- |
| **Raw** | `data/raw/instacart/` | Original, immutable source files (excluded from Git) |
| **Bronze** | `data/bronze/` | Raw data ingested into structured, queryable storage |
| **Silver** | `data/silver/` | Cleaned, deduplicated, typed, and enriched datasets |
| **Gold** | `data/gold/` | Curated analytical marts and aggregated KPIs |

---

## Proposed Technology Stack

- **Language:** Python
- **Data Processing:** Apache Spark (PySpark)
- **Storage Format & Architecture:** Medallion Architecture (local staging with cloud/AWS readiness)
- **Querying & Modeling:** SQL
- **Analytics & Visualization:** Python-based dashboard (`analytics/dashboard.py`)
- **Testing & Data Quality:** Automated Python data quality test suite (`pytest`)
- **Version Control:** Git (with `.gitignore` protecting credentials, environments, and datasets)

---

## Project Structure

```text
DataFlow-360/
│
├── .venv/                       # Existing Python virtual environment (ignored by Git)
│
├── data/
│   ├── raw/
│   │   └── instacart/           # Raw Instacart source files
│   ├── bronze/                  # Ingested raw-structured layer
│   ├── silver/                  # Cleaned & conformed layer
│   └── gold/                    # Curated analytics & KPI layer
│
├── ingestion/
│   ├── inspect_dataset.py       # Exploratory dataset inspection
│   └── ingest_data.py           # Raw-to-Bronze ingestion pipeline
│
├── spark/
│   ├── silver_transform.py      # Bronze-to-Silver PySpark transformations
│   └── gold_transform.py        # Silver-to-Gold PySpark aggregations
│
├── sql/
│   ├── schema.sql               # Analytical table & warehouse DDL
│   └── analytics.sql            # Business intelligence & analytical queries
│
├── analytics/
│   └── dashboard.py             # Interactive analytics dashboard
│
├── tests/
│   └── test_data_quality.py     # Data quality & pipeline validation tests
│
├── docs/
│   └── architecture.md          # Detailed architecture documentation
│
├── requirements.txt             # Project Python dependencies (to be populated)
├── README.md                    # Project overview and documentation
└── .gitignore                   # Git exclusions (env, IDE, AWS, datasets)
```

---

## Implementation Phases

1. **Phase 1 — Project Setup** *(Current)*: Repository layout, documentation shell, and Git exclusions.
2. **Phase 2 — Data Ingestion:** Dataset inspection (`inspect_dataset.py`) and Bronze ingestion (`ingest_data.py`).
3. **Phase 3 — Spark Transformations:** Silver cleaning/enrichment (`silver_transform.py`) and Gold aggregations (`gold_transform.py`).
4. **Phase 4 — SQL Modeling & Analytics:** Schema definitions (`schema.sql`) and analytical queries (`analytics.sql`).
5. **Phase 5 — Data Quality Testing:** Automated quality checks (`test_data_quality.py`).
6. **Phase 6 — Analytics Dashboard:** Interactive reporting UI (`dashboard.py`).
7. **Phase 7 — Architecture & Final Documentation:** Detailed design notes (`docs/architecture.md`).

---

## Security & Data Handling

- Virtual environments (`.venv/`), environment files (`.env`), and AWS credentials are excluded via `.gitignore`.
- Source datasets and generated Bronze/Silver/Gold artifacts under `data/` are excluded from version control and must never be committed to Git.

---

## Getting Started

1. Activate the existing virtual environment from the project root:
   ```powershell
   .\.venv\Scripts\Activate.ps1
   ```
2. Dependencies will be listed in `requirements.txt` and installed as each implementation phase begins.
