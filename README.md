# Paintelligent ETL Pipeline (Group 4)

An end-to-end batch ETL pipeline built for *Garcia Paint Center (Paintelligent)* using *Python*, *SQLite*, and *Prefect*. It extracts product catalog and sales CSV exports alongside paint formulation records from Supabase, cleans and validates them with quarantine tracking, and loads reconciled analytical tables into a local SQLite data warehouse (load/paintelligent.db).

---

## Team Roles (Group 4)

| Member | GitHub Account | Assigned Role | Key Responsibilities |
|---|---|---|---|
| *David Emanuel* | @CDTdavidhaboc | *Lead Developer / Coder* | ETL pipeline scripts (extraction.py, transformation.py, load.py, run_etl.py), SQLite schema & idempotency logic, Prefect orchestration, repository hygiene |
| *Lawrence* | @lawrence101204 | *GitHub Issues & Project Tracking* | Issue creation, acceptance criteria aligned to rubric stages, labeling, PR/commit traceability, and issue closure |
| *Trisha* | @TrishaMacalindong28 | *Technical Documentation* | README.md, Stage 1–3 Markdown documentation (docs/), database ERD, and presentation alignment |

---

## Architecture & Six-Stage Data Lineage

1. *Source* — Product catalog (pipeline/CSV/All Products - Cleaned.csv), sales transactions (pipeline/CSV/GPC_Sales - make equal.csv), and Supabase paint_analysis_history.
2. *Stage 1: Extraction & Quarantine* (pipeline/extraction.py) — Ingests CSVs and Supabase records, enforces validation rules, quarantines bad rows (extraction/output/quarantine.csv), and writes validated outputs + extraction_metadata.json.
3. *Stage 2: Transformation* (pipeline/transformation.py) — Standardizes headers, types, dates, and product matches; generates PROD-... / SALE-... IDs; outputs transformation/output/*.csv and handover_metadata.json.
4. *Stage 3: Data Load* (pipeline/load.py) — Runs 6 pre-load checks, loads target tables inside a single atomic SQLite transaction (BEGIN IMMEDIATE ... COMMIT), runs 7 post-load reconciliation checks, and logs to load_log, load/load_metadata.json, and logs/load.log.
5. *Orchestration & Verification* (run_etl.py) — Runs Stages 1 → 2 → 3 in strict order using Prefect (@flow / @task) with automatic fallback, halting on stage failure and fetching live reconciled totals from load/paintelligent.db.
6. *Analytics & Business Output* — Analytical SQL views (dim_product, fact_sales, fact_paint_analysis, agg_seasonal_sales, agg_product_sales) power dashboards and decision-making reports.

---

## Database Design (ERD)

```mermaid
erDiagram
    product_table ||--o{ sales_table : "product_key (1:N)"

    product_table {
        INTEGER product_key PK "AUTOINCREMENT Surrogate Key"
        TEXT product_id UK "NOT NULL (PROD-...)"
        TEXT product_name "NOT NULL"
        NUMERIC unit_purchase_price "CHECK >= 0"
        NUMERIC estimated_price_php "CHECK >= 0"
        TEXT stocks "Permissive stock label"
        TEXT category
        TEXT brand
        INTEGER is_active "DEFAULT 1 (0=Inactive, 1=Active)"
        TEXT batch_id "NOT NULL"
        TEXT transformation_run_id "NOT NULL"
        TEXT loaded_at "NOT NULL (UTC ISO-8601)"
    }

    sales_table {
        INTEGER sales_key PK "AUTOINCREMENT Surrogate Key"
        TEXT sales_id UK "NOT NULL (SALE-...)"
        INTEGER product_key FK "NOT NULL -> product_table(product_key)"
        TEXT brand
        TEXT product "NOT NULL"
        TEXT category
        TEXT sales_date "NOT NULL (YYYY-MM-DD)"
        INTEGER quantity "NOT NULL CHECK >= 0"
        NUMERIC unit_sold "NOT NULL CHECK >= 0"
        TEXT season "Dry / Rainy"
        TEXT batch_id "NOT NULL"
        TEXT transformation_run_id "NOT NULL"
        TEXT loaded_at "NOT NULL (UTC ISO-8601)"
    }

    paint_analysis_table {
        INTEGER analysis_key PK "AUTOINCREMENT Surrogate Key"
        TEXT id "Nullable Source ID"
        TEXT record_hash UK "NOT NULL (SHA-256 Match Key)"
        TEXT color "NOT NULL (Hex)"
        TEXT rgb
        TEXT paint_components "JSON Array"
        TEXT analysis_date "NOT NULL (ISO-8601)"
        TEXT batch_id "NOT NULL"
        TEXT transformation_run_id "NOT NULL"
        TEXT loaded_at "NOT NULL (UTC ISO-8601)"
    }

    load_log {
        INTEGER log_id PK "AUTOINCREMENT"
        TEXT run_id "NOT NULL (LOAD-...)"
        TEXT transformation_run_id "NOT NULL (TR-...)"
        TEXT batch_id "NOT NULL (BATCH-...)"
        TEXT batch_window "NOT NULL"
        TEXT table_name "NOT NULL"
        TEXT load_type "INCREMENTAL"
        TEXT load_start_ts
        TEXT load_end_ts
        REAL load_duration_sec
        INTEGER records_received
        INTEGER records_inserted
        INTEGER records_updated
        INTEGER records_rejected
        TEXT status "SUCCESS / WARNING / FAILED"
        TEXT pre_load_result "PASS / FAIL"
        TEXT post_load_result "PASS / WARNING / FAIL"
        TEXT error_code
        TEXT error_message
        TEXT load_code_version
    }
```

---

## Project Structure

```text
ETL-PIPELINE-G4/
│
├── assets/
│   └── paintelligent-logo.png    # Paintelligent project logo
│
├── dashboard/
│   └── build_dashboard.py        # Pure Prefect BI dashboard & table artifacts publisher
│
├── docs/
│   ├── extraction/
│   │   └── extraction.md
│   ├── transformation/
│   │   └── transformation.md
│   └── load/
│       └── load.md
│
├── extraction/
│   └── output/                   # Validated Stage 1 CSVs, quarantine.csv, extraction_metadata.json
│
├── transformation/
│   └── output/                   # Transformed Stage 2 CSVs & handover_metadata.json
│
├── load/
│   ├── paintelligent.db         # Target SQLite Analytical Data Warehouse
│   ├── paintelligent_readable.sql
│   ├── load_metadata.json
│   └── rejected/
│       └── load_rejected.csv
│
├── logs/                         # extraction.log, transformation.log, load.log
│
├── pipeline/
│   ├── CSV/                      # Source CSV datasets
│   ├── extraction.py             # Stage 1: Unified CSV + Supabase extraction & quarantine
│   ├── transformation.py        # Stage 2: Cleaning, validation, ID generation
│   └── load.py                   # Stage 3: Pre/Post checks, atomic SQLite load
│
├── run_etl.py                    # Master Prefect-orchestrated ETL runner (Stages 1 → 4)
├── requirements.txt
├── .env.example
└── .gitignore
```

---
## Setup Instructions

1. **Clone the repository:**

   ```bash
   git clone https://github.com/CDTdavidhaboc/ETL-PIPELINE-G4.git
   cd ETL-PIPELINE-G4
   ```

2. **Install Python dependencies (Python 3.12 recommended):**

   ```bash
   python -m pip install -r requirements.txt
   ```

3. **Configure Supabase credentials:**

   Copy `.env.example` to `.env` and add your Paintelligent Supabase credentials:

   ```bash
   cp .env.example .env
   ```

   *Never commit `.env` — it is excluded by `.gitignore`.*

4. **Sign in to Prefect Cloud (one-time setup for the Prefect Dashboard):**

   ```bash
   python -m prefect cloud login
   ```
   

---
## How to Run the Pipeline

### Run the Full End-to-End ETL Pipeline + Prefect Dashboard (Recommended)

```bash
python run_etl.py
```

### Run Only Stage 3: Data Load (and Auto-Publish Prefect Dashboard)

```bash
python pipeline/load.py
```

### Refresh Only the Prefect Dashboard Artifacts

```bash
python dashboard/build_dashboard.py
```

---

## Latest Verified Batch Results

- *Batch ID:* BATCH-20261207-B98E6F
- *Extraction Run ID:* EXT-20261207-054D0C
- *Transformation Run ID:* TR-20261207-10C7CC
- *Load Run ID:* LOAD-20261207-26B91E
- *Batch Window:* 2025-01-01 to 2025-12-31
- *Acceptance Decision:* APPROVED (SUCCESS)
- **Reconciled Counts in load/paintelligent.db:**
  - product_table: *579 rows* (estimated price sum: ₱373,611.54)
  - sales_table: *796 rows* (₱574,810.00 total sales — Dry Season: ₱273,670.00 / 368 rows / 974 qty; Rainy Season: ₱301,140.00 / 428 rows / 1,077 qty; Total Qty: 2,051; 0 orphan foreign keys)
  - paint_analysis_table: *25 rows* (2026-09-03 to 2026-11-23)

---

## Presentation & Dashboard Links

- *Final Presentation:*
(Paste Canva / Google Slides link or path here)
- *Business Dashboard:*
(Paste Power BI / Looker Studio / Tableau link or path here)

---

## Stage Documentation

- [Stage 1: Extraction Documentation](docs/extraction/extraction.md)
- [Stage 2: Transformation Documentation](docs/transformation/transformation.md)
- [Stage 3: Data Load Documentation](docs/load/load.md)