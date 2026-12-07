<p align="center">
  <img src="assets/paintelligent-logo.png" alt="Paintelligent ETL Pipeline" width="160" />
</p>

<h1 align="center">Paintelligent ETL Pipeline</h1>

<p align="center">
  <strong>End-to-End Batch ETL Pipeline &amp; Prefect Analytics Workflow — Garcia Paint Center (Group 4)</strong>
</p>

---

An end-to-end batch ETL pipeline built for **Garcia Paint Center (Paintelligent)** using **Python**, **SQLite**, and **Prefect**. It extracts product catalog and sales CSV exports alongside paint formulation history from Supabase, validates and cleans records with quarantine tracking, loads reconciled analytical tables into a local SQLite data warehouse (`load/paintelligent.db`), and publishes executive BI summaries and cleaned tables directly to **Prefect Cloud Artifacts**.

---

## Team Roles (Group 4)

| Member | GitHub Account | Assigned Role | Key Responsibilities |
|---|---|---|---|
| **David Emanuel** | `@CDTdavidhaboc` | **Developer / Coder** | ETL pipeline scripts (`extraction.py`, `transformation.py`, `load.py`, `run_etl.py`), SQLite warehouse & idempotency logic, Prefect Cloud dashboard (`dashboard/build_dashboard.py`), repository hygiene |
| **Lawrence** | `@lawrence101204` | **GitHub Issues & Project Tracking** | Issue creation, acceptance criteria matching Stage 1–3 requirements, labeling, commit/PR traceability, and issue closure |
| **Trisha** | `@TrishaMacalindong28` | **Technical Documentation** | `README.md`, Stage 1–3 Markdown documentation (`docs/`), database ERD, and presentation alignment |

---

## End-to-End Architecture & Data Lineage

1. **Source Systems**
   - Product catalog CSV: `pipeline/CSV/All Products - Cleaned.csv` (`579` rows)
   - Sales transactions CSV: `pipeline/CSV/GPC_Sales - make equal.csv` (`796` rows)
   - Supabase PostgreSQL table: `paint_analysis_history` (`25` rows)
2. **Stage 1 — Extraction & Quarantine (`pipeline/extraction.py`)**
   - Ingests CSVs and Supabase records, enforces schema and data quality checks, quarantines failed records to `extraction/output/quarantine.csv`, and writes validated outputs + `extraction/output/extraction_metadata.json` + `logs/extraction.log`.
   - Halts immediately if source errors occur or the rejection rate exceeds `1.0%`.
3. **Stage 2 — Data Transformation (`pipeline/transformation.py`)**
   - Inherits the unified `batch_id` from Stage 1, standardizes headers/types/dates, validates RGB/JSON formulations, matches sales products against the product catalog, generates `PROD-...` and `SALE-...` IDs, derives the explicit `batch_window` (`2025-01-01 to 2025-12-31`), and writes `transformation/output/*.csv`, `handover_metadata.json`, and `logs/transformation.log`.
4. **Stage 3 — Data Load (`pipeline/load.py`)**
   - Runs **6 Pre-Load Validation Checks** (connection/write probe, schema match, approved handover status, handover row counts, disk space >= 50 MB, duplicate batch check).
   - Loads tables inside a single atomic SQLite transaction (`BEGIN IMMEDIATE ... COMMIT`) in strict parent-before-child order: `product_table` -> `sales_table` -> `paint_analysis_table`.
   - Enforces full rerun idempotency (SCD Type 1 upsert on `product_table` and `paint_analysis_table`; delete-by-`batch_id`-or-date-window then insert on `sales_table`).
   - Runs **7 Post-Load Validation & Reconciliation Checks** before committing (`conn.rollback()` on any critical failure), writes `load_log`, `load/load_metadata.json`, `load/paintelligent_readable.sql`, and `logs/load.log`.
5. **Stage 4 — Pure Prefect BI Dashboard (`dashboard/build_dashboard.py`)**
   - Runs automatically after Stage 3 succeeds, replaces prior artifact versions (`clear_existing_dashboard_artifacts`) so dashboards never stack, publishes **10 native Prefect Artifacts** (6 executive BI summaries/tables + all 4 cleaned/loaded SQLite tables), and opens the Prefect Cloud Artifacts UI automatically.
6. **Master Orchestrator (`run_etl.py`)**
   - Orchestrates Stages 1 -> 2 -> 3 -> 4 sequentially as Prefect `@flow` / `@task` runs (`paintelligent-etl-pipeline`), halting on failure and logging failure details to `logs/etl_failures.log`.

---

## Database Design (ERD)

The target SQLite analytical warehouse (`load/paintelligent.db`) uses `PRAGMA foreign_keys = ON` and `PRAGMA journal_mode = WAL`, exposing 4 core tables and 5 reporting views (`dim_product`, `fact_sales`, `fact_paint_analysis`, `agg_seasonal_sales`, `agg_product_sales`).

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
        TEXT load_code_version "v1.4.0"
    }
```

---

## Project Structure

```text
ETL-PIPELINE-G4/
├── assets/
│   └── paintelligent-logo.png  # Paintelligent project logo
├── dashboard/
│   └── build_dashboard.py      # Pure Prefect BI dashboard & table artifacts publisher
├── docs/
│   ├── extraction/extraction.md
│   ├── transformation/transformation.md
│   └── load/load.md
├── extraction/output/          # Validated Stage 1 CSVs, quarantine.csv, extraction_metadata.json
├── transformation/output/      # Transformed Stage 2 CSVs & handover_metadata.json
├── load/
│   ├── paintelligent.db        # Target SQLite Analytical Data Warehouse
│   ├── paintelligent_readable.sql
│   ├── load_metadata.json
│   └── rejected/load_rejected.csv
├── logs/                       # extraction.log, transformation.log, load.log
├── pipeline/
│   ├── CSV/                    # Source CSV datasets
│   ├── extraction.py           # Stage 1: Unified CSV + Supabase extraction & quarantine
│   ├── transformation.py       # Stage 2: Cleaning, validation, ID generation
│   └── load.py                 # Stage 3: Pre/Post checks, atomic SQLite load
├── run_etl.py                  # Master Prefect-orchestrated ETL runner (Stages 1 -> 4)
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
   *(Never commit `.env` — it is excluded by `.gitignore`.)*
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

## Prefect Business Dashboard Artifacts

Every run replaces prior versions and publishes **10 native Prefect Artifacts** directly from `load/paintelligent.db`:

- **Executive BI & Insights Artifacts (6):**
  - `paintelligent-executive-summary` — KPIs, ETL lineage, and actionable business insights
  - `paintelligent-monthly-sales` — 2025 monthly transactions, units sold, and revenue (PHP)
  - `paintelligent-seasonal-and-brand` — Dry vs. Rainy season and Brand revenue breakdown
  - `paintelligent-top-products` — Top 10 best-selling SKUs by revenue
  - `paintelligent-inventory-watchlist` — High-value zero-sales active SKUs & inactive (`is_active = 0`) items
  - `paintelligent-paint-formulations` — Custom paint hex color formulations from Supabase
- **Cleaned & Loaded Warehouse Table Artifacts (4):**
  - `loaded-product-table` (`579` rows)
  - `loaded-sales-table` (`796` rows)
  - `loaded-paint-analysis-table` (`25` rows)
  - `loaded-audit-load-log` (Stage 3 audit ledger)

---

## Latest Verified Batch Results

- **Unified Batch ID:** `BATCH-20261207-41BDCD`
- **Transformation Run ID:** `TR-20261207-E1FB87`
- **Load Run ID:** `LOAD-20261207-D9090B`
- **Batch Window:** `2025-01-01 to 2025-12-31`
- **Acceptance Decision:** `APPROVED` (`SUCCESS`, `0` rejected, `0` orphan foreign keys)
- **Reconciled Totals in `load/paintelligent.db`:**
  - `product_table`: **579 rows** (`562` active, `17` inactive; estimated price sum: `₱373,611.54`)
  - `sales_table`: **796 rows** (`₱574,810.00` total sales; `2,051` total units — **Dry Season:** `₱273,670.00` / 368 rows / 974 qty; **Rainy Season:** `₱301,140.00` / 428 rows / 1,077 qty)
  - `paint_analysis_table`: **25 rows** (`2026-09-03` to `2026-11-23`)

---

## Presentation & Dashboard Links

- **Prefect Cloud Dashboard (Live Artifacts):** https://app.prefect.cloud/account/e6f11c9b-d7dc-4567-8202-da8c78d481b8/workspace/f21fb640-2caa-4e2f-a73b-86acfb39ce81/artifacts
- **Final Presentation:** *(Trisha: add your Canva / Google Slides link or path here)*

---

## Stage Documentation

- [Stage 1: Extraction Documentation](docs/extraction/extraction.md)
- [Stage 2: Transformation Documentation](docs/transformation/transformation.md)
- [Stage 3: Data Load Documentation](docs/load/load.md)
