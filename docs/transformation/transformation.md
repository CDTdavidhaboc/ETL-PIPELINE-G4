# Stage 2: Data Transformation Documentation

## Objective

The purpose of Stage 2 is to convert the extracted Product, Sales, and Paint Analysis datasets into consistent, cleaned, and analysis-ready outputs for the next stage of the Paintelligent ETL pipeline.
The transformation process uses Python and Pandas. It standardizes source headers through flexible alias mapping, cleans values, validates data types and business rules, generates transformation-stage identifiers where required, and records records that cannot safely pass validation in `quarantine.csv`.
**Important distinction:** Flexible header mapping addresses differences in column naming. It does not automatically correct invalid values, missing required information, or inconsistent relationships between records. These are handled by the cleaning and validation rules in this document.

---

# 1. Transformation Input and Processing Specification

## 1.1 Input Sources

The Transformation Stage receives three datasets from the Extraction Stage:

| Input dataset | Content |
|---|---|
| Product CSV | Product names, purchase prices, estimated selling prices, stock quantities, categories, and brands. |
| Sales CSV | Sales dates, products, brands, categories, quantities, sales amounts, and seasons, where available. |
| Paint Analysis dataset | Records from the `paint_analysis_history` table, including color, RGB values, paint components, and analysis dates. |

The extraction scripts are loaded from the project directory. The Product and Sales data are returned by `csv_extraction.py`. Paint Analysis data are returned by `analysis_extraction.py`.
The transformation script writes its outputs to `transformation/output/` and its run log to `logs/transformation.log`. The quarantine output is `transformation/output/quarantine.csv`.

## 1.2 Batch Processing

The script processes the available extracted datasets in one transformation run. It transforms Products first, then Sales using the accepted Product output for product-reference checking, and then Paint Analysis separately.
Each run creates a run ID and batch ID and records timestamps, record counts, validation results, and processing status. If an exception interrupts processing, the error is written to the transformation log and the available quarantine records are saved.
The script generates new `product_id` and `sales_id` values during transformation. These identifiers are unique within the generated output for that run, but they change when the script is run again. Therefore, the generated IDs are run-specific identifiers and should not be treated as stable source-system identifiers across reruns.

## 1.3 Transformation Scope

| Dataset | Transformation activities |
|---|---|
| Products | Flexible header mapping, text trimming, price conversion, stock conversion, validation of product names and nonnegative numeric values, and generation of `product_id`. |
| Sales | Flexible header mapping, text trimming, quantity and sales-amount conversion, date parsing, product-reference checking, and generation of `sales_id`. |
| Paint Analysis | Flexible header mapping, text trimming, RGB validation, JSON-like component validation, analysis-date parsing, and duplicate checking for nonblank source IDs. |

The script creates standardized output schemas:

- `products_transformed.csv`
- `sales_transformed.csv`
- `paint_analysis_transformed.csv`
- `quarantine.csv`

The transformation stage does not load data into the target database. Loading is handled by the next ETL stage.

## 1.4 Dependencies and Assumptions

- Python and Pandas are available.
- The extraction scripts can be located and loaded.
- The extraction functions return DataFrames for Products, Sales, and Paint Analysis.
- Source column names may differ in capitalization, punctuation, spacing, abbreviations, or wording.
- The flexible header mapper normalizes header names and matches known aliases before applying limited field-specific heuristics.
- Unknown source columns are logged and preserved during mapping, but only fields in the documented output schema are included in the final output.
- Product and Sales records are matched using normalized product names. The current matching logic ignores case and leading/trailing whitespace, but it does not perform fuzzy matching.
- A missing optional value is not automatically an error. A nonblank value that cannot be converted to the required type may be rejected.
- Records rejected by the current validation rules are written to quarantine with a rule ID and reason.

---

# 2. Data Profiling and Issue Identification

Before defining and applying transformation rules, the extracted datasets from Garcia Paint Center CSV exports and the Paintelligent Supabase database were profiled to measure record volumes, completeness, formatting consistency, and data quality issues.

## 2.1 Profiled Datasets Overview

| Table / Source File | Source Type | Total Rows | Columns | Notes |
|---|---|---:|---:|---|
| `All Products - Cleaned.csv` (`products`) | CSV Export | 579 | 6 | Product catalog (`Product`, `Unit Purchase Price`, `Est. Price (PHP)`, `Stocks`, `Category`, `Brand`) |
| `GPC_Sales - make equal.csv` (`sales`) | CSV Export | 796 | 7 | Sales transactions (`Date`, `Brand`, `Product`, `Category`, `Total Sales (PHP)`, `Units Sold`, `Season`) |
| `paint_analysis_history` (`paint_analysis`) | Supabase Table | 25 | 4 | Color mixing history (`color_hex`, `rgb`, `paint_components`, `analysis_date`) |
| **Total Profiled** | **3 Sources** | **1,400** | — | **Profiled prior to transformation and loading** |

## 2.2 Identified Data Quality Issues (Profiling Results)

Each data quality issue identified during profiling is documented below with the affected table/file, column, issue type, sample values, measured count and percentage of affected records, and the planned treatment referencing Sections 3, 4, or 5.

| Table | Column | Issue Type | Example | Affected Records | Planned Treatment |
|---|---|---|---|---|---|
| `products` (`All Products - Cleaned.csv`) | `Category` | Missing values | `(blank / NaN)` | 28 (4.84%) | Retain as `NULL` (optional catalog field; monitored under 5% threshold — Section 3.3) |
| `products` (`All Products - Cleaned.csv`) | `Brand` | Missing values | `(blank / NaN)` | 26 (4.49%) | Retain as `NULL` for optional product catalog brand (Section 3.3) |
| `products` (`All Products - Cleaned.csv`) | `Unit Purchase Price` | Inconsistent numeric format (thousands separators) | `1,190.00`, `1,710.00`, `2,286.00` | 93 (16.06%) | Remove commas and currency symbols and convert to decimal (Rule `C-03`, Section 3.4) |
| `products` (`All Products - Cleaned.csv`) | `Est. Price (PHP)` | Inconsistent numeric format (thousands separators) | `1,300.00`, `1,450.00`, `1,400.00` | 95 (16.41%) | Remove commas and currency symbols and convert to decimal (Rule `C-03`, Section 3.4) |
| `products` (`All Products - Cleaned.csv`) | `Stocks` | Mixed units and text placeholders | `--`, `0.00 Gallon`, `12.00 Pieces`, `2.00 Sack` | 579 (100.00%) | Trim whitespace, parse pure whole numbers as integers, and preserve unit labels/placeholders as text (Section 3.3, Section 4.2) |
| `products` (`All Products - Cleaned.csv`) | `Product` | Duplicate product name with different price tiers | `TEST 1` (`750.00` vs `1,000.00`) | 2 (0.35%) | Preserve both rows and assign unique generated `product_id` (`PROD-...`) per row (Section 3.6, Section 4.4) |
| `products` (`All Products - Cleaned.csv`) | `Product` | Embedded status text in product name | `1L Custom Paint #2 Inactive`, `1L Custom Paint #3 Inactive` | 17 (2.94%) | Preserve original name without rewriting (Section 3.1); flag inactive status downstream |
| `products` (`All Products - Cleaned.csv`) | All columns | Non-standard headers and missing `product_id` | `Product`, `Est. Price (PHP)`, `Unit Purchase Price` | 579 (100.00%) | Map to canonical `snake_case` headers and generate `product_id` (Section 4.1, 4.3, 4.4) |
| `sales` (`GPC_Sales - make equal.csv`) | `Date` | Non-ISO date format (`MM/DD/YYYY`) | `01/01/2025`, `02/01/2025`, `05/01/2025` | 796 (100.00%) | Parse and standardize to ISO-8601 `YYYY-MM-DD` (Rule `C-06`, Section 4.2) |
| `sales` (`GPC_Sales - make equal.csv`) | All columns | Non-standard headers and missing `sales_id` | `Date`, `Total Sales (PHP)`, `Units Sold` | 796 (100.00%) | Map to canonical headers (`sales_date`, `unit_sold`, `quantity`) and generate `sales_id` (Section 4.1, 4.3, 4.4) |
| `paint_analysis` (`paint_analysis_history`) | `id` | Missing source identifier column | `(null / not extracted)` | 25 (100.00%) | Add canonical `id` column as `NULL` to match output schema contract (Section 4.2, 4.4) |
| `paint_analysis` (`paint_analysis_history`) | `color_hex` | Non-canonical header name | `#5CB85C`, `#60B86F` | 25 (100.00%) | Map `color_hex` to canonical `color` column (Section 4.1, 4.3) |
| `paint_analysis` (`paint_analysis_history`) | `rgb`, `paint_components` | Nested JSON/dict structures serialized as text | `{"r": 92, "g": 184, "b": 92}`, `[{"no": 1, "brand": "Boysen", ...}]` | 25 (100.00%) | Serialize as valid JSON, validate RGB `0–255` range and JSON syntax, quarantine malformed records (Rules `C-07`, `C-08`) |
| `paint_analysis` (`paint_analysis_history`) | `analysis_date` | Full UTC timestamp with fractional seconds | `2026-09-03T06:08:41.382+00:00` | 25 (100.00%) | Parse and standardize to ISO-8601 datetime string (Rule `C-06`, Section 4.2) |
| `products` / `sales` (QA error-handling test) | `Product`, `Brand`, `Price`, `Quantity`, `Date` | Invalid/negative values, blank/placeholder brands, unknown products, invalid dates | `-350`, `INVALID_PRICE`, `Sample Brand`, `Unknown Paint #01`, `invalid-date` | 107 / 107 test rows (100% caught) | Reject and quarantine with rule ID and reason; halt pipeline if rejection rate exceeds 1% (Rules `C-02`, `C-03`, `C-05`, `C-06`) |

## 2.3 Flexible Header Mapping

Because source spreadsheets and database exports may use different column names for the same attribute, headers are normalized and mapped before applying cleaning rules:

1. Trim whitespace around each source header.
2. Separate camel-case boundaries (e.g., `ProductName` → `Product_Name`).
3. Replace punctuation, spaces, and non-alphanumeric separators with underscores and convert to lowercase `snake_case`.
4. Match normalized headers against configured aliases (exact match first, then compact match, then safe field-specific heuristics).
5. Log all header mappings, unmapped columns, and any duplicate canonical headers (retaining the first mapped column).

| Canonical field | Example source headers |
|---|---|
| `product_name` | `Product Name`, `ProductName`, `Product`, `Item Description`, `Product Title` |
| `unit_purchase_price` | `Unit Purchase Price`, `Purchase Price`, `Cost Price`, `Unit Cost` |
| `estimated_price_php` | `Est. Price (PHP)`, `Estimated Price (PHP)`, `Selling Price`, `SRP` |
| `stocks` | `Stocks`, `Stock Quantity`, `Current Stock`, `On Hand`, `Available Quantity` |
| `sales_date` | `Date`, `Sales Date`, `Transaction Date`, `Date Sold`, `Order Date` |
| `quantity` | `Units Sold`, `Quantity`, `Qty`, `Quantity Sold` |
| `unit_sold` | `Total Sales (PHP)`, `Unit Sold`, `Sales Amount`, `Total Amount`, `Revenue` |
| `color` | `color_hex`, `Color`, `Hex Color` |
| `analysis_date` | `analysis_date`, `Analysis Date`, `Created At`, `Timestamp` |
| `paint_components` | `paint_components`, `Paint Components`, `Components`, `Formulation` |

### Header mapping limitations

Flexible mapping handles naming variations, but cannot guess the meaning of ambiguous headers such as `Amount` without confirmation. Unmapped headers are logged for review; if a required canonical column is missing, it is created as `NULL` and caught by the validation rules in Section 3.

---

# 3. Data Cleaning Rules

## 3.1 Cleaning Principles

The cleaning process follows these principles:

1. **Normalize names before validating values.** Flexible header mapping is applied before dataset-specific cleaning.
2. **Preserve source meaning.** Cleaning must not change a value's intended meaning.
3. **Trim text rather than rewriting it.** Leading and trailing whitespace is removed. Internal words, product sizes, model codes, and formulations are not changed automatically.
4. **Treat missing values according to field requirements.** Missing optional values can remain missing. A missing required value is rejected only where the current validation rules require it.
5. **Convert only interpretable values.** Values such as `₱1,250.00` can be converted to a decimal. A nonblank value such as `unknown` cannot be treated as a valid price without an approved business rule.
6. **Do not silently replace invalid values with zero.** Zero is a meaningful value for prices, stock, quantities, and sales amounts and must not be used as a default for missing or invalid data.
7. **Quarantine rather than silently discard rejected records.** Each rejected record must retain its original source values and the applicable rule ID and reason.
8. **Do not confuse header issues with value issues.** A correctly mapped column can still contain invalid data, and an unfamiliar header can cause the expected field to be missing.

## 3.2 Cleaning Rules

The following rules document the current behavior of `transformation.py`.

| Rule ID | Rule name | Dataset and field | Condition | Current action |
|---|---|---|---|---|
| C-01 | Text trimming | Product: `product_name`, `category`, `brand`; Sales: `brand`, `product`, `category`, `season`; Paint Analysis: `id`, `color`, `rgb`, `paint_components` | A text value has leading or trailing whitespace. | Trim leading and trailing whitespace. The script tracks a record as modified when it detects a change. |
| C-02 | Required identifying value | Products: `product_name`; Sales: `product`, `brand` | Product name or Sales product reference is blank, missing, or an unknown/placeholder name (e.g., `Unknown Paint`, `Unknown Product`); or Sales `brand` is blank or an unspecified placeholder (e.g., `Sample Brand`, `Unknown`, `Unspecified`, `No Brand`, `N/A`, `None`, `Test Brand`). | Quarantine the record. |
| C-03 | Numeric validation | Products: `unit_purchase_price`, `estimated_price_php`, `stocks`; Sales: `quantity`, `unit_sold` | A nonblank numeric value cannot be converted, or a value violates a nonnegative constraint. | Quarantine the record. Stock and quantity must be whole numbers. Negative prices, stocks, quantities, or sales amounts are rejected. |
| C-04 | Duplicate Paint Analysis ID | Paint Analysis: `id` | A nonblank ID has already appeared in the same input dataset. | Quarantine the later record with the duplicate ID. Blank IDs are not rejected by this duplicate check. |
| C-05 | Sales product-reference check | Sales: `product`; Products: `product_name` | A Sales product reference is an unknown/placeholder product (e.g., `Unknown Paint`, `Unknown Product`) or does not match any nonblank accepted Product name. | Quarantine the Sales record as unmatched. Matching is case-insensitive and trims leading/trailing spaces; it is not fuzzy matching. |
| C-06 | Date validation | Sales: `sales_date`; Paint Analysis: `analysis_date` | A nonblank date cannot be parsed. | Quarantine the record. Valid Sales dates are output as date strings; valid analysis dates are output as ISO-formatted datetime strings. |
| C-07 | RGB validation | Paint Analysis: `rgb` | A nonblank RGB value does not have an accepted three-channel structure or contains a channel outside 0–255. | Quarantine the record. Missing RGB values are allowed by this rule. |
| C-08 | Paint-component JSON validation | Paint Analysis: `paint_components` | A string begins with `{` or `[` but is not valid JSON. | Quarantine the record. Blank values and ordinary text that does not begin with `{` or `[` pass this check. |

## 3.3 Missing Values and Optional Fields

The current script does not require every field to be populated.

### Products

- `product_name` is required. A blank or unknown/placeholder product name is rejected under `C-02`.
- `unit_purchase_price` and `estimated_price_php` may be missing. If supplied as nonblank values, they must be convertible to decimals and must not be negative.
- `stocks` may be missing. If supplied as a nonblank value, it must be a whole number and must not be negative.
- `category` and `brand` may be missing.

### Sales

- `product` and `brand` are required. Blank or placeholder brands (e.g., `Sample Brand`, `Unknown`, `Unspecified`, `N/A`) are rejected under `C-02`, and unknown or unmatched products (e.g., `Unknown Paint`, `Unknown Product`) are rejected under `C-05`.
- `quantity`, `unit_sold`, and `sales_date` may be missing under the current code. If supplied as nonblank values, they must pass their respective conversion and validation rules.
- `category` and `season` may be missing.

### Paint Analysis

- `id`, `color`, `rgb`, `paint_components`, and `analysis_date` may be missing under the current rules.
- A nonblank duplicate `id` is rejected.
- Nonblank RGB, JSON-like component values, and dates are checked according to `C-06`, `C-07`, and `C-08`.

**Business-rule note:** If Garcia Paint Center requires additional fields to be mandatory, those requirements must be agreed upon and explicitly implemented. The documentation should not describe a field as mandatory when the current script allows it to be missing.

## 3.4 Numeric Conversion Rules

The current numeric helper removes commas, the Philippine peso symbol (`₱`), and the dollar symbol (`$`) before attempting decimal conversion.
Examples:

| Input | Field | Expected behavior |
|---|---|---|
| `₱1,250.00` | Price or sales amount | Converts to `1250.00`. |
| `1,250` | Stock or quantity | Converts to integer `1250`. |
| `10.5` | Stock or quantity | Rejected because it is not a whole number. |
| `-5` | Stock or quantity | Rejected because the value is negative. |
| `N/A` | Numeric field | Rejected when nonblank because it cannot be converted. |
| Blank value | Optional numeric field | Retained as missing. |

These examples describe the current conversion logic. If the source contains other formats, such as parentheses for negative values, text-based units, or locale-specific decimal separators, those formats should be handled only after their meaning is confirmed.

## 3.5 Product-Name Matching Rules

Sales records are checked against the Product dataset after Product transformation. The current comparison trims leading/trailing spaces and ignores capitalization.
The current logic does **not** automatically equate:

- Different product sizes, such as `Paint 1L` and `Paint 4L`.
- Different formulations or finishes.
- Abbreviations and full names that have not been configured.
- Internal repeated spaces or punctuation differences.
- Misspellings or similar but distinct names.

If these variations occur in the actual data, the team should create a reviewed matching-normalization rule or a verified product crosswalk. Fuzzy matching must not automatically merge similar products without review because it can connect a sale to the wrong product.
The current script applies `C-05` only if the accepted Product list is nonempty. If no valid Product names remain, this particular match check does not reject Sales records. The pipeline should therefore review Product output counts before approving Sales output.

## 3.6 Duplicate Handling

The current script checks duplicate identifiers only for Paint Analysis records with nonblank `id` values. The later occurrence of a duplicate ID is quarantined.
The script generates `product_id` and `sales_id` for Product and Sales outputs, so it does not use source IDs to detect duplicate Product or Sales transactions. Generated IDs identify output rows but do not prove that the original records are unique.
If duplicate Product or Sales rows are a concern, a separate duplicate-detection rule must be defined using verified source transaction IDs or an approved combination of fields. Records must not be removed merely because their values look similar; two genuine sales can contain the same product, date, quantity, and amount.

## 3.7 Cleaning Procedure

1. Load the extracted DataFrames.
2. Preserve a copy of each original dataset for quarantine records.
3. Normalize and map source headers using aliases and field-specific heuristics.
4. Log the mappings, unmapped headers, and duplicate canonical headers.
5. Add missing expected output columns so the standardized schema can be constructed.
6. Generate new Product and Sales identifiers.
7. Trim applicable text values.
8. Convert and validate numeric fields.
9. Validate required Product and Sales product-reference values.
10. Check Sales product references against accepted Product names.
11. Parse and validate date values.
12. Validate Paint Analysis RGB and paint-component values.
13. Quarantine records that fail the applicable validation rules.
14. Save transformed datasets, quarantine records, and run metadata.
15. Review record counts, rejection reasons, schema checks, and final transformation status.

## 3.8 Quarantine Output

The quarantine file contains these fields:

| Field | Purpose |
|---|---|
| `batch_id` | Identifies the transformation batch. |
| `source_dataset` | Identifies `products`, `sales`, or `paint_analysis`. |
| `source_row_number` | Records the source row position as calculated by the script. |
| `original_record` | Stores the original row as JSON text for review. |
| `rule_id` | Identifies the rule that caused rejection. |
| `quarantine_reason` | Describes why the record was rejected. |
| `quarantine_timestamp` | Records when the quarantine entry was created. |

The source row number is calculated as the DataFrame index plus two, which assumes a header row and a zero-based row index. If an extractor changes or resets row indexes, this number may not equal the original file's physical row number.
Quarantine entries should be grouped by `source_dataset`, `rule_id`, and `quarantine_reason` to identify recurring problems. Repeated rejection reasons should be investigated before changing validation rules.

---

# 4. Standardization and Data Type Rules

## 4.1 Column Name Standardization

All source headers are normalized to lowercase `snake_case` before alias matching. The resulting dataset uses the canonical output fields defined in the transformation script.
The mapper uses exact normalized aliases first, compact-equivalent aliases second, and limited heuristics afterward. Unknown headers are logged and preserved during mapping but are not included in the final output unless they correspond to a defined output field.
If two source columns map to the same canonical field, the current implementation keeps the first mapped column and drops the later duplicate canonical column. This behavior is logged. Such cases should be reviewed because the two columns may contain different information.

## 4.2 Output Schemas and Types

| Output file | Output columns | Intended data representation |
|---|---|---|
| `products_transformed.csv` | `product_id`, `product_name`, `unit_purchase_price`, `estimated_price_php`, `stocks`, `category`, `brand` | Generated string ID; text fields; decimal prices; integer stock |
| `sales_transformed.csv` | `sales_id`, `brand`, `product`, `category`, `sales_date`, `quantity`, `unit_sold`, `season` | Generated string ID; text fields; date string; integer quantity; decimal sales amount |
| `paint_analysis_transformed.csv` | `id`, `color`, `rgb`, `paint_components`, `analysis_date` | Source ID and text/structured fields; ISO-formatted datetime string |

CSV files do not preserve database-native data types. The table above describes the intended representation of values in the CSV outputs; the Load stage must apply the corresponding target database types.

## 4.3 Source-to-Canonical Field Mapping

### Products

| Canonical output field | Example accepted aliases |
|---|---|
| `product_name` | `product_name`, `product name`, `productname`, `product`, `item`, `item name`, `product description`, `item description`, `description`, `product title`, `name of product` |
| `unit_purchase_price` | `unit_purchase_price`, `unit purchase price`, `purchase price`, `cost price`, `unit cost`, `buying price`, `acquisition cost` |
| `estimated_price_php` | `estimated_price_php`, `estimated price (php)`, `estimated price php`, `estimated_price`, `price`, `unit price`, `selling price`, `retail price`, `selling price php`, `price php`, `srp`, `retail price php` |
| `stocks` | `stocks`, `stock`, `inventory`, `stock quantity`, `quantity in stock`, `current stock`, `available stock`, `on hand`, `qty on hand`, `available quantity` |
| `category` | `category`, `product category`, `classification`, `product type` |
| `brand` | `brand`, `manufacturer`, `make` |

### Sales

| Canonical output field | Example accepted aliases |
|---|---|
| `brand` | `brand` |
| `product` | `product`, `product_name`, `product name`, `item`, `item name`, `product description`, `item description`, `description`, `product title` |
| `category` | `category`, `product category`, `classification`, `product type` |
| `sales_date` | `sales_date`, `sales date`, `date`, `transaction date`, `date sold`, `order date`, `date of sale` |
| `quantity` | `quantity`, `qty`, `units sold`, `sold quantity`, `number of units`, `quantity sold` |
| `unit_sold` | `unit_sold`, `unit sold`, `sales amount`, `total amount`, `line amount`, `total price`, `revenue` |
| `season` | `season`, `seasonality`, `weather season` |

### Paint Analysis

| Canonical output field | Example accepted aliases |
|---|---|
| `id` | `id` |
| `color` | `color`, `color_hex`, `color hex` |
| `rgb` | `rgb` |
| `paint_components` | `paint_components`, `paint components` |
| `analysis_date` | `analysis_date`, `analysis date` |

The code also includes field-specific heuristics for some additional variants. The tables above list configured aliases; they should be kept synchronized with the actual alias dictionaries in `transformation.py`.

## 4.4 Generated Identifiers

The script discards any source `product_id` and `sales_id` columns before generating new IDs:

- Product IDs use the `PROD-` prefix.
- Sales IDs use the `SALE-` prefix.

These IDs are generated for every input row before row validation. Only IDs for accepted rows appear in the transformed output. Since a new random ID is generated on each run, rerunning the same source data will not preserve the same Product or Sales identifiers.
Paint Analysis IDs are not generated by the current script. The source `id` is retained when available, and duplicate nonblank IDs are checked.

## 4.5 Conversion Failure Handling

A nonblank value that fails conversion is quarantined according to the applicable cleaning rule. A blank optional value can remain missing.
If a required canonical field is absent because the source header was not mapped, the script may create the field as missing. For Products, this can lead to `C-02` for a missing `product_name`; for Sales, it can lead to `C-02` for a missing `product`. Other unmapped fields may remain null and will not necessarily cause rejection under the current rules.

---

# 5. Business Transformation Rules

This section defines the business rules that convert cleaned source datasets into business-ready analytical outputs for Garcia Paint Center (`products_transformed.csv`, `sales_transformed.csv`, `paint_analysis_transformed.csv`) and their target warehouse tables (`dim_product`, `fact_sales`, `fact_paint_analysis`).

## 5.1 Business Rules Catalog

| Rule ID | Input Columns | Logic | Output Column | Business Reason |
|---|---|---|---|---|
| `B-01` | `products.product_name` | Generate unique run identifier `PROD-<12-char-UUID>` for every accepted product row | `product_id` | Provides a standardized identifier for each product record in the transformation handover |
| `B-02` | `sales.product`, `sales.sales_date` | Generate unique run identifier `SALE-<12-char-UUID>` for every accepted sales row | `sales_id` | Uniquely identifies each sales transaction line for auditability and reconciliation |
| `B-03` | `products.product_name` | Set `0` if `'inactive'` appears in `LOWER(product_name)`, else `1` | `is_active` | Flags discontinued or inactive products for reporting filters without deleting historical references |
| `B-04` | `id`, `color`, `rgb`, `paint_components`, `analysis_date` | Compute deterministic `SHA-256` hash (first 24 uppercase hex chars) over canonical fields | `record_hash` | Enables deduplication and idempotent reruns when source `id` is null |
| `B-05` | `estimated_price_php`, `unit_purchase_price` | `estimated_price_php - unit_purchase_price` (analytical margin derivation) | `unit_margin_php` | Supports product-level profitability and margin analysis in downstream BI queries |
| `B-06` | `sales.product`, `products.product_name` | Reference lookup (inner match) using normalized product key (lowercase, trimmed, leading SKU stripped, unit abbreviations expanded e.g. `GAL` → `GALLON`); replace with canonical `product_name`; quarantine unmatched rows (`C-05`) | `sales.product` (canonical) | Ensures every sales record links to a valid catalog product and prevents orphan sales |
| `B-07` | `sales.product`, `dim_product.product_name` | Lookup `product_table.product_key` on canonical product name; reject if unmatched | `sales_table.product_key` | Establishes foreign-key referential integrity between `fact_sales` and `dim_product` |
| `B-08` | `sales.brand` | Exclude records where `brand` is blank or a placeholder (`'Sample Brand'`, `'Unknown'`, `'Unspecified'`, `'No Brand'`, `'N/A'`, `'None'`, `'Test Brand'`); quarantine and log count (`C-02`) | `(filter)` | Prevents unattributed or test brand rows from distorting brand performance reports |
| `B-09` | `products.product_name`, `sales.product` | Exclude records where product name is blank or an unknown placeholder (`'Unknown Paint'`, `'Unknown Product'`); quarantine and log count (`C-02` / `C-05`) | `(filter)` | Prevents unidentified placeholder items from entering inventory or revenue totals |
| `B-10` | `unit_purchase_price`, `estimated_price_php`, `quantity`, `unit_sold` | Exclude records with negative or non-convertible numeric values; quarantine and log count (`C-03`) | `(filter)` | Ensures negative or corrupted prices, quantities, and sales amounts are not counted as valid revenue or cost |
| `B-11` | `sales.season`, `sales.unit_sold`, `sales.quantity` | Group by `season` (`Dry` vs `Rainy`); calculate `COUNT(*)`, `SUM(unit_sold)`, and `SUM(quantity)` | Seasonal totals (`dry_season`, `rainy_season`) | Tracks seasonal sales performance and reconciles source-to-target revenue and volume |
| `B-12` | `products`, `sales`, `paint_analysis` | Model into Star Schema: Dimension `dim_product` (surrogate key `product_key`, SCD Type 1 upsert) and Facts `fact_sales` (`sales_key`, FK `product_key`, delete-by-`batch_id` + insert) & `fact_paint_analysis` (`analysis_key`, SCD Type 1 upsert on `record_hash`) | `dim_product`, `fact_sales`, `fact_paint_analysis` | Organizes cleaned data into analysis-ready dimension and fact tables with idempotent batch loads |

## 5.2 Derived Columns

- **`product_id` (`B-01`) & `sales_id` (`B-02`):** Generated during transformation because raw CSV exports do not contain persistent primary keys.
- **`is_active` (`B-03`):** Derived from `product_name` (`0` for items containing `Inactive`, `1` for active items) so business users can filter out inactive products while keeping historical sales intact.
- **`record_hash` (`B-04`):** Derived via `SHA-256` across `paint_analysis` fields to guarantee row uniqueness when Supabase `id` is not present.
- **`unit_margin_php` (`B-05`):** Calculated as `estimated_price_php - unit_purchase_price` for product profitability reporting.

## 5.3 Joins and Lookups

- **Sales-to-Product Reference Lookup (`B-06`):**
  - **Tables:** `sales` (left) looked up against accepted `products` (reference).
  - **Join Key:** Normalized product key (`normalize_product_key()` — case-insensitive, trimmed, SKU prefix removed, pack-size abbreviations expanded such as `GAL` → `GALLON` and `LTR` → `LITER`).
  - **Join Type:** Reference validation lookup (exact normalized match; no fuzzy guessing).
  - **Unmatched Records:** Quarantined under Rule `C-05` with the original row and reason so they are excluded from `sales_transformed.csv` and logged for review.
- **Fact-to-Dimension Surrogate Key Lookup (`B-07`):**
  - Resolves `sales_table.product_key` from `product_table.product_key` using the canonical product name; any orphan row fails foreign-key validation.

## 5.4 Aggregations

- **Row-Level Granularity Preserved in Output CSVs:** `sales_transformed.csv` preserves transaction-level granularity so downstream SQL queries can slice by any date, product, brand, or category.
- **Seasonal & Reconciliation Aggregations (`B-11`):**
  - **Grouping Level:** By `season` (`Dry` vs `Rainy`) and by `batch_id`.
  - **Measures & Functions:** `COUNT(*)` (transaction rows), `SUM(unit_sold)` (total sales revenue in PHP), `SUM(quantity)` (total units sold), and `SUM(estimated_price_php)` (catalog value).
  - **Purpose:** Supports seasonal demand reporting (Dry vs. Rainy season paint demand) and verifies 100% financial reconciliation between transformed CSVs and SQLite tables.

## 5.5 Filtering and Conditional Logic (Business Exclusions)

Raw records are extracted first without dropping business anomalies silently. Business exclusions are applied explicitly and recorded in `quarantine.csv` along with rule IDs, counts, and reasons:

- **Unspecified or Placeholder Brands (`B-08`):** Excluded under `C-02` (e.g., blank brand, `Sample Brand`, `Unknown`, `Unspecified`, `N/A`).
- **Unknown or Unmatched Products (`B-09`):** Excluded under `C-02` / `C-05` (e.g., `Unknown Paint`, `Unknown Product`, or items absent from the catalog).
- **Invalid or Negative Financial/Quantity Values (`B-10`):** Excluded under `C-03` (e.g., negative prices, negative quantities, or non-numeric strings).
- **Batch Rejection Gate:** If total quarantined records exceed the **1.0% threshold** (or any required dataset has zero valid rows), the batch is halted and prevented from loading into the database.

## 5.6 Dimensional Modeling Steps

- **Dimension Table — `dim_product` (`product_table`):**
  - Assigns an auto-incrementing warehouse surrogate key (`product_key`).
  - Handles changing product attributes (price updates, stock level changes, active status) using **Slowly Changing Dimension (SCD) Type 1 Upsert** matched on natural catalog attributes (`product_name`, `unit_purchase_price`, `estimated_price_php`, `category`, `brand`).
- **Fact Table — `fact_sales` (`sales_table`):**
  - Assigns surrogate key (`sales_key`) and links to `dim_product` via foreign key `product_key`.
  - Uses idempotent **Delete-by-`batch_id` + Insert** so rerunning the same batch never duplicates revenue.
- **Analytical Fact Table — `fact_paint_analysis` (`paint_analysis_table`):**
  - Assigns surrogate key (`analysis_key`) and uses **SCD Type 1 Upsert** on `record_hash` to keep color formulation history deduplicated across reruns.

---

# 6. Transformed Data Contract and Naming Convention

## 6.1 Required Output Schema

| Output file | Required output columns |
|---|---|
| `products_transformed.csv` | `product_id`, `product_name`, `unit_purchase_price`, `estimated_price_php`, `stocks`, `category`, `brand` |
| `sales_transformed.csv` | `sales_id`, `brand`, `product`, `category`, `sales_date`, `quantity`, `unit_sold`, `season` |
| `paint_analysis_transformed.csv` | `id`, `color`, `rgb`, `paint_components`, `analysis_date` |

The output columns follow the schemas defined in the script. Missing source columns are added as missing values before validation, so a matching output schema alone does not prove that source fields were correctly mapped or populated.

## 6.2 Naming Conventions

| Item | Convention |
|---|---|
| Source header normalization | Lowercase `snake_case` |
| Canonical fields | Use the defined output column names |
| Generated Product identifier | `product_id`, with a `PROD-` prefix |
| Generated Sales identifier | `sales_id`, with a `SALE-` prefix |
| Paint Analysis identifier | Preserve source `id` when available |
| Output files | Use the three documented transformed CSV filenames |
| Unknown source columns | Log them; do not include them in the fixed output schema unless explicitly mapped |

## 6.3 Schema Consistency

Before processing, source headers are normalized and mapped. The transformation then creates the expected output columns and orders them according to the documented schema.
The current schema validation checks the output column names and order. It does not independently prove that every source field was mapped correctly. Therefore, the mapping log and missing-value checks must also be reviewed.

---

# 7. Transformation Validation and Data Quality Checks

## 7.1 Validation Checks

| Check | Purpose | Current criterion |
|---|---|---|
| Output schema | Confirm consistent output columns | Output column names and order match the documented schema. |
| Record reconciliation | Account for every input row | `records_read = records_output + records_rejected` for each dataset. |
| Generated IDs | Check generated Product and Sales IDs | Accepted output IDs are nonblank and unique within that run. |
| Product reference check | Identify Sales records that cannot be matched | Apply the current exact normalized-name comparison when the accepted Product list is nonempty. |
| Date validation | Detect unparseable nonblank dates | Invalid date values are quarantined. |
| RGB validation | Check RGB structure and channel ranges | Nonblank values must meet the accepted RGB structure and use channel values from 0 to 255. |
| Paint component validation | Detect malformed JSON-like strings | Strings beginning with `{` or `[` must be valid JSON. |
| Rejection-rate review | Determine whether manual review is needed | Calculate the rate across all datasets and compare it with the configured threshold. |

## 7.2 Record Reconciliation

The pipeline checks:
`records_read = records_output + records_rejected`
Modified records that pass validation remain part of `records_output`; `records_modified` is a separate metric and is not added to the reconciliation equation.
This check verifies record accounting. It does not establish that accepted records are semantically correct, so the team must also inspect mapping logs, quarantine reasons, and dataset-specific metrics.

## 7.3 Rejection Rate

The current code calculates the overall rejection rate across all three datasets:
`Rejection Rate (%) = (Total records rejected / Total records read) × 100`
The code uses a 1% threshold:

- At or below 1%, the rejection-rate check passes if at least one record was read.
- Above 1%, the batch is marked for manual review.
- If no records were read, the transformation fails rather than being automatically approved.

A high rejection rate should first be investigated by dataset, rule ID, and quarantine reason. The threshold is a review trigger, not a reason to weaken validation or accept invalid data. If a threshold is changed, the project team should document and approve the change.

## 7.4 Status Outcomes

The script can report:

- `SUCCESS`: no records were rejected and critical checks passed.
- `SUCCESS_WITH_QUARANTINE`: some records were rejected, but the total rejection rate did not exceed the configured 1% threshold and critical checks passed.
- `MANUAL_REVIEW`: the rejection rate exceeded 1%, while critical checks did not fail.
- `FAILED`: a critical schema, record-reconciliation, or generated-ID check failed, no input records were read, or an exception interrupted processing.

The status describes the transformation run. It does not replace manual investigation of repeated data-quality problems.

---

# 8. Transformation Metadata and Logs

## 8.1 Metadata Fields

The script records run information in its transformation log and prepares metadata with fields such as:

| Field | Purpose |
|---|---|
| `run_id` | Unique identifier for the transformation run. |
| `parent_run_id` | Extraction run reference, when supplied by the extractor. |
| `batch_id` | Identifier for the transformation batch. |
| `batch_window` | Description of the processed input range. |
| `table_name` | Names of the datasets processed. |
| `start_timestamp` | Transformation start time in UTC. |
| `end_timestamp` | Transformation end time in UTC. |
| `status` | Overall transformation status. |
| `records_read` | Total records received across the datasets. |
| `records_output` | Total accepted records written to output. |
| `records_rejected` | Total quarantined records. |
| `records_modified` | Number of retained records marked as modified. |
| `dataset_metrics` | Per-dataset read, output, modified, and rejected counts. |
| `rules_applied` | Rule IDs associated with each dataset. |
| `validation_results` | Results of schema, reconciliation, generated-ID, and rejection-rate checks. |
| `error_message` | Error information, if any. |
| `duration_seconds` | Elapsed processing time. |
| `code_version` / `rules_version` | Transformation and rule version identifiers. |
| `transformation_log` | Path to the transformation log. |
| `quarantine_file` | Path to the quarantine output. |

The current extraction integration returns a placeholder parent run ID rather than a real extraction run ID. This should be updated if the extraction stage exposes run metadata.

## 8.2 Log Contents

The log records:

- Run and batch identifiers.
- Start and finish timestamps.
- Extracted record counts.
- Header mappings and unmapped headers.
- Dataset-level read, output, modified, and rejected counts.
- Rules associated with each dataset.
- Validation results and overall rejection rate.
- Quarantine file location and count.
- Exceptions and error details.

The log should be reviewed together with `quarantine.csv`. The log provides a summary; the quarantine file provides record-level reasons for rejection.

---

# 9. Log Retention, Quarantined Data, and Access

## 9.1 Retention

The current script defines a 30-day log-retention policy. The constant documents the intended retention period; automatic deletion or archival is not implemented by the transformation script itself.

| Item | Specification |
|---|---|
| Log location | `logs/transformation.log` |
| Quarantine location | `transformation/output/quarantine.csv` |
| Intended retention | 30 days, subject to project policy |
| Access | Authorized team members responsible for the ETL process |
| Deletion or archival | Managed separately; do not assume the script automatically deletes old records |

## 9.2 Data Preservation

The transformation functions keep a copy of each original input DataFrame for the purpose of recording rejected records. The extracted source files are not intentionally overwritten by the transformation process.
Quarantine records should be reviewed and retained according to the project's data-handling requirements. If logs or quarantine records contain business-sensitive information, access should be limited to authorized team members.

---

# 10. Transformation Acceptance and Handover Rules

This section defines the acceptance conditions, decision rules, and handover contract that determine whether transformed outputs can proceed to Stage 3 (Load).

**Pre-defined Rejection-Rate Threshold (1.0%) and Justification:** The Paintelligent ETL project defines a **1.0% maximum acceptable rejection rate** in advance (configured in code before processing data, not chosen after inspecting results). At most 1% of records may be quarantined for isolated source anomalies (e.g., a single typo or malformed date) while still allowing automated daily batch progression. Any rejection rate above **1.0%** indicates a systemic source, mapping, or data-entry issue that could distort Garcia Paint Center's revenue, inventory, or seasonal reports and therefore must halt automatic loading for manual investigation.

## 10.1 Acceptance Rules

| Rule ID | Validation Condition | Acceptance Criteria | Pipeline Action | Decision Type | Responsible Role (if Manual) |
|---|---|---|---|---|---|
| `A-01` | All critical checks (`schema`, `record_reconciliation`, `generated_ids`) pass and `records_read > 0` | `rejection_rate = 0.0%` (0 records quarantined) | Mark batch `SUCCESS`, write transformed CSVs and `handover_metadata.json`, and proceed automatically to Stage 3 (`pipeline/load.py`). | Automatic | N/A (Automated) |
| `A-02` | All critical checks pass and `records_read > 0`, with minor isolated rejections | `0.0% < rejection_rate <= 1.0%` | Mark batch `SUCCESS_WITH_QUARANTINE`, retain rejected rows in `quarantine.csv`, write transformed CSVs, and proceed automatically to Stage 3 (`pipeline/load.py`). | Automatic | N/A (Automated; quarantine reviewed post-run by ETL Data Engineer) |
| `A-03` | Critical checks pass, but rejection rate exceeds threshold or non-critical warnings occur | `rejection_rate > 1.0%` or non-critical warning triggered | Mark batch `MANUAL_REVIEW`, **hold batch** (do **not** proceed to Load), log failure summary to `logs/etl_failures.log`, and await sign-off or source correction. | Manual | ETL Data Engineer / Analytics Lead |
| `A-04` | One or more critical checks fail (`schema`, `record_reconciliation`, `generated_ids`), `records_read = 0`, Stage 1 Extraction failed, or an unhandled exception occurs | Critical validation `FAIL` or zero valid records | Mark batch `FAILED` / `REJECTED`, **stop pipeline immediately** (skip Load), retain quarantined rows, log error details to `logs/etl_failures.log`, and require source/code fix before manual rerun (no blind automatic retry). | Automatic (Halt) / Manual (Fix & Rerun) | ETL Data Engineer |

## 10.2 Required Decisions

- **Automatic Approval (`APPROVED`):**
  - Triggered when all critical validation checks (`schema`, `record_reconciliation`, `generated_ids`) return `PASS`, at least one valid record is read across the datasets, and the overall rejection rate is **≤ 1.0%** (`A-01` or `A-02`).
  - The batch proceeds automatically from Stage 2 (`pipeline/transformation.py`) to Stage 3 (`pipeline/load.py`).
- **Manual Review (`MANUAL REVIEW`):**
  - Triggered when non-critical warnings occur or the rejection rate exceeds **1.0%** without a critical schema/reconciliation failure (`A-03`).
  - The pipeline holds the batch and skips database loading until the **ETL Data Engineer / Analytics Lead** inspects `logs/transformation.log`, `logs/etl_failures.log`, and `quarantine.csv` to fix the source data or approve the rerun.
- **Rejection or Failure (`REJECTED`):**
  - Triggered when any critical check returns `FAIL`, Stage 1 Extraction fails, zero input records are read, or a processing exception interrupts execution (`A-04`).
  - The pipeline stops immediately, preserves all quarantined records for audit, does **not** load into SQLite, and requires root-cause resolution before rerunning.
- **Handover (End-to-End Stage Gating):**
  - **Stage 1 → Stage 2 (Extraction to Transformation):** If Extraction (`pipeline/extraction.py`) succeeds (`SUCCESS` or `SUCCESS_WITH_QUARANTINE`, rejection rate ≤ 1.0%), it creates validated extracted CSVs in `extraction/output/` (`products_extracted.csv`, `sales_extracted.csv`, `paint_analysis_extracted.csv`) plus `extraction/output/extraction_metadata.json` and passes them to Stage 2 (`pipeline/transformation.py`). If Extraction fails, Transformation and Load do not run.
  - **Stage 2 → Stage 3 (Transformation to Load):** After transforming the extracted data, if Transformation (`pipeline/transformation.py`) succeeds, it stores the standardized outputs as CSV files in `transformation/output/` (`products_transformed.csv`, `sales_transformed.csv`, `paint_analysis_transformed.csv`) together with `transformation/output/handover_metadata.json` and `logs/transformation.log`, then hands off to Stage 3 (`pipeline/load.py`). If Transformation fails or is held for `MANUAL REVIEW`, Load does not run.
  - **Stage 3 → SQLite & Stored Aggregations:** If Stage 3 (`pipeline/load.py`) passes all Pre-Load and Post-Load checks (`SUCCESS` / `APPROVED`), the batch is committed into SQLite (`load/paintelligent.db` and `load/paintelligent_readable.sql`), dimensional views (`dim_product` with `unit_margin_php`, `fact_sales`, `fact_paint_analysis`) are updated, and **the aggregated results are stored** inside SQLite (`agg_seasonal_sales` and `agg_product_sales`) as well as in `load/load_metadata.json` and `logs/load.log`. If Load fails, the transaction is rolled back completely.

## 10.3 Decision Rules Summary

| Overall Condition | Acceptance Decision | Pipeline Action |
|---|---|---|
| All tables `PASS` and rejection rate ≤ 1.0% | `APPROVED` | Store transformed CSVs and proceed automatically to Load → SQLite + stored aggregations |
| One or more non-critical `WARNING` or rejection rate > 1.0% | `MANUAL REVIEW` | Hold batch, skip Load, and require ETL Data Engineer / Analytics Lead review |
| One or more critical `FAIL` (or Stage 1 Extraction failed) | `REJECTED` | Stop pipeline, quarantine violated rows, log to `logs/etl_failures.log`, fix before rerun |

## 10.4 Validation Summary (Latest Verified Run: `TR-20261129-A40C6E`)

| Validation Summary | Result |
|---|---|
| `products` transformation (`579 / 579` accepted, `0` rejected) | `PASS` |
| `sales` transformation (`796 / 796` accepted, `0` rejected) | `PASS` |
| `paint_analysis` transformation (`25 / 25` accepted, `0` rejected) | `PASS` |
| Rejection rate check (`0.000% <= 1.0%`) | `PASS` |
| **Overall Transformation** | **`APPROVED` (Proceed to Load)** |

## 10.5 Handover Reference Package

| Handover Step | Trigger Condition | Output CSV / Storage Artifacts | Metadata & Log Reference | Consumed By / Target |
|---|---|---|---|---|
| **1. Extraction → Transformation** | Extraction status is `SUCCESS` or `SUCCESS_WITH_QUARANTINE` (≤ 1.0% rejected) | `extraction/output/products_extracted.csv`<br>`extraction/output/sales_extracted.csv`<br>`extraction/output/paint_analysis_extracted.csv`<br>`extraction/output/quarantine.csv` | `extraction/output/extraction_metadata.json`<br>`logs/extraction.log` | `pipeline/transformation.py` (Stage 2) |
| **2. Transformation → Load** | Transformation decision is `APPROVED` (`SUCCESS` or `SUCCESS_WITH_QUARANTINE`) | `transformation/output/products_transformed.csv`<br>`transformation/output/sales_transformed.csv`<br>`transformation/output/paint_analysis_transformed.csv` | `transformation/output/handover_metadata.json`<br>`logs/transformation.log` | `pipeline/load.py` (Stage 3 — see `docs/load/load.md`) |
| **3. Load → SQLite Warehouse & Stored Aggregations** | Pre-Load & Post-Load checks `PASS` (`status=SUCCESS`, `decision=APPROVED`) | `load/paintelligent.db` (`product_table`, `sales_table`, `paint_analysis_table`, `load_log`, `dim_product`, `fact_sales`, `fact_paint_analysis`, `agg_seasonal_sales`, `agg_product_sales`)<br>`load/paintelligent_readable.sql` | `load/load_metadata.json`<br>`logs/load.log`<br>`load/backups/paintelligent_<batch_id>.db` | SQLite BI queries, dashboards, and stored seasonal/product aggregations |

- **Latest Verified Handover IDs:** `Parent Extraction Run ID: EXT-20261129-ACA22F` | `Transformation Run ID: TR-20261129-A40C6E` | `Batch ID: BATCH-20261129-0865BB` | `Total Handed Over: 1,400 records (0 rejected)`.

---

## 11. Common Transformation Problems and Mitigation

During the transformation stage, several data quality problems may occur when cleaning, standardizing, validating, and matching the extracted Product, Sales, and Paint Analysis datasets. These problems can affect the number of accepted records and the reliability of the transformed outputs. The following table identifies potential problems and the corresponding mitigation strategies.

| Problem | Possible Cause | Impact | Mitigation |
|---|---|---|---|
| Unrecognized Column Headers | Source CSV files use different column names, abbreviations, capitalization, or spacing than the expected output schema. | Required fields may remain empty, causing records to fail validation or produce incomplete transformed data. | Use flexible header mapping with predefined aliases and header normalization. Review unmapped headers in the transformation log and add verified aliases when necessary. |
| Invalid or Missing Price Values | Purchase prices or estimated selling prices contain nonnumeric text, currency symbols, commas, or missing values. | Invalid prices may cause product records to be quarantined or reduce the reliability of product pricing analysis. | Remove supported currency symbols and thousands separators before numeric conversion. Preserve missing optional prices and quarantine nonblank values that cannot be converted safely. |
| Inconsistent Stock Values | Stock data may contain whole numbers, decimal values, text, or descriptions such as `N/A` and `Out of stock`. | Strict integer validation may reject otherwise usable product records or make stock values difficult to interpret consistently. | Preserve stock values without requiring every value to be an integer. Keep the original meaning of text values and avoid automatically converting unknown values to zero. Apply numeric conversion only when the value can be interpreted safely. |
| Unmatched Sales Product Names | Sales records may contain product codes, differences in capitalization, extra spaces, punctuation, or packaging abbreviations that differ from the Product catalog. | Valid sales records may be quarantined because the transformation cannot identify their corresponding products. | Normalize capitalization, whitespace, punctuation, recognized product-code prefixes, and approved packaging abbreviations before matching. Review remaining unmatched names and use a verified product crosswalk when necessary. |
| Invalid Sales Dates | Sales dates may use inconsistent formats, contain invalid dates, or include values that cannot be interpreted unambiguously. | Sales records may be quarantined, affecting sales reporting and date-based analysis. | Parse supported date formats and standardize valid dates into a consistent output format. Quarantine nonblank dates that cannot be interpreted safely and review ambiguous formats before conversion. |
| Invalid RGB Values | Paint Analysis records contain RGB values with missing channels, malformed structures, or channel values outside the range of 0–255. | Invalid color information may affect paint color analysis and the reliability of stored color records. | Validate the RGB structure and ensure each channel falls within the accepted range. Quarantine invalid nonblank values while allowing missing RGB values when permitted by the validation rules. |
| Malformed Paint Components | The `paint_components` field contains malformed JSON when the value is intended to be a JSON object or array. | Paint component information may not be usable by later processes that expect structured data. | Validate JSON-formatted component values before accepting them. Quarantine malformed JSON-like values and preserve the original record for correction. |
| Duplicate Paint Analysis IDs | Multiple Paint Analysis records contain the same nonblank source identifier. | Duplicate identifiers may create ambiguity when identifying or processing paint analysis records. | Check nonblank source IDs for duplicates within the input dataset. Retain the first occurrence and quarantine subsequent duplicates for review. |
| High Quarantine or Rejection Rate | Multiple records fail validation because of incorrect values, unmapped headers, or unmatched product references. | Too many records may be excluded from transformed outputs, reducing data completeness and delaying the next ETL stage. | Group quarantine records by dataset, rule ID, and rejection reason. Correct source data or improve verified mapping and normalization rules. Recalculate the rejection rate and require manual review when it exceeds the configured 1% threshold. |
| Inconsistent Generated Identifiers | Product and Sales identifiers are regenerated whenever the transformation script runs. | Identifiers may change between runs, making it difficult to compare records across batches or maintain stable references. | Document generated IDs as run-specific identifiers. If stable identifiers are required across runs, use persistent source identifiers or an approved, reproducible key-generation strategy. |

These mitigation strategies help reduce avoidable record rejections while preserving data quality. Validation rules should only be adjusted when the revised behavior is consistent with the source data and approved business requirements. Records that cannot be interpreted safely should remain available in `quarantine.csv` for investigation rather than being silently discarded or incorrectly transformed.

# Expected Output

Stage 2 produces standardized and validated Product, Sales, and Paint Analysis CSV files, a quarantine file for rejected records, and logs describing the transformation run.
Flexible header mapping handles configured naming variations before cleaning and validation. The remaining rules address the quality and consistency of the values themselves. This separation allows the pipeline to accommodate different source-header conventions without silently accepting invalid prices, quantities, dates, RGB values, component data, or unmatched product references.
