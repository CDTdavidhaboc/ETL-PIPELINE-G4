"""
Paintelligent ETL - Stage 1: Unified Data Extraction & Quarantine

Combines CSV extraction (`All Products - Cleaned.csv`, `GPC_Sales - make equal.csv`) and Supabase
extraction (`paint_analysis_history`) into a single module, validates every
extracted record, quarantines failed rows to `extraction/output/quarantine.csv`,
writes validated handover files to `extraction/output/`, and logs structured
reports to `logs/extraction.log` and stdout.

If extraction or data validation fails (source error, zero valid records, or
rejection rate > 1.0%), this stage exits with code 1 so Transformation and
Load do not run.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import pandas as pd
from dotenv import load_dotenv
from supabase import Client, create_client

sys.dont_write_bytecode = True

# ---------------------------------------------------------------------------
# PATHS & ENVIRONMENT
# ---------------------------------------------------------------------------
PIPELINE_DIR = Path(__file__).resolve().parent        # pipeline/
CSV_DIR = PIPELINE_DIR / "CSV"                        # pipeline/CSV/
PROJECT_ROOT = PIPELINE_DIR.parent                    # ETL-PIPELINE-G4/

# --- INPUT CSV FILES TO SCAN (change filenames here only) ---
PRODUCTS_CSV_FILE = "All Products - Cleaned.csv"
SALES_CSV_FILE = "GPC_Sales - make equal.csv"
LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

EXTRACTION_OUTPUT_DIR = PROJECT_ROOT / "extraction" / "output"
EXTRACTION_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

EXTRACTION_LOG_FILE = LOG_DIR / "extraction.log"
QUARANTINE_FILE = EXTRACTION_OUTPUT_DIR / "quarantine.csv"
EXTRACTION_METADATA_FILE = EXTRACTION_OUTPUT_DIR / "extraction_metadata.json"

EXTRACTED_FILES = {
    "products": EXTRACTION_OUTPUT_DIR / "products_extracted.csv",
    "sales": EXTRACTION_OUTPUT_DIR / "sales_extracted.csv",
    "paint_analysis": EXTRACTION_OUTPUT_DIR / "paint_analysis_extracted.csv",
}

load_dotenv(PROJECT_ROOT / ".env")

DEFAULT_ANALYSIS_TABLE = "paint_analysis_history"
DEFAULT_ANALYSIS_COLUMNS = [
    "color_hex",
    "rgb",
    "paint_components",
    "analysis_date",
]

QUARANTINE_COLUMNS = [
    "batch_id",
    "source_dataset",
    "source_row_number",
    "original_record",
    "rule_id",
    "quarantine_reason",
    "quarantine_timestamp",
]

MAX_ALLOWED_REJECTION_RATE_PCT = 1.0

PRODUCT_ALIASES = {
    "product_name": {"product_name", "product name", "productname", "product", "item", "item name", "product description", "item description", "description", "product title", "name of product", "product label"},
    "unit_purchase_price": {"unit_purchase_price", "unit purchase price", "purchase price", "cost price", "unit cost", "buying price", "acquisition cost", "purchase cost", "cost per unit", "unit purchase cost"},
    "estimated_price_php": {"estimated_price_php", "estimated price (php)", "estimated price php", "estimated_price", "price", "unit price", "selling price", "retail price", "selling price php", "price php", "srp", "retail price php", "unit selling price", "selling price per unit", "estimated selling price", "selling price (php)"},
    "stocks": {"stocks", "stock", "inventory", "stock quantity", "quantity in stock", "current stock", "available stock", "on hand", "qty on hand", "available quantity", "quantity available", "stock on hand", "current inventory", "inventory quantity"},
    "category": {"category", "product category", "classification", "product type"},
    "brand": {"brand", "manufacturer", "make"},
}

SALES_ALIASES = {
    "brand": {"brand"},
    "product": {"product", "product_name", "product name", "item", "item name", "product description", "item description", "description", "product title"},
    "category": {"category", "product category", "classification", "product type"},
    "sales_date": {"sales_date", "sales date", "date", "transaction date", "date sold", "order date", "date of sale"},
    "quantity": {"quantity", "qty", "units sold", "sold quantity", "number of units", "quantity sold", "sales quantity", "qty sold", "units"},
    "unit_sold": {"unit_sold", "unit sold", "sales amount", "total amount", "line amount", "total price", "revenue", "sales revenue", "amount sold", "transaction amount", "total sales"},
    "season": {"season", "seasonality", "weather season"},
}

PAINT_ALIASES = {
    "id": {"id"},
    "color": {"color", "color_hex", "color hex", "hex color", "colour", "hex code", "color code"},
    "rgb": {"rgb"},
    "paint_components": {"paint_components", "paint components", "components", "formulation", "mixture", "ingredients", "paint formula"},
    "analysis_date": {"analysis_date", "analysis date", "created_at", "created at", "timestamp", "date analyzed", "date of analysis"},
}


# ---------------------------------------------------------------------------
# LOGGING & HELPERS
# ---------------------------------------------------------------------------
def _emit(message: str = "") -> None:
    """Write a line to both stdout and logs/extraction.log safely."""
    print(message, flush=True)
    with open(EXTRACTION_LOG_FILE, "a", encoding="utf-8") as log_fh:
        log_fh.write(message + "\n")


def get_timestamp() -> str:
    """Return the current local time as a formatted string."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def utc_timestamp() -> str:
    """Return an ISO-8601 UTC timestamp."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def generate_run_id(prefix: str = "RUN") -> str:
    """Generate a unique run ID, e.g. RUN-20261129-A1B2C3."""
    date_part = datetime.now().strftime("%Y%m%d")
    unique_part = uuid.uuid4().hex[:6].upper()
    return f"{prefix}-{date_part}-{unique_part}"


def log_extraction_report(report: dict[str, Any]) -> None:
    """Write a structured extraction report to stdout and logs/extraction.log."""
    divider = "=" * 70
    lines = [
        "",
        divider,
        f"[{get_timestamp()}] EXTRACTION REPORT",
        divider,
        f"  Pipeline Run ID            : {report['pipeline_run_id']}",
        f"  Table or File Name         : {report['source_name']}",
        f"  Extraction Start Timestamp : {report['start_timestamp']}",
        f"  Extraction End Timestamp   : {report['end_timestamp']}",
        f"  Extraction Status          : {report['status']}",
        f"  Number of Records Read     : {report['records_read']}",
        f"  Number of Records Extracted: {report['records_extracted']}",
        f"  Number of Records Rejected : {report['records_rejected']}",
        f"  Extraction Window          : {report['data_range']}",
        f"  Validation Results         : {report['validation_result']}",
        f"  Error Message or Error Code: {report['error']}",
        f"  Extraction Duration        : {report['duration']}",
        divider,
        "",
    ]
    _emit("\n".join(lines))


# ---------------------------------------------------------------------------
# VALIDATION & QUARANTINE HELPERS
# ---------------------------------------------------------------------------
def normalize_column_name(value: Any) -> str:
    text = str(value).strip()
    text = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", text)
    return re.sub(r"[^A-Za-z0-9]+", "_", text).strip("_").lower()


def resolve_column(df: pd.DataFrame, canonical: str, aliases: dict[str, set[str]]) -> str | None:
    """Find the actual column name in df matching a canonical field."""
    target_names = {normalize_column_name(a) for a in aliases.get(canonical, {canonical})}
    target_compact = {re.sub(r"[^a-z0-9]", "", n) for n in target_names}
    for col in df.columns:
        norm = normalize_column_name(col)
        comp = re.sub(r"[^a-z0-9]", "", norm)
        if norm in target_names or comp in target_compact:
            return col
    return None


def is_missing_scalar(value: Any) -> bool:
    if value is None or value is pd.NA or value is pd.NaT:
        return True
    if isinstance(value, (list, tuple, dict, set)):
        return False
    try:
        result = pd.isna(value)
        return bool(result) if not hasattr(result, "__len__") else False
    except (TypeError, ValueError):
        return False


def is_blank(value: Any) -> bool:
    if is_missing_scalar(value):
        return True
    return isinstance(value, str) and value.strip() == ""


def as_decimal(value: Any) -> Any:
    if is_missing_scalar(value) or (isinstance(value, str) and not value.strip()):
        return pd.NA
    cleaned = str(value).strip().replace(",", "").replace("₱", "").replace("$", "")
    try:
        number = Decimal(cleaned)
        return number if number.is_finite() else pd.NA
    except (InvalidOperation, ValueError):
        return pd.NA


def as_integer(value: Any) -> Any:
    number = as_decimal(value)
    if is_missing_scalar(number):
        return pd.NA
    if number != number.to_integral_value():
        return pd.NA
    return int(number)


def parse_date(value: Any) -> Any:
    if is_blank(value):
        return pd.NaT
    try:
        if isinstance(value, str):
            text_value = value.strip()
            formats = (
                "%Y-%m-%d", "%Y-%m-%d %H:%M:%S",
                "%m/%d/%Y", "%m/%d/%Y %H:%M:%S",
                "%d/%m/%Y", "%d/%m/%Y %H:%M:%S",
                "%Y/%m/%d", "%d-%m-%Y", "%m-%d-%Y",
            )
            for fmt in formats:
                try:
                    return datetime.strptime(text_value, fmt)
                except ValueError:
                    continue
            return pd.to_datetime(text_value, errors="raise")
        return pd.to_datetime(value, errors="raise")
    except (ValueError, TypeError, OverflowError, pd.errors.OutOfBoundsDatetime):
        return pd.NaT


def validate_rgb(value: Any) -> bool:
    if is_missing_scalar(value) or (isinstance(value, str) and not value.strip()):
        return True
    parsed = value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            numbers = re.findall(r"-?\d+", value)
            if len(numbers) != 3:
                return False
            parsed = [int(n) for n in numbers]
    if isinstance(parsed, dict):
        lowered = {str(k).lower(): v for k, v in parsed.items()}
        if {"r", "g", "b"}.issubset(lowered):
            parsed = [lowered["r"], lowered["g"], lowered["b"]]
        else:
            return False
    if not isinstance(parsed, (list, tuple)) or len(parsed) != 3:
        return False
    try:
        return all(0 <= int(c) <= 255 for c in parsed)
    except (TypeError, ValueError, OverflowError):
        return False


def validate_json_like(value: Any) -> bool:
    if is_missing_scalar(value) or (isinstance(value, str) and not value.strip()):
        return True
    if not isinstance(value, str):
        return True
    text_value = value.strip()
    if not text_value.startswith(("{", "[")):
        return True
    try:
        json.loads(text_value)
        return True
    except json.JSONDecodeError:
        return False


def normalize_product_key(value: Any) -> str:
    if is_blank(value):
        return ""
    text_value = str(value).strip().casefold().replace("₱", " ")
    text_value = re.sub(r"[^a-z0-9]+", " ", text_value)
    tokens = text_value.split()
    if len(tokens) > 1 and re.fullmatch(r"(?:[a-z]{1,6}\d+[a-z0-9]*|sku\d*)", tokens[0]):
        tokens = tokens[1:]
    abbreviations = {"gal": "gallon", "gals": "gallon", "ltr": "liter", "ltrs": "liter", "l": "liter", "qt": "quart", "pt": "pint"}
    tokens = [abbreviations.get(tok, tok) for tok in tokens]
    return " ".join(tokens)


def add_quarantine(
    quarantine: list[dict[str, Any]],
    batch_id: str,
    dataset: str,
    row_number: int,
    record: dict[str, Any],
    rule_id: str,
    reason: str,
) -> None:
    quarantine.append({
        "batch_id": batch_id,
        "source_dataset": dataset,
        "source_row_number": row_number,
        "original_record": json.dumps(record, ensure_ascii=False, default=str),
        "rule_id": rule_id,
        "quarantine_reason": reason,
        "quarantine_timestamp": utc_timestamp(),
    })


INVALID_BRAND_VALUES = {
    "sample brand",
    "unknown",
    "unknown brand",
    "unspecified",
    "no brand",
    "none",
    "null",
    "n/a",
    "na",
    "test",
    "test brand",
}


def is_unspecified_brand(value: Any) -> bool:
    """Return True if brand is blank or a generic placeholder like 'Sample Brand'."""
    if is_blank(value):
        return True
    return str(value).strip().casefold() in INVALID_BRAND_VALUES


def is_unknown_product(value: Any) -> bool:
    """Return True if product name is blank or an unknown/placeholder product."""
    if is_blank(value):
        return True
    text = str(value).strip().casefold()
    return text.startswith("unknown") or "unknown paint" in text or "unknown product" in text


def validate_and_quarantine_products(
    df: pd.DataFrame,
    batch_id: str,
    quarantine: list[dict[str, Any]],
    rule_violations: list[dict[str, str]],
) -> tuple[pd.DataFrame, int]:
    """Validate extracted products rows and quarantine invalid records."""
    if df.empty:
        return df.copy(), 0

    name_col = resolve_column(df, "product_name", PRODUCT_ALIASES)
    cost_col = resolve_column(df, "unit_purchase_price", PRODUCT_ALIASES)
    price_col = resolve_column(df, "estimated_price_php", PRODUCT_ALIASES)

    valid_indices: list[int] = []
    rejected = 0

    for pos, (idx, row) in enumerate(df.iterrows()):
        source_row = pos + 2
        violations: list[tuple[str, str]] = []

        prod_name = row.get(name_col) if name_col else None
        if is_blank(prod_name):
            violations.append(("C-02", "Missing required product name"))
        elif is_unknown_product(prod_name):
            violations.append(("C-02", "Unknown or placeholder product name"))

        for col_name, label in [(cost_col, "unit_purchase_price"), (price_col, "estimated_price_php")]:
            if not col_name:
                continue
            raw_val = row.get(col_name)
            dec_val = as_decimal(raw_val)
            if not is_blank(raw_val) and is_missing_scalar(dec_val):
                violations.append(("C-03", f"Invalid decimal value in {label}"))
            elif not is_missing_scalar(dec_val) and dec_val < 0:
                violations.append(("C-03", f"Negative value in {label}"))

        if violations:
            rejected += 1
            for r_id, reason in violations:
                rule_violations.append({"source_dataset": "products", "rule_id": r_id, "quarantine_reason": reason})
            combined_rules = ", ".join(dict.fromkeys(r for r, _ in violations))
            combined_reasons = "; ".join(reason for _, reason in violations)
            add_quarantine(quarantine, batch_id, "products", source_row, row.to_dict(), combined_rules, combined_reasons)
        else:
            valid_indices.append(idx)

    return df.loc[valid_indices].reset_index(drop=True), rejected


def validate_and_quarantine_sales(
    df: pd.DataFrame,
    valid_products_df: pd.DataFrame,
    batch_id: str,
    quarantine: list[dict[str, Any]],
    rule_violations: list[dict[str, str]],
) -> tuple[pd.DataFrame, int]:
    """Validate extracted sales rows and quarantine invalid records."""
    if df.empty:
        return df.copy(), 0

    brand_col = resolve_column(df, "brand", SALES_ALIASES)
    prod_col = resolve_column(df, "product", SALES_ALIASES)
    qty_col = resolve_column(df, "quantity", SALES_ALIASES)
    sold_col = resolve_column(df, "unit_sold", SALES_ALIASES)
    date_col = resolve_column(df, "sales_date", SALES_ALIASES)

    # Build valid product lookup keys from valid_products_df
    valid_product_keys: set[str] = set()
    prod_name_col = resolve_column(valid_products_df, "product_name", PRODUCT_ALIASES) if not valid_products_df.empty else None
    if prod_name_col:
        for val in valid_products_df[prod_name_col].tolist():
            key = normalize_product_key(val)
            if key:
                valid_product_keys.add(key)

    valid_indices: list[int] = []
    rejected = 0

    for pos, (idx, row) in enumerate(df.iterrows()):
        source_row = pos + 2
        violations: list[tuple[str, str]] = []

        brand_val = row.get(brand_col) if brand_col else None
        if is_unspecified_brand(brand_val):
            violations.append(("C-02", "Missing or unspecified brand"))

        prod_val = row.get(prod_col) if prod_col else None
        if is_blank(prod_val):
            violations.append(("C-02", "Missing product reference"))
        elif is_unknown_product(prod_val):
            violations.append(("C-05", "Unknown or placeholder product in sales"))
        elif normalize_product_key(prod_val) not in valid_product_keys:
            violations.append(("C-05", "Sales product does not match a Product record"))

        if qty_col:
            raw_qty = row.get(qty_col)
            int_qty = as_integer(raw_qty)
            if not is_blank(raw_qty) and is_missing_scalar(int_qty):
                violations.append(("C-03", "Invalid integer value in quantity"))
            elif not is_missing_scalar(int_qty) and int_qty < 0:
                violations.append(("C-03", "Negative value in quantity"))

        if sold_col:
            raw_sold = row.get(sold_col)
            dec_sold = as_decimal(raw_sold)
            if not is_blank(raw_sold) and is_missing_scalar(dec_sold):
                violations.append(("C-03", "Invalid decimal value in unit_sold"))
            elif not is_missing_scalar(dec_sold) and dec_sold < 0:
                violations.append(("C-03", "Negative value in unit_sold"))

        if date_col:
            raw_date = row.get(date_col)
            parsed_dt = parse_date(raw_date)
            if not is_blank(raw_date) and is_missing_scalar(parsed_dt):
                violations.append(("C-06", "Invalid sales_date"))

        if violations:
            rejected += 1
            for r_id, reason in violations:
                rule_violations.append({"source_dataset": "sales", "rule_id": r_id, "quarantine_reason": reason})
            combined_rules = ", ".join(dict.fromkeys(r for r, _ in violations))
            combined_reasons = "; ".join(reason for _, reason in violations)
            add_quarantine(quarantine, batch_id, "sales", source_row, row.to_dict(), combined_rules, combined_reasons)
        else:
            valid_indices.append(idx)

    return df.loc[valid_indices].reset_index(drop=True), rejected


def validate_and_quarantine_paint_analysis(
    df: pd.DataFrame,
    batch_id: str,
    quarantine: list[dict[str, Any]],
    rule_violations: list[dict[str, str]],
) -> tuple[pd.DataFrame, int]:
    """Validate extracted paint analysis rows and quarantine invalid records."""
    if df.empty:
        return df.copy(), 0

    id_col = resolve_column(df, "id", PAINT_ALIASES)
    rgb_col = resolve_column(df, "rgb", PAINT_ALIASES)
    comp_col = resolve_column(df, "paint_components", PAINT_ALIASES)
    date_col = resolve_column(df, "analysis_date", PAINT_ALIASES)

    seen_ids: set[str] = set()
    valid_indices: list[int] = []
    rejected = 0

    for pos, (idx, row) in enumerate(df.iterrows()):
        source_row = pos + 2
        violations: list[tuple[str, str]] = []

        if id_col and not is_blank(row.get(id_col)):
            ident = str(row.get(id_col)).strip()
            if ident in seen_ids:
                violations.append(("C-04", "Duplicate paint analysis id"))
            else:
                seen_ids.add(ident)

        if rgb_col and not is_blank(row.get(rgb_col)) and not validate_rgb(row.get(rgb_col)):
            violations.append(("C-07", "Malformed RGB value or channel outside 0-255"))

        if comp_col and not is_blank(row.get(comp_col)) and not validate_json_like(row.get(comp_col)):
            violations.append(("C-08", "Malformed JSON in paint_components"))

        if date_col:
            raw_date = row.get(date_col)
            parsed_dt = parse_date(raw_date)
            if not is_blank(raw_date) and is_missing_scalar(parsed_dt):
                violations.append(("C-06", "Invalid analysis_date"))

        if violations:
            rejected += 1
            for r_id, reason in violations:
                rule_violations.append({"source_dataset": "paint_analysis", "rule_id": r_id, "quarantine_reason": reason})
            combined_rules = ", ".join(dict.fromkeys(r for r, _ in violations))
            combined_reasons = "; ".join(reason for _, reason in violations)
            add_quarantine(quarantine, batch_id, "paint_analysis", source_row, row.to_dict(), combined_rules, combined_reasons)
        else:
            valid_indices.append(idx)

    return df.loc[valid_indices].reset_index(drop=True), rejected


# ---------------------------------------------------------------------------
# CSV EXTRACTION
# ---------------------------------------------------------------------------
def extract_csv(file_name: str, **kwargs) -> tuple[pd.DataFrame, bool, str]:
    """
    Extract data from a single CSV file inside pipeline/CSV/.
    Returns (DataFrame, ok_flag, error_msg).
    """
    file_path = CSV_DIR / file_name
    try:
        if not file_path.exists():
            return pd.DataFrame(), False, f"File not found at {file_path}"

        df = pd.read_csv(file_path, encoding="utf-8-sig", **kwargs)
        if not df.empty and (df.columns.isnull().any() or len(df.columns) == 0):
            return pd.DataFrame(), False, "CSV has no valid column headers"
        return df, True, "N/A"
    except Exception as exc:
        return pd.DataFrame(), False, str(exc)


# ---------------------------------------------------------------------------
# SUPABASE EXTRACTION
# ---------------------------------------------------------------------------
def get_supabase_client() -> Client:
    url = os.environ.get("SUPABASE_URL")
    key = os.environ.get("SUPABASE_KEY")

    if not url or not key:
        raise ValueError(
            "Missing SUPABASE_URL or SUPABASE_KEY in environment variables."
        )

    return create_client(url, key)


def extract_specific_columns(
    table_name: str,
    columns: list[str],
) -> tuple[pd.DataFrame, bool, str, str]:
    """
    Extract selected columns from a Supabase table.
    Returns (DataFrame, ok_flag, data_range, error_msg).
    """
    data_range = "N/A"
    try:
        supabase = get_supabase_client()
        column_string = ",".join(columns)

        response = (
            supabase.table(table_name)
            .select(column_string)
            .execute()
        )

        df = pd.DataFrame(response.data, columns=columns)

        if not df.empty and list(df.columns) != columns:
            return pd.DataFrame(columns=columns), False, data_range, f"Expected {columns}, got {list(df.columns)}"

        if "analysis_date" in df.columns and not df.empty:
            try:
                dates = pd.to_datetime(df["analysis_date"], errors="coerce").dropna()
                data_range = f"{dates.min().date()} to {dates.max().date()}" if not dates.empty else "No valid analysis dates"
            except (ValueError, TypeError):
                data_range = "Full available table"
        else:
            data_range = "Full available table"

        return df, True, data_range, "N/A"
    except Exception as exc:
        return pd.DataFrame(columns=columns), False, data_range, f"{type(exc).__name__}: {exc}"


def evaluate_dataset_status(
    source_name: str,
    total_read: int,
    total_valid: int,
    total_rejected: int,
) -> tuple[str, str, str]:
    """Return (status, validation_result, error_msg) for a single extracted dataset."""
    if total_read == 0:
        return "SUCCESS", "PASS (empty file)", "N/A"
    rej_rate = total_rejected / total_read * 100.0
    if total_valid == 0:
        return (
            "FAILED",
            f"FAIL (all {total_rejected}/{total_read} records quarantined)",
            f"All {total_read} records in {source_name} failed validation and were quarantined",
        )
    if rej_rate > MAX_ALLOWED_REJECTION_RATE_PCT:
        return (
            "FAILED",
            f"FAIL ({total_rejected}/{total_read} quarantined, {rej_rate:.2f}% > {MAX_ALLOWED_REJECTION_RATE_PCT:.2f}%)",
            f"{source_name} rejection rate {rej_rate:.2f}% exceeds maximum allowed {MAX_ALLOWED_REJECTION_RATE_PCT:.2f}%",
        )
    if total_rejected > 0:
        return "SUCCESS_WITH_QUARANTINE", f"PASS WITH QUARANTINE ({total_rejected} rejected)", "N/A"
    return "SUCCESS", "PASS", "N/A"


# ---------------------------------------------------------------------------
# MAIN EXTRACTION & QUARANTINE ORCHESTRATOR
# ---------------------------------------------------------------------------
def run_extraction(
    analysis_table: str = DEFAULT_ANALYSIS_TABLE,
    analysis_columns: list[str] | None = None,
) -> int:
    """
    Run full Stage 1 Extraction & Quarantine:
      1. Extract products.csv, sales (1).csv, and Supabase paint_analysis_history.
      2. Validate rows and quarantine ONLY failed records to `extraction/output/quarantine.csv`.
      3. Write validated extracted CSVs + `extraction_metadata.json` for Stage 2.
      4. Return 0 on SUCCESS/SUCCESS_WITH_QUARANTINE, or 1 on FAILED.
    """
    columns = analysis_columns if analysis_columns is not None else DEFAULT_ANALYSIS_COLUMNS
    batch_id = generate_run_id("BATCH")
    overall_run_id = generate_run_id("EXT")
    start_clock = time.perf_counter()
    start_ts = utc_timestamp()

    quarantine: list[dict[str, Any]] = []
    rule_violations: list[dict[str, str]] = []
    source_errors: list[str] = []

    _emit("=" * 70)
    _emit(f"[{get_timestamp()}] STARTING STAGE 1: UNIFIED EXTRACTION & QUARANTINE")
    _emit(f"  Run ID  : {overall_run_id}")
    _emit(f"  Batch ID: {batch_id}")
    _emit("=" * 70)

    # --- 1. Extract & validate products CSV ---
    t0 = time.time()
    s_ts = get_timestamp()
    products_raw, prod_ok, prod_err = extract_csv(PRODUCTS_CSV_FILE)
    if prod_ok:
        products_valid, prod_rej = validate_and_quarantine_products(
            products_raw, batch_id, quarantine, rule_violations
        )
        prod_status, prod_val, prod_err = evaluate_dataset_status(
            PRODUCTS_CSV_FILE, len(products_raw), len(products_valid), prod_rej
        )
        if prod_status == "FAILED":
            source_errors.append(prod_err)
    else:
        products_valid, prod_rej = pd.DataFrame(), 0
        prod_status, prod_val = "FAILED", "FAIL"
        source_errors.append(f"{PRODUCTS_CSV_FILE}: {prod_err}")

    log_extraction_report({
        "pipeline_run_id": generate_run_id("RUN"),
        "source_name": PRODUCTS_CSV_FILE,
        "start_timestamp": s_ts,
        "end_timestamp": get_timestamp(),
        "status": prod_status,
        "records_read": len(products_raw),
        "records_extracted": len(products_valid),
        "records_rejected": prod_rej,
        "data_range": "N/A for CSV files",
        "validation_result": prod_val,
        "error": prod_err,
        "duration": f"{time.time() - t0:.3f}s",
    })

    # --- 2. Extract & validate sales CSV ---
    t0 = time.time()
    s_ts = get_timestamp()
    sales_raw, sales_ok, sales_err = extract_csv(SALES_CSV_FILE)
    if sales_ok:
        sales_valid, sales_rej = validate_and_quarantine_sales(
            sales_raw, products_valid, batch_id, quarantine, rule_violations
        )
        sales_status, sales_val, sales_err = evaluate_dataset_status(
            SALES_CSV_FILE, len(sales_raw), len(sales_valid), sales_rej
        )
        if sales_status == "FAILED":
            source_errors.append(sales_err)
    else:
        sales_valid, sales_rej = pd.DataFrame(), 0
        sales_status, sales_val = "FAILED", "FAIL"
        source_errors.append(f"{SALES_CSV_FILE}: {sales_err}")

    log_extraction_report({
        "pipeline_run_id": generate_run_id("RUN"),
        "source_name": SALES_CSV_FILE,
        "start_timestamp": s_ts,
        "end_timestamp": get_timestamp(),
        "status": sales_status, 
        "records_read": len(sales_raw),
        "records_extracted": len(sales_valid),
        "records_rejected": sales_rej,
        "data_range": "N/A for CSV files",
        "validation_result": sales_val,
        "error": sales_err,
        "duration": f"{time.time() - t0:.3f}s",
    })

    # --- 3. Extract & validate Supabase paint_analysis_history ---
    t0 = time.time()
    s_ts = get_timestamp()
    paint_raw, paint_ok, paint_range, paint_err = extract_specific_columns(analysis_table, columns)
    if paint_ok:
        paint_valid, paint_rej = validate_and_quarantine_paint_analysis(
            paint_raw, batch_id, quarantine, rule_violations
        )
        paint_status, paint_val, paint_err = evaluate_dataset_status(
            analysis_table, len(paint_raw), len(paint_valid), paint_rej
        )
        if paint_status == "FAILED":
            source_errors.append(paint_err)
    else:
        paint_valid, paint_rej = pd.DataFrame(columns=columns), 0
        paint_status, paint_val = "FAILED", "FAIL"
        source_errors.append(f"{analysis_table}: {paint_err}")

    log_extraction_report({
        "pipeline_run_id": generate_run_id("RUN"),
        "source_name": analysis_table,
        "start_timestamp": s_ts,
        "end_timestamp": get_timestamp(),
        "status": paint_status,
        "records_read": len(paint_raw),
        "records_extracted": len(paint_valid),
        "records_rejected": paint_rej,
        "data_range": paint_range,
        "validation_result": paint_val,
        "error": paint_err,
        "duration": f"{time.time() - t0:.3f}s",
    })

    # --- 4. Write Quarantine CSV ---
    pd.DataFrame(quarantine, columns=QUARANTINE_COLUMNS).to_csv(
        QUARANTINE_FILE, index=False, encoding="utf-8-sig"
    )

    total_read = len(products_raw) + len(sales_raw) + len(paint_raw)
    total_valid = len(products_valid) + len(sales_valid) + len(paint_valid)
    total_rejected = len(quarantine)
    rejection_rate = (total_rejected / total_read * 100.0) if total_read else 0.0

    if source_errors or total_read == 0 or total_valid == 0 or rejection_rate > MAX_ALLOWED_REJECTION_RATE_PCT:
        overall_status = "FAILED"
        if rejection_rate > MAX_ALLOWED_REJECTION_RATE_PCT:
            source_errors.append(
                f"Rejection rate {rejection_rate:.2f}% exceeds maximum allowed {MAX_ALLOWED_REJECTION_RATE_PCT:.2f}%"
            )
    elif total_rejected > 0:
        overall_status = "SUCCESS_WITH_QUARANTINE"
    else:
        overall_status = "SUCCESS"

    # Write validated handover CSVs for Transformation stage
    if overall_status in {"SUCCESS", "SUCCESS_WITH_QUARANTINE"}:
        products_valid.to_csv(EXTRACTED_FILES["products"], index=False, encoding="utf-8-sig")
        sales_valid.to_csv(EXTRACTED_FILES["sales"], index=False, encoding="utf-8-sig")

        paint_to_save = paint_valid.copy()
        for col in paint_to_save.columns:
            paint_to_save[col] = paint_to_save[col].apply(
                lambda v: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
            )
        paint_to_save.to_csv(EXTRACTED_FILES["paint_analysis"], index=False, encoding="utf-8-sig")

    duration_sec = round(time.perf_counter() - start_clock, 3)
    metadata = {
        "run_id": overall_run_id,
        "batch_id": batch_id,
        "start_timestamp": start_ts,
        "end_timestamp": utc_timestamp(),
        "status": overall_status,
        "records_read": total_read,
        "records_extracted": total_valid,
        "records_rejected": total_rejected,
        "rejection_rate_pct": round(rejection_rate, 3),
        "quarantine_file": str(QUARANTINE_FILE),
        "extracted_files": {k: str(v) for k, v in EXTRACTED_FILES.items()},
        "errors": source_errors,
        "duration_seconds": duration_sec,
    }
    with open(EXTRACTION_METADATA_FILE, "w", encoding="utf-8") as fh:
        json.dump(metadata, fh, indent=2, ensure_ascii=False)

    # Emit consolidated Extraction & Quarantine Summary
    _emit("=" * 70)
    _emit(f"[{get_timestamp()}] EXTRACTION & QUARANTINE SUMMARY")
    _emit(f"  Run ID          : {overall_run_id}")
    _emit(f"  Batch ID        : {batch_id}")
    _emit(f"  Records         : read={total_read}, extracted={total_valid}, quarantined={total_rejected}")
    _emit(f"  Quarantine file : {QUARANTINE_FILE} ({total_rejected} records)")

    if rule_violations:
        rv_df = pd.DataFrame(rule_violations)
        q_summary = (
            rv_df.groupby(["source_dataset", "rule_id", "quarantine_reason"], dropna=False)
            .size()
            .reset_index(name="count")
        )
        for _, item in q_summary.iterrows():
            _emit(
                f"  Rejection breakdown | dataset={item['source_dataset']} | "
                f"rule={item['rule_id']} | count={int(item['count'])} | reason={item['quarantine_reason']}"
            )
        rule_totals = rv_df.groupby("rule_id").size().to_dict()
        rule_totals_str = ", ".join(f"{rule}={count}" for rule, count in sorted(rule_totals.items()))
        _emit(f"  Violated Rules Count: {rule_totals_str}")
    else:
        _emit("  Rejection breakdown: no records quarantined")

    _emit(f"  Rejection Rate  : {rejection_rate:.3f}%")
    _emit(f"  Extraction Status: {overall_status}")
    if source_errors:
        _emit(f"  Issue           : {' | '.join(source_errors)}")
    _emit(f"  Duration        : {duration_sec:.2f}s")
    _emit("=" * 70)

    return 0 if overall_status in {"SUCCESS", "SUCCESS_WITH_QUARANTINE"} else 1


if __name__ == "__main__":
    raise SystemExit(run_extraction())
