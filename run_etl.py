"""
Paintelligent ETL - Master Pipeline Runner (Prefect-Orchestrated)

Runs the full ETL pipeline in strict chronological order using Prefect tasks
and flows (with automatic fallback to direct execution if Prefect is absent):
    1. Stage 1: Extraction & Quarantine (`pipeline/extraction.py`)
       - Extracts CSVs + Supabase paint analysis data
       - Validates rows and quarantines failed records to `extraction/output/quarantine.csv`
       - If Extraction fails, halts immediately (Transformation & Load do NOT run)
    2. Stage 2: Data Transformation (`pipeline/transformation.py`)
       - Runs only if Stage 1 succeeded
       - Transforms validated extracted outputs into `transformation/output/`
       - If Transformation fails, halts immediately (Load does NOT run)
    3. Stage 3: Data Load (`pipeline/load.py`) — runs last
       - Runs only if Stages 1 and 2 succeeded
       - Loads transformed outputs into `load/paintelligent.db`
    4. Result Verification (`fetch_pipeline_results`)
       - Fetches reconciled metadata and live SQLite counts/totals from `load/paintelligent.db`

Whenever any stage fails, fetches and logs the FAILED / error details from
that stage's log file in `logs/etl_failures.log`.

Usage:
    python run_etl.py
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True
os.environ.setdefault("DISABLE_SQLALCHEMY_CEXT_RUNTIME", "1")

try:
    from prefect import flow, get_run_logger, task

    PREFECT_AVAILABLE = True
except ImportError:
    PREFECT_AVAILABLE = False

    def flow(*_args: Any, **_kwargs: Any):  # type: ignore[misc]
        def decorator(fn):
            return fn
        return decorator

    def task(*_args: Any, **_kwargs: Any):  # type: ignore[misc]
        def decorator(fn):
            return fn
        return decorator

    def get_run_logger():  # type: ignore[misc]
        return None


PROJECT_ROOT = Path(__file__).resolve().parent
LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

EXTRACTION_LOG = LOG_DIR / "extraction.log"
TRANSFORMATION_LOG = LOG_DIR / "transformation.log"
LOAD_LOG = LOG_DIR / "load.log"
FAILURE_LOG = LOG_DIR / "etl_failures.log"

EXTRACTION_SCRIPT = PROJECT_ROOT / "pipeline" / "extraction.py"
TRANSFORMATION_SCRIPT = PROJECT_ROOT / "pipeline" / "transformation.py"
LOAD_SCRIPT = PROJECT_ROOT / "pipeline" / "load.py"
DASHBOARD_SCRIPT = PROJECT_ROOT / "dashboard" / "build_dashboard.py"

EXTRACTION_METADATA = PROJECT_ROOT / "extraction" / "output" / "extraction_metadata.json"
HANDOVER_METADATA = PROJECT_ROOT / "transformation" / "output" / "handover_metadata.json"
LOAD_METADATA = PROJECT_ROOT / "load" / "load_metadata.json"
TARGET_DB = PROJECT_ROOT / "load" / "paintelligent.db"

FAILURE_LINE_PATTERNS = [
    re.compile(r"Extraction Status\s*:\s*FAILED", re.IGNORECASE),
    re.compile(r"Transformation Status\s*:\s*(FAILED|MANUAL_REVIEW)", re.IGNORECASE),
    re.compile(r"FINAL RESULT\s*:.*status=FAILED", re.IGNORECASE),
    re.compile(r"\|\s*ERROR\s*\|"),
    re.compile(r"Validation Results\s*:\s*FAIL\b", re.IGNORECASE),
    re.compile(r"PRE-LOAD CHECKS\s*\(FAIL\)", re.IGNORECASE),
    re.compile(r"POST-LOAD CHECKS\s*\(FAIL\)", re.IGNORECASE),
    re.compile(r"Error Details\s*:", re.IGNORECASE),
    re.compile(r"Issue\s*:", re.IGNORECASE),
    re.compile(r"Error Message or Error Code\s*:\s*(?!N/A\s*$)\S+", re.IGNORECASE),
    re.compile(r"Rejection breakdown\s*\|", re.IGNORECASE),
    re.compile(r"Quarantine file\s*:", re.IGNORECASE),
]


def now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def get_log_offsets(log_files: list[Path]) -> dict[Path, int]:
    """Record current byte size of each log file before a stage runs."""
    offsets: dict[Path, int] = {}
    for path in log_files:
        offsets[path] = path.stat().st_size if path.exists() else 0
    return offsets


def read_new_or_latest_log_text(log_path: Path, prev_offset: int) -> str:
    """
    Read only the text appended during this run. If the log was rewritten
    (e.g., deduplicated by load.py), return the entire current log text.
    """
    if not log_path.exists():
        return ""
    raw = log_path.read_bytes()
    chunk = raw[prev_offset:] if len(raw) >= prev_offset else raw
    return chunk.decode("utf-8", errors="replace")


def extract_failed_lines(log_text: str) -> list[str]:
    """Extract lines indicating failures, rejections, or errors from log text."""
    failed: list[str] = []
    for line in log_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if any(pattern.search(stripped) for pattern in FAILURE_LINE_PATTERNS):
            failed.append(stripped)
    return failed


def fetch_failures_from_logs(
    log_files: list[Path],
    offsets: dict[Path, int],
) -> dict[Path, list[str]]:
    """Inspect the given log files for any failure/error entries produced in this run."""
    findings: dict[Path, list[str]] = {}
    for log_path in log_files:
        new_text = read_new_or_latest_log_text(log_path, offsets.get(log_path, 0))
        failed_lines = extract_failed_lines(new_text)
        if failed_lines:
            findings[log_path] = failed_lines
    return findings


def write_log_failures(stage_name: str, findings: dict[Path, list[str]]) -> None:
    """Write fetched failure details directly to logs/etl_failures.log."""
    divider = "!" * 78
    output_lines = [
        "",
        divider,
        f"[{now_str()}] FAILED DETAILS FETCHED FROM LOGS ({stage_name})",
        divider,
    ]

    if not findings:
        output_lines.append(
            "  No specific FAILED lines were found in the stage log files."
        )
    else:
        for log_path, lines in findings.items():
            output_lines.append(f"\n  Log file: {log_path}")
            for line in lines:
                output_lines.append(f"    -> {line}")

    output_lines.append(f"\n{divider}\n")

    with open(FAILURE_LOG, "a", encoding="utf-8") as fh:
        fh.write("\n".join(output_lines))


def run_stage(
    stage_name: str,
    script_path: Path,
    log_files: list[Path],
    extra_env: dict[str, str] | None = None,
) -> tuple[int, dict[Path, list[str]]]:
    if not script_path.exists():
        print(f"[{now_str()}] ERROR: Script not found: {script_path}", file=sys.stderr)
        return 1, {}

    offsets = get_log_offsets(log_files)

    divider = "=" * 78
    print(f"\n{divider}")
    print(f"[{now_str()}] STARTING {stage_name}")
    print(f"Script: {script_path}")
    print(divider, flush=True)

    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)

    start_time = time.perf_counter()
    result = subprocess.run(
        [sys.executable, str(script_path)],
        cwd=str(PROJECT_ROOT),
        env=env,
    )
    elapsed = time.perf_counter() - start_time

    findings = fetch_failures_from_logs(log_files, offsets)

    has_critical_log_failure = any(
        any(
            re.search(
                r"(Extraction Status\s*:\s*FAILED|Transformation Status\s*:\s*(FAILED|MANUAL_REVIEW)|status=FAILED)",
                line,
                re.IGNORECASE,
            )
            for line in lines
        )
        for lines in findings.values()
    )

    failed = result.returncode != 0 or has_critical_log_failure
    status = "SUCCESS" if not failed else f"FAILED (exit code {result.returncode})"
    print(f"\n[{now_str()}] FINISHED {stage_name}: {status} ({elapsed:.2f}s)", flush=True)

    return (1 if failed and result.returncode == 0 else result.returncode), findings


def _load_json_safe(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


@task(name="Stage 1: Extraction & Quarantine", retries=0)
def extract_stage() -> dict[str, Any]:
    exit_code, findings = run_stage(
        "Stage 1: Extraction and Quarantine",
        EXTRACTION_SCRIPT,
        [EXTRACTION_LOG],
    )
    if exit_code != 0:
        write_log_failures("Stage 1: Extraction and Quarantine", findings)
        raise RuntimeError(f"Stage 1 Extraction failed with exit code {exit_code}")
    return _load_json_safe(EXTRACTION_METADATA)


@task(name="Stage 2: Data Transformation", retries=0)
def transform_stage(_extraction_result: dict[str, Any]) -> dict[str, Any]:
    exit_code, findings = run_stage(
        "Stage 2: Data Transformation",
        TRANSFORMATION_SCRIPT,
        [TRANSFORMATION_LOG],
    )
    if exit_code != 0:
        write_log_failures("Stage 2: Data Transformation", findings)
        raise RuntimeError(f"Stage 2 Transformation failed with exit code {exit_code}")
    return _load_json_safe(HANDOVER_METADATA)


@task(name="Stage 3: Data Load", retries=0)
def load_stage(_transformation_result: dict[str, Any]) -> dict[str, Any]:
    exit_code, findings = run_stage(
        "Stage 3: Data Load (into paintelligent.db)",
        LOAD_SCRIPT,
        [LOAD_LOG],
        extra_env={"PAINTELLIGENT_SKIP_DASHBOARD": "1"},
    )
    if exit_code != 0:
        write_log_failures("Stage 3: Data Load", findings)
        raise RuntimeError(f"Stage 3 Data Load failed with exit code {exit_code}")
    return _load_json_safe(LOAD_METADATA)


@task(name="Stage 4: Publish & Open Prefect BI Dashboard", retries=0)
def dashboard_stage(_load_result: dict[str, Any]) -> dict[str, Any]:
    """Publish pure Prefect Artifacts from paintelligent.db and open Prefect UI."""
    if not DASHBOARD_SCRIPT.exists():
        return {"dashboard_published": False, "reason": "dashboard/build_dashboard.py not found"}
    from dashboard.build_dashboard import run_dashboard_builder

    return run_dashboard_builder(auto_open=True)


@task(name="Fetch & Verify Pipeline Results", retries=0)
def fetch_pipeline_results(
    extraction_meta: dict[str, Any],
    transform_meta: dict[str, Any],
    load_meta: dict[str, Any],
) -> dict[str, Any]:
    """Fetch reconciled counts and financial totals directly from paintelligent.db."""
    db_summary: dict[str, Any] = {}
    if TARGET_DB.exists():
        conn = sqlite3.connect(TARGET_DB)
        try:
            db_summary["product_table_rows"] = conn.execute(
                "SELECT COUNT(*) FROM product_table"
            ).fetchone()[0]
            db_summary["sales_table_rows"] = conn.execute(
                "SELECT COUNT(*) FROM sales_table"
            ).fetchone()[0]
            db_summary["paint_analysis_table_rows"] = conn.execute(
                "SELECT COUNT(*) FROM paint_analysis_table"
            ).fetchone()[0]
            db_summary["orphan_sales_rows"] = conn.execute(
                "SELECT COUNT(*) FROM sales_table s "
                "LEFT JOIN product_table p ON s.product_key = p.product_key "
                "WHERE p.product_key IS NULL"
            ).fetchone()[0]
            total_sales, total_qty = conn.execute(
                "SELECT ROUND(COALESCE(SUM(unit_sold), 0), 2), COALESCE(SUM(quantity), 0) "
                "FROM sales_table"
            ).fetchone()
            db_summary["total_sales_php"] = float(total_sales)
            db_summary["total_quantity"] = int(total_qty)
            db_summary["load_log_entries"] = conn.execute(
                "SELECT COUNT(*) FROM load_log"
            ).fetchone()[0]
        finally:
            conn.close()

    results = {
        "orchestrator": "prefect" if PREFECT_AVAILABLE else "direct",
        "extraction_run_id": extraction_meta.get("run_id"),
        "transformation_run_id": transform_meta.get("run_id"),
        "load_run_id": load_meta.get("run_id"),
        "batch_id": load_meta.get("batch_id"),
        "batch_window": load_meta.get("batch_window"),
        "acceptance_decision": load_meta.get("acceptance_decision"),
        "status": load_meta.get("status"),
        "database_verification": db_summary,
    }
    return results


@flow(name="paintelligent-etl-pipeline", log_prints=True)
def paintelligent_etl_flow() -> dict[str, Any]:
    pipeline_start = time.perf_counter()
    print("=" * 78)
    print(
        f"[{now_str()}] PAINTELLIGENT ETL PIPELINE STARTED "
        f"(orchestrator={'Prefect' if PREFECT_AVAILABLE else 'Direct'})"
    )
    print("=" * 78, flush=True)

    ext_result = extract_stage()
    tr_result = transform_stage(ext_result)
    ld_result = load_stage(tr_result)
    summary = fetch_pipeline_results(ext_result, tr_result, ld_result)
    dash_result = dashboard_stage(ld_result)
    summary["dashboard"] = {
        "url": dash_result.get("dashboard_url"),
        "artifacts": dash_result.get("published_artifacts", []),
        "browser_opened": dash_result.get("browser_opened"),
    }

    total_elapsed = time.perf_counter() - pipeline_start
    print("\n" + "=" * 78)
    print(
        f"[{now_str()}] PAINTELLIGENT ETL PIPELINE COMPLETED SUCCESSFULLY "
        f"— Verified in load/paintelligent.db ({total_elapsed:.2f}s)"
    )
    print(json.dumps(summary, indent=2))
    print("=" * 78)
    return summary


def _run_direct() -> dict[str, Any]:
    """Execute the same ETL stages directly when Prefect's local server cannot start."""
    pipeline_start = time.perf_counter()
    print("=" * 78)
    print(f"[{now_str()}] PAINTELLIGENT ETL PIPELINE STARTED (orchestrator=Direct Fallback)")
    print("=" * 78, flush=True)

    ext_fn = getattr(extract_stage, "fn", extract_stage)
    tr_fn = getattr(transform_stage, "fn", transform_stage)
    ld_fn = getattr(load_stage, "fn", load_stage)
    fetch_fn = getattr(fetch_pipeline_results, "fn", fetch_pipeline_results)
    dash_fn = getattr(dashboard_stage, "fn", dashboard_stage)

    ext_result = ext_fn()
    tr_result = tr_fn(ext_result)
    ld_result = ld_fn(tr_result)
    summary = fetch_fn(ext_result, tr_result, ld_result)
    dash_result = dash_fn(ld_result)
    summary["dashboard"] = {
        "url": dash_result.get("dashboard_url"),
        "artifacts": dash_result.get("published_artifacts", []),
        "browser_opened": dash_result.get("browser_opened"),
    }
    summary["orchestrator"] = "direct_fallback"

    total_elapsed = time.perf_counter() - pipeline_start
    print("\n" + "=" * 78)
    print(
        f"[{now_str()}] PAINTELLIGENT ETL PIPELINE COMPLETED SUCCESSFULLY "
        f"— Verified in load/paintelligent.db ({total_elapsed:.2f}s)"
    )
    print(json.dumps(summary, indent=2))
    print("=" * 78)
    return summary


def run_pipeline() -> int:
    try:
        paintelligent_etl_flow()
        return 0
    except ImportError as exc:
        print(
            f"[{now_str()}] NOTICE: Prefect runtime unavailable ({exc}); "
            "falling back to direct task execution.",
            file=sys.stderr,
        )
        try:
            _run_direct()
            return 0
        except Exception as fallback_exc:
            print(f"[{now_str()}] PIPELINE HALTED: {fallback_exc}", file=sys.stderr)
            return 1
    except Exception as exc:
        print(f"[{now_str()}] PIPELINE HALTED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(run_pipeline())
