"""
Paintelligent ETL - Master Pipeline Runner

Runs the full ETL pipeline in strict chronological order:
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

Whenever any stage fails, fetches and prints the FAILED / error details from
that stage's log file in `logs/`.

Usage:
    py run_etl.py
"""

from __future__ import annotations

import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

sys.dont_write_bytecode = True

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
    """Write fetched failure details directly to logs/etl_failures.log (not terminal)."""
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

    start_time = time.perf_counter()
    result = subprocess.run(
        [sys.executable, str(script_path)],
        cwd=str(PROJECT_ROOT),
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


def run_pipeline() -> int:
    pipeline_start = time.perf_counter()
    print("=" * 78)
    print(f"[{now_str()}] PAINTELLIGENT ETL PIPELINE STARTED")
    print("=" * 78, flush=True)

    # 1. Stage 1: Extraction & Quarantine
    exit_code, findings = run_stage(
        "Stage 1: Extraction and Quarantine",
        EXTRACTION_SCRIPT,
        [EXTRACTION_LOG],
    )
    if exit_code != 0:
        write_log_failures("Stage 1: Extraction and Quarantine", findings)
        return exit_code

    # 2. Stage 2: Transformation (only runs if Extraction succeeded)
    exit_code, findings = run_stage(
        "Stage 2: Data Transformation",
        TRANSFORMATION_SCRIPT,
        [TRANSFORMATION_LOG],
    )
    if exit_code != 0:
        write_log_failures("Stage 2: Data Transformation", findings)
        return exit_code

    # 3. Stage 3: Load (runs last, only if Extraction and Transformation succeeded)
    exit_code, findings = run_stage(
        "Stage 3: Data Load (into paintelligent.db)",
        LOAD_SCRIPT,
        [LOAD_LOG],
    )
    if exit_code != 0:
        write_log_failures("Stage 3: Data Load", findings)
        return exit_code

    total_elapsed = time.perf_counter() - pipeline_start
    print("\n" + "=" * 78)
    print(
        f"[{now_str()}] PAINTELLIGENT ETL PIPELINE COMPLETED SUCCESSFULLY "
        f"— Transformed data loaded into load/paintelligent.db ({total_elapsed:.2f}s)"
    )
    print("=" * 78)
    return 0


if __name__ == "__main__":
    raise SystemExit(run_pipeline())
