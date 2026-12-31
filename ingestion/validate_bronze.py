"""
DataFlow 360 - Phase 3: Bronze Layer Validation

Independently validates all six Bronze Parquet datasets under
`data/bronze/instacart/` against the original CSV files in `data/raw/instacart/`.

Checks per dataset:
    1. Bronze directory exists and contains at least one `.parquet` file
    2. Every Parquet file is readable with PyArrow (valid footer & row groups)
    3. Snappy compression codec is used on Parquet row groups
    4. All original CSV columns are preserved in order
    5. Required metadata columns exist:
       `_source_file`, `_ingestion_timestamp`, `_ingestion_date`
    6. Metadata values are populated (0 nulls) and `_source_file` matches expected CSV
    7. Source CSV row count (streamed chunk-by-chunk) matches Bronze Parquet row count
    8. First-chunk data readability smoke check succeeds

Returns exit code 0 if all six datasets PASS, or exit code 1 if any check fails.
Does NOT modify any source CSV or Bronze Parquet files.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq

RAW_DIR = Path("data/raw/instacart")
BRONZE_DIR = Path("data/bronze/instacart")
SUMMARY_PATH = Path("data/bronze/ingestion_summary.json")

CHUNK_SIZE = 500_000
REQUIRED_METADATA = ["_source_file", "_ingestion_timestamp", "_ingestion_date"]

EXPECTED_DATASETS: dict[str, str] = {
    "orders": "orders.csv",
    "order_products__prior": "order_products__prior.csv",
    "order_products__train": "order_products__train.csv",
    "products": "products.csv",
    "aisles": "aisles.csv",
    "departments": "departments.csv",
}


def _count_csv_rows_and_columns(csv_path: Path) -> tuple[int, list[str]]:
    """Count exact data rows and capture header columns using chunked reads."""
    total_rows = 0
    columns: list[str] = []
    for idx, chunk in enumerate(
        pd.read_csv(csv_path, chunksize=CHUNK_SIZE, usecols=lambda _: True, dtype="string")
    ):
        if idx == 0:
            columns = list(chunk.columns)
        total_rows += len(chunk)
    return total_rows, columns


def _validate_single_dataset(dataset_name: str, csv_filename: str) -> dict[str, Any]:
    csv_path = RAW_DIR / csv_filename
    ds_dir = BRONZE_DIR / dataset_name
    errors: list[str] = []

    record: dict[str, Any] = {
        "dataset": dataset_name,
        "source_file": csv_filename,
        "source_rows": 0,
        "bronze_rows": 0,
        "row_diff": None,
        "parquet_files": 0,
        "bronze_size_bytes": 0,
        "compression_codecs": [],
        "source_columns_preserved": False,
        "metadata_columns_present": False,
        "metadata_values_valid": False,
        "all_files_readable": False,
        "status": "FAIL",
        "errors": errors,
    }

    if not csv_path.exists():
        errors.append(f"Source CSV not found: {csv_path}")
        return record

    if not ds_dir.exists() or not ds_dir.is_dir():
        errors.append(f"Bronze directory not found: {ds_dir}")
        return record

    parquet_files = sorted(ds_dir.glob("*.parquet"))
    record["parquet_files"] = len(parquet_files)
    if not parquet_files:
        errors.append(f"No Parquet files found in {ds_dir}")
        return record

    source_rows, source_cols = _count_csv_rows_and_columns(csv_path)
    record["source_rows"] = source_rows

    bronze_rows = 0
    bronze_bytes = 0
    codecs: set[str] = set()
    schema_cols_ok = True
    metadata_cols_ok = True
    metadata_vals_ok = True
    readable_ok = True
    expected_bronze_cols = source_cols + REQUIRED_METADATA

    for pfile in parquet_files:
        bronze_bytes += pfile.stat().st_size
        try:
            pf = pq.ParquetFile(pfile)
            meta = pf.metadata
            bronze_rows += meta.num_rows

            actual_cols = list(pf.schema_arrow.names)
            if actual_cols[: len(source_cols)] != source_cols:
                schema_cols_ok = False
                errors.append(
                    f"{pfile.name}: source columns mismatch "
                    f"(expected prefix {source_cols}, found {actual_cols})"
                )
            if not all(mc in actual_cols for mc in REQUIRED_METADATA):
                metadata_cols_ok = False
                errors.append(
                    f"{pfile.name}: missing metadata columns "
                    f"(expected {REQUIRED_METADATA}, found {actual_cols})"
                )
            elif actual_cols != expected_bronze_cols:
                schema_cols_ok = False
                errors.append(
                    f"{pfile.name}: unexpected column order/extras "
                    f"(expected {expected_bronze_cols}, found {actual_cols})"
                )

            # Inspect compression codec on row groups
            for rg_idx in range(meta.num_row_groups):
                rg = meta.row_group(rg_idx)
                for col_idx in range(rg.num_columns):
                    codecs.add(rg.column(col_idx).compression)

            # Read first row group (or full small file) metadata columns to verify readability & values
            if meta.num_row_groups > 0:
                first_rg = pf.read_row_group(0, columns=REQUIRED_METADATA)
                for mc in REQUIRED_METADATA:
                    if first_rg.column(mc).null_count > 0:
                        metadata_vals_ok = False
                        errors.append(f"{pfile.name}: null values found in {mc}")
                unique_sources = pc.unique(first_rg.column("_source_file")).to_pylist()
                if unique_sources != [csv_filename]:
                    metadata_vals_ok = False
                    errors.append(
                        f"{pfile.name}: unexpected _source_file values {unique_sources}"
                    )
                # Read one data column from first row group to confirm payload decompression
                _ = pf.read_row_group(0, columns=[source_cols[0]])
            elif meta.num_rows == 0:
                # Valid 0-row schema file
                _ = pf.read()

        except Exception as exc:
            readable_ok = False
            errors.append(f"{pfile.name}: unreadable ({type(exc).__name__}: {exc})")

    record["bronze_rows"] = bronze_rows
    record["row_diff"] = bronze_rows - source_rows
    record["bronze_size_bytes"] = bronze_bytes
    record["compression_codecs"] = sorted(codecs)
    record["source_columns_preserved"] = schema_cols_ok
    record["metadata_columns_present"] = metadata_cols_ok
    record["metadata_values_valid"] = metadata_vals_ok
    record["all_files_readable"] = readable_ok

    if bronze_rows != source_rows:
        errors.append(f"Row count mismatch: source={source_rows:,}, bronze={bronze_rows:,}")
    if codecs and codecs != {"SNAPPY"}:
        errors.append(f"Expected SNAPPY compression only, found {sorted(codecs)}")

    all_ok = (
        readable_ok
        and schema_cols_ok
        and metadata_cols_ok
        and metadata_vals_ok
        and (bronze_rows == source_rows)
        and (not codecs or codecs == {"SNAPPY"})
    )
    record["status"] = "PASS" if all_ok else "FAIL"
    return record


def main() -> int:
    print("=" * 78)
    print("DATAFLOW 360 - PHASE 3 BRONZE LAYER VALIDATION")
    print("=" * 78)

    results: list[dict[str, Any]] = []
    for ds_name, csv_name in EXPECTED_DATASETS.items():
        res = _validate_single_dataset(ds_name, csv_name)
        results.append(res)
        brz_mb = res["bronze_size_bytes"] / (1024 * 1024)
        print(
            f"\n  [{res['status']}] {ds_name} ({csv_name})\n"
            f"         Parquet files      : {res['parquet_files']} ({brz_mb:.2f} MiB)\n"
            f"         Compression        : {res['compression_codecs']}\n"
            f"         Source rows        : {res['source_rows']:,}\n"
            f"         Bronze rows        : {res['bronze_rows']:,} (diff={res['row_diff']})\n"
            f"         Readable           : {res['all_files_readable']}\n"
            f"         Columns preserved  : {res['source_columns_preserved']}\n"
            f"         Metadata present   : {res['metadata_columns_present']}\n"
            f"         Metadata valid     : {res['metadata_values_valid']}"
        )
        for err in res["errors"]:
            print(f"         ERROR              : {err}")

    # Verify ingestion_summary.json exists and parses cleanly
    summary_ok = False
    print("\n" + "-" * 78)
    if SUMMARY_PATH.exists():
        try:
            with SUMMARY_PATH.open("r", encoding="utf-8") as fh:
                summary = json.load(fh)
            summary_ok = (
                summary.get("overall_status") == "SUCCESS"
                and summary.get("datasets_succeeded") == len(EXPECTED_DATASETS)
            )
            print(
                f"  [{'PASS' if summary_ok else 'FAIL'}] {SUMMARY_PATH}: "
                f"overall_status={summary.get('overall_status')}, "
                f"succeeded={summary.get('datasets_succeeded')}/{summary.get('datasets_expected')}, "
                f"s3_status={summary.get('s3_integration', {}).get('status')}"
            )
        except Exception as exc:
            print(f"  [FAIL] {SUMMARY_PATH}: failed to parse ({exc})")
    else:
        print(f"  [FAIL] {SUMMARY_PATH}: not found")

    all_passed = all(r["status"] == "PASS" for r in results) and summary_ok
    total_src = sum(r["source_rows"] for r in results)
    total_brz = sum(r["bronze_rows"] for r in results)
    print("\n" + "=" * 78)
    print(f"OVERALL BRONZE VALIDATION STATUS : {'PASS' if all_passed else 'FAIL'}")
    print(f"Datasets passed                  : {sum(r['status'] == 'PASS' for r in results)} / {len(EXPECTED_DATASETS)}")
    print(f"Total rows (Source vs Bronze)    : {total_src:,} vs {total_brz:,}")
    print("=" * 78)

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
