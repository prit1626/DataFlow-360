"""
DataFlow 360 - Phase 3: Data Ingestion and Bronze Layer

Converts the six canonical Instacart CSV datasets from `data/raw/instacart/`
into Snappy-compressed Apache Parquet datasets under `data/bronze/instacart/`.

Engine selection:
    PySpark 4.3.0 is installed in `.venv`, but local Windows execution fails
    without `HADOOP_HOME` / `winutils.exe` (`FileNotFoundException: HADOOP_HOME
    and hadoop.home.dir are unset`). Therefore, this pipeline uses memory-
    efficient chunked Python with Pandas + PyArrow ParquetWriter for reliable,
    low-memory, deterministic local execution.

Features:
    - Chunked streaming CSV reads (handles 32.4M+ row files cleanly)
    - Explicit canonical PyArrow schemas (prevents cross-chunk dtype drift)
    - Spark/Snowflake-friendly Parquet types (standard UTF-8 string, UTC us
      timestamp, date32)
    - Metadata columns appended to every row:
        * _source_file
        * _ingestion_timestamp (UTC)
        * _ingestion_date (UTC)
    - Snappy compression
    - Balanced part-file rotation for large datasets
    - Atomic staging & directory swap (safe reruns, never appends duplicates,
      never destroys previously valid Bronze outputs on failure)
    - Writes execution statistics to `data/bronze/ingestion_summary.json`
    - Optional AWS S3 upload via boto3 using standard environment/IAM
      credentials (disabled/pending unless bucket & credentials are provided)

Does NOT modify any original CSV files.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

RAW_DIR = Path("data/raw/instacart")
BRONZE_BASE_DIR = Path("data/bronze")
BRONZE_INSTACART_DIR = BRONZE_BASE_DIR / "instacart"
STAGING_ROOT = BRONZE_BASE_DIR / ".staging"
SUMMARY_PATH = BRONZE_BASE_DIR / "ingestion_summary.json"

CHUNK_SIZE = 500_000
ROWS_PER_PART_FILE = 10_000_000
PARQUET_COMPRESSION = "snappy"
METADATA_COLUMNS = ["_source_file", "_ingestion_timestamp", "_ingestion_date"]


@dataclass(frozen=True)
class DatasetSpec:
    name: str
    filename: str
    pandas_dtypes: dict[str, str]
    arrow_schema: pa.Schema


DATASETS: list[DatasetSpec] = [
    DatasetSpec(
        name="orders",
        filename="orders.csv",
        pandas_dtypes={
            "order_id": "Int64",
            "user_id": "Int64",
            "eval_set": "string",
            "order_number": "Int64",
            "order_dow": "Int64",
            "order_hour_of_day": "Int64",
            "days_since_prior_order": "float64",
        },
        arrow_schema=pa.schema(
            [
                ("order_id", pa.int64()),
                ("user_id", pa.int64()),
                ("eval_set", pa.string()),
                ("order_number", pa.int64()),
                ("order_dow", pa.int64()),
                ("order_hour_of_day", pa.int64()),
                ("days_since_prior_order", pa.float64()),
            ]
        ),
    ),
    DatasetSpec(
        name="order_products__prior",
        filename="order_products__prior.csv",
        pandas_dtypes={
            "order_id": "Int64",
            "product_id": "Int64",
            "add_to_cart_order": "Int64",
            "reordered": "Int64",
        },
        arrow_schema=pa.schema(
            [
                ("order_id", pa.int64()),
                ("product_id", pa.int64()),
                ("add_to_cart_order", pa.int64()),
                ("reordered", pa.int64()),
            ]
        ),
    ),
    DatasetSpec(
        name="order_products__train",
        filename="order_products__train.csv",
        pandas_dtypes={
            "order_id": "Int64",
            "product_id": "Int64",
            "add_to_cart_order": "Int64",
            "reordered": "Int64",
        },
        arrow_schema=pa.schema(
            [
                ("order_id", pa.int64()),
                ("product_id", pa.int64()),
                ("add_to_cart_order", pa.int64()),
                ("reordered", pa.int64()),
            ]
        ),
    ),
    DatasetSpec(
        name="products",
        filename="products.csv",
        pandas_dtypes={
            "product_id": "Int64",
            "product_name": "string",
            "aisle_id": "Int64",
            "department_id": "Int64",
        },
        arrow_schema=pa.schema(
            [
                ("product_id", pa.int64()),
                ("product_name", pa.string()),
                ("aisle_id", pa.int64()),
                ("department_id", pa.int64()),
            ]
        ),
    ),
    DatasetSpec(
        name="aisles",
        filename="aisles.csv",
        pandas_dtypes={
            "aisle_id": "Int64",
            "aisle": "string",
        },
        arrow_schema=pa.schema(
            [
                ("aisle_id", pa.int64()),
                ("aisle", pa.string()),
            ]
        ),
    ),
    DatasetSpec(
        name="departments",
        filename="departments.csv",
        pandas_dtypes={
            "department_id": "Int64",
            "department": "string",
        },
        arrow_schema=pa.schema(
            [
                ("department_id", pa.int64()),
                ("department", pa.string()),
            ]
        ),
    ),
]


def _build_bronze_schema(source_schema: pa.Schema) -> pa.Schema:
    meta_fields = [
        pa.field("_source_file", pa.string()),
        pa.field("_ingestion_timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("_ingestion_date", pa.date32()),
    ]
    return pa.schema(list(source_schema) + meta_fields)


def _chunk_to_arrow_table(
    chunk: pd.DataFrame,
    spec: DatasetSpec,
    bronze_schema: pa.Schema,
    ingestion_ts_utc: datetime,
) -> pa.Table:
    """Convert a pandas CSV chunk to an Arrow table with exact Bronze schema + metadata."""
    expected_cols = [field.name for field in spec.arrow_schema]
    actual_cols = list(chunk.columns)
    if actual_cols != expected_cols:
        raise ValueError(
            f"Schema mismatch in {spec.filename}: expected columns {expected_cols}, "
            f"found {actual_cols}"
        )

    arrays: list[pa.Array] = []
    for field in spec.arrow_schema:
        col_series = chunk[field.name]
        arr = pa.array(col_series, type=field.type, from_pandas=True)
        arrays.append(arr)

    n_rows = len(chunk)
    arrays.append(pa.repeat(pa.scalar(spec.filename, type=pa.string()), n_rows))
    arrays.append(
        pa.repeat(
            pa.scalar(ingestion_ts_utc, type=pa.timestamp("us", tz="UTC")),
            n_rows,
        )
    )
    arrays.append(
        pa.repeat(
            pa.scalar(ingestion_ts_utc.date(), type=pa.date32()),
            n_rows,
        )
    )
    return pa.Table.from_arrays(arrays, schema=bronze_schema)


def _count_parquet_dir(parquet_dir: Path) -> tuple[int, int, int]:
    """Return (row_count, file_count, total_bytes) from Parquet metadata."""
    files = sorted(parquet_dir.glob("*.parquet"))
    total_rows = 0
    total_bytes = 0
    for fpath in files:
        total_bytes += fpath.stat().st_size
        pf = pq.ParquetFile(fpath)
        total_rows += pf.metadata.num_rows
    return total_rows, len(files), total_bytes


def _atomic_replace_directory(staged_dir: Path, target_dir: Path, run_id: str) -> None:
    """Atomically swap staged_dir into target_dir without losing prior valid outputs."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    backup_dir: Path | None = None

    if target_dir.exists():
        backup_dir = STAGING_ROOT / f"{target_dir.name}_backup_{run_id}"
        target_dir.rename(backup_dir)

    try:
        staged_dir.rename(target_dir)
    except Exception:
        # Restore previously valid output directory if the swap fails
        if backup_dir is not None and backup_dir.exists() and not target_dir.exists():
            backup_dir.rename(target_dir)
        raise
    else:
        if backup_dir is not None and backup_dir.exists():
            shutil.rmtree(backup_dir, ignore_errors=True)


def ingest_dataset(
    spec: DatasetSpec,
    raw_dir: Path,
    bronze_root: Path,
    chunk_size: int,
    rows_per_part: int,
    run_id: str,
) -> dict[str, Any]:
    """Ingest a single CSV file into a Snappy-compressed Bronze Parquet directory."""
    source_path = raw_dir / spec.filename
    target_dir = bronze_root / spec.name
    staged_dir = STAGING_ROOT / f"{spec.name}_{run_id}"
    ingestion_ts_utc = datetime.now(timezone.utc).replace(microsecond=0)
    ingestion_ts_iso = ingestion_ts_utc.isoformat()
    start_time = time.perf_counter()

    result: dict[str, Any] = {
        "dataset_name": spec.name,
        "source_file": spec.filename,
        "source_path": str(source_path).replace("\\", "/"),
        "bronze_path": str(target_dir).replace("\\", "/"),
        "compression": PARQUET_COMPRESSION,
        "metadata_columns": METADATA_COLUMNS,
        "source_file_size_bytes": None,
        "bronze_size_bytes": 0,
        "compression_ratio": None,
        "source_row_count": 0,
        "bronze_row_count": 0,
        "parquet_file_count": 0,
        "source_columns": [f.name for f in spec.arrow_schema],
        "bronze_columns": [f.name for f in spec.arrow_schema] + METADATA_COLUMNS,
        "ingestion_timestamp": ingestion_ts_iso,
        "ingestion_date": ingestion_ts_utc.date().isoformat(),
        "processing_duration_seconds": 0.0,
        "status": "FAILED",
        "error": None,
    }

    if not source_path.exists():
        result["error"] = f"Source file not found: {source_path}"
        return result

    result["source_file_size_bytes"] = source_path.stat().st_size
    bronze_schema = _build_bronze_schema(spec.arrow_schema)

    if staged_dir.exists():
        shutil.rmtree(staged_dir)
    staged_dir.mkdir(parents=True, exist_ok=True)

    writer: pq.ParquetWriter | None = None
    part_index = 0
    rows_in_current_part = 0
    source_rows = 0

    try:
        reader = pd.read_csv(
            source_path,
            dtype=spec.pandas_dtypes,
            chunksize=chunk_size,
            keep_default_na=True,
        )

        for chunk in reader:
            if chunk.empty:
                continue

            table = _chunk_to_arrow_table(chunk, spec, bronze_schema, ingestion_ts_utc)
            n_rows = table.num_rows
            source_rows += n_rows

            if writer is None or rows_in_current_part >= rows_per_part:
                if writer is not None:
                    writer.close()
                    part_index += 1
                    rows_in_current_part = 0

                part_path = staged_dir / f"part-{part_index:05d}.snappy.parquet"
                writer = pq.ParquetWriter(
                    part_path,
                    schema=bronze_schema,
                    compression=PARQUET_COMPRESSION,
                    use_dictionary=True,
                    write_statistics=True,
                )

            writer.write_table(table)
            rows_in_current_part += n_rows

        if writer is not None:
            writer.close()
            writer = None
        else:
            # Handle valid empty CSV (header only): write a 0-row Parquet with schema
            empty_table = bronze_schema.empty_table()
            part_path = staged_dir / "part-00000.snappy.parquet"
            pq.write_table(empty_table, part_path, compression=PARQUET_COMPRESSION)

        # Verify staged Parquet outputs BEFORE swapping into live Bronze directory
        bronze_rows, part_count, bronze_bytes = _count_parquet_dir(staged_dir)
        if bronze_rows != source_rows:
            raise RuntimeError(
                f"Row count mismatch while staging {spec.name}: "
                f"source={source_rows:,}, staged_bronze={bronze_rows:,}"
            )

        _atomic_replace_directory(staged_dir, target_dir, run_id)

        duration = round(time.perf_counter() - start_time, 3)
        src_bytes = result["source_file_size_bytes"] or 0
        ratio = round(src_bytes / bronze_bytes, 2) if bronze_bytes > 0 else None

        result.update(
            {
                "source_row_count": source_rows,
                "bronze_row_count": bronze_rows,
                "parquet_file_count": part_count,
                "bronze_size_bytes": bronze_bytes,
                "compression_ratio": ratio,
                "processing_duration_seconds": duration,
                "status": "SUCCESS",
            }
        )
        return result

    except Exception as exc:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        if staged_dir.exists():
            shutil.rmtree(staged_dir, ignore_errors=True)
        result["source_row_count"] = source_rows
        result["processing_duration_seconds"] = round(time.perf_counter() - start_time, 3)
        result["error"] = f"{type(exc).__name__}: {exc}"
        return result


def _cleanup_staging_root() -> None:
    if STAGING_ROOT.exists():
        try:
            # Remove only if empty (preserve unexpected backups for inspection)
            next(STAGING_ROOT.iterdir())
        except StopIteration:
            STAGING_ROOT.rmdir()


def attempt_s3_upload(
    summary: dict[str, Any],
    bucket: str | None,
    prefix: str,
    region: str | None,
    upload_requested: bool,
) -> dict[str, Any]:
    """Optional AWS S3 upload for validated Bronze Parquet outputs using boto3.

    Never hardcodes credentials; relies strictly on standard boto3 credential chain
    (environment variables, IAM role, AWS SSO/config).
    """
    resolved_bucket = bucket or os.environ.get("DATAFLOW_S3_BUCKET") or os.environ.get("AWS_S3_BUCKET")
    resolved_region = region or os.environ.get("AWS_DEFAULT_REGION") or os.environ.get("AWS_REGION")
    clean_prefix = prefix.strip("/")

    if not upload_requested and not resolved_bucket:
        return {
            "status": "PENDING",
            "bucket": None,
            "prefix": clean_prefix,
            "region": resolved_region,
            "uploaded_files": 0,
            "reason": (
                "No approved S3 bucket configured (DATAFLOW_S3_BUCKET / --s3-bucket unset) "
                "and --upload-s3 not requested. Local Bronze ingestion is fully functional."
            ),
        }

    if not resolved_bucket:
        return {
            "status": "PENDING",
            "bucket": None,
            "prefix": clean_prefix,
            "region": resolved_region,
            "uploaded_files": 0,
            "reason": "Upload requested but no S3 bucket name provided.",
        }

    if summary.get("overall_status") != "SUCCESS":
        return {
            "status": "SKIPPED",
            "bucket": resolved_bucket,
            "prefix": clean_prefix,
            "region": resolved_region,
            "uploaded_files": 0,
            "reason": "Skipped S3 upload because local Bronze ingestion did not fully succeed.",
        }

    try:
        import boto3
        from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
    except ImportError:
        return {
            "status": "PENDING",
            "bucket": resolved_bucket,
            "prefix": clean_prefix,
            "region": resolved_region,
            "uploaded_files": 0,
            "reason": "boto3 is not installed in the active environment.",
        }

    try:
        session_kwargs: dict[str, Any] = {}
        if resolved_region:
            session_kwargs["region_name"] = resolved_region
        session = boto3.session.Session(**session_kwargs)
        creds = session.get_credentials()
        if creds is None:
            return {
                "status": "PENDING",
                "bucket": resolved_bucket,
                "prefix": clean_prefix,
                "region": resolved_region,
                "uploaded_files": 0,
                "reason": "No AWS credentials detected in environment or default credential chain.",
            }

        s3 = session.client("s3")
        s3.head_bucket(Bucket=resolved_bucket)

        uploaded_files = 0
        for ds in summary["datasets"]:
            ds_dir = Path(ds["bronze_path"])
            for pfile in sorted(ds_dir.glob("*.parquet")):
                key = f"{clean_prefix}/{ds['dataset_name']}/{pfile.name}"
                s3.upload_file(str(pfile), resolved_bucket, key)
                uploaded_files += 1

        if SUMMARY_PATH.exists():
            summary_key = f"{clean_prefix}/_metadata/{SUMMARY_PATH.name}"
            s3.upload_file(str(SUMMARY_PATH), resolved_bucket, summary_key)
            uploaded_files += 1

        return {
            "status": "SUCCESS",
            "bucket": resolved_bucket,
            "prefix": clean_prefix,
            "region": resolved_region,
            "uploaded_files": uploaded_files,
            "reason": None,
        }

    except (NoCredentialsError, ClientError, BotoCoreError) as exc:
        return {
            "status": "FAILED",
            "bucket": resolved_bucket,
            "prefix": clean_prefix,
            "region": resolved_region,
            "uploaded_files": 0,
            "reason": f"{type(exc).__name__}: {exc}",
        }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="DataFlow 360 Phase 3 - Raw CSV to Bronze Parquet Ingestion"
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=RAW_DIR,
        help="Path to raw Instacart CSV directory (default: data/raw/instacart)",
    )
    parser.add_argument(
        "--bronze-dir",
        type=Path,
        default=BRONZE_INSTACART_DIR,
        help="Path to Bronze Instacart output directory (default: data/bronze/instacart)",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=CHUNK_SIZE,
        help="CSV rows per chunk (default: 500000)",
    )
    parser.add_argument(
        "--rows-per-part",
        type=int,
        default=ROWS_PER_PART_FILE,
        help="Approximate max rows per Parquet part file (default: 10000000)",
    )
    parser.add_argument(
        "--upload-s3",
        action="store_true",
        help="Upload validated local Bronze outputs to S3 using boto3",
    )
    parser.add_argument(
        "--s3-bucket",
        type=str,
        default=None,
        help="Approved private S3 bucket name (or set DATAFLOW_S3_BUCKET env var)",
    )
    parser.add_argument(
        "--s3-prefix",
        type=str,
        default="bronze/instacart",
        help="S3 key prefix for Bronze data (default: bronze/instacart)",
    )
    parser.add_argument(
        "--aws-region",
        type=str,
        default=None,
        help="AWS region name (or set AWS_DEFAULT_REGION env var)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    run_id = uuid.uuid4().hex[:10]
    run_started_utc = datetime.now(timezone.utc).replace(microsecond=0)
    total_start = time.perf_counter()

    print("=" * 78)
    print("DATAFLOW 360 - PHASE 3 BRONZE LAYER INGESTION")
    print("=" * 78)
    print(f"Run ID          : {run_id}")
    print(f"Engine          : Python + Pandas {pd.__version__} + PyArrow {pa.__version__}")
    print(f"Source dir      : {args.raw_dir}")
    print(f"Bronze dir      : {args.bronze_dir}")
    print(f"Compression     : {PARQUET_COMPRESSION}")
    print(f"Chunk size      : {args.chunk_size:,}")
    print(f"Rows per part   : {args.rows_per_part:,}")
    print("=" * 78)

    if not args.raw_dir.exists():
        print(f"ERROR: Source directory does not exist: {args.raw_dir}")
        return 1

    args.bronze_dir.mkdir(parents=True, exist_ok=True)

    dataset_results: list[dict[str, Any]] = []
    for spec in DATASETS:
        print(f"\nIngesting: {spec.filename} -> {args.bronze_dir / spec.name}")
        ds_result = ingest_dataset(
            spec=spec,
            raw_dir=args.raw_dir,
            bronze_root=args.bronze_dir,
            chunk_size=args.chunk_size,
            rows_per_part=args.rows_per_part,
            run_id=run_id,
        )
        dataset_results.append(ds_result)

        if ds_result["status"] == "SUCCESS":
            src_mb = (ds_result["source_file_size_bytes"] or 0) / (1024 * 1024)
            brz_mb = ds_result["bronze_size_bytes"] / (1024 * 1024)
            print(
                f"  [SUCCESS] rows={ds_result['bronze_row_count']:,} | "
                f"parts={ds_result['parquet_file_count']} | "
                f"csv={src_mb:.2f} MiB -> parquet={brz_mb:.2f} MiB "
                f"({ds_result['compression_ratio']}x) | "
                f"time={ds_result['processing_duration_seconds']:.2f}s"
            )
        else:
            print(f"  [FAILED]  {ds_result['error']}")

    _cleanup_staging_root()

    total_duration = round(time.perf_counter() - total_start, 3)
    succeeded = sum(1 for r in dataset_results if r["status"] == "SUCCESS")
    failed = len(dataset_results) - succeeded
    overall_status = "SUCCESS" if failed == 0 else "FAILED"

    total_src_bytes = sum(r["source_file_size_bytes"] or 0 for r in dataset_results)
    total_brz_bytes = sum(r["bronze_size_bytes"] for r in dataset_results)
    total_src_rows = sum(r["source_row_count"] for r in dataset_results)
    total_brz_rows = sum(r["bronze_row_count"] for r in dataset_results)
    total_parquet_files = sum(r["parquet_file_count"] for r in dataset_results)

    summary: dict[str, Any] = {
        "pipeline": "DataFlow 360 - Phase 3 Bronze Layer Ingestion",
        "run_id": run_id,
        "engine": f"Python {sys.version.split()[0]} + Pandas {pd.__version__} + PyArrow {pa.__version__}",
        "engine_selection_note": (
            "PySpark 4.3.0 is installed, but Windows local execution failed without "
            "HADOOP_HOME/winutils.exe. Used chunked Pandas + PyArrow ParquetWriter."
        ),
        "compression": PARQUET_COMPRESSION,
        "chunk_size": args.chunk_size,
        "rows_per_part": args.rows_per_part,
        "run_timestamp_utc": run_started_utc.isoformat(),
        "total_duration_seconds": total_duration,
        "datasets_expected": len(DATASETS),
        "datasets_succeeded": succeeded,
        "datasets_failed": failed,
        "total_source_rows": total_src_rows,
        "total_bronze_rows": total_brz_rows,
        "total_source_size_bytes": total_src_bytes,
        "total_bronze_size_bytes": total_brz_bytes,
        "overall_compression_ratio": (
            round(total_src_bytes / total_brz_bytes, 2) if total_brz_bytes > 0 else None
        ),
        "total_parquet_files": total_parquet_files,
        "overall_status": overall_status,
        "datasets": dataset_results,
    }

    # Write initial summary JSON before S3 upload so _metadata/ingestion_summary.json matches this run
    SUMMARY_PATH.parent.mkdir(parents=True, exist_ok=True)
    with SUMMARY_PATH.open("w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)

    s3_status = attempt_s3_upload(
        summary=summary,
        bucket=args.s3_bucket,
        prefix=args.s3_prefix,
        region=args.aws_region,
        upload_requested=args.upload_s3,
    )
    summary["s3_integration"] = s3_status

    with SUMMARY_PATH.open("w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)

    print("\n" + "=" * 78)
    print(f"LOCAL BRONZE INGESTION STATUS : {overall_status}")
    print(f"Datasets succeeded            : {succeeded} / {len(DATASETS)}")
    print(f"Total rows (CSV -> Bronze)    : {total_src_rows:,} -> {total_brz_rows:,}")
    print(
        f"Total size (CSV -> Parquet)   : {total_src_bytes / (1024 * 1024):.2f} MiB -> "
        f"{total_brz_bytes / (1024 * 1024):.2f} MiB "
        f"({summary['overall_compression_ratio']}x)"
    )
    print(f"Total Parquet files           : {total_parquet_files}")
    print(f"Total duration                : {total_duration:.2f}s")
    print(f"Summary written to            : {SUMMARY_PATH}")
    print(f"AWS S3 integration status     : {s3_status['status']} ({s3_status['reason'] or 'uploaded'})")
    print("=" * 78)

    if overall_status != "SUCCESS":
        return 1
    if args.upload_s3 and s3_status["status"] == "FAILED":
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
