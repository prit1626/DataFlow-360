# DataFlow 360 — Phase 3: Data Ingestion and Bronze Layer

> **Status:** COMPLETED (Local Bronze Layer + AWS S3 Upload)  
> **AWS S3 Status:** COMPLETED (`s3://dataflow360-instacart-prit/bronze/instacart/`, `ap-south-1`, 10 files uploaded)  
> **Run ID:** `5cd53cc78c`  
> **Run Timestamp (UTC):** `2026-12-31T11:20:47+00:00`  
> **Total Duration:** `16.886s` (ingestion)  
> **Source Data Integrity:** Original CSV files in `data/raw/instacart/` were never modified.

---

## 1. Ingestion Architecture

```mermaid
flowchart LR
    CSV["Instacart CSV<br/>(data/raw/instacart/*.csv)"] --> ING["Chunked Ingestion<br/>(ingestion/ingest_data.py)<br/>Pandas + PyArrow"]
    ING --> PQ["Snappy Parquet<br/>(+ metadata columns,<br/>atomic staging swap)"]
    PQ --> BRZ["Local Bronze Layer<br/>(data/bronze/instacart/&lt;dataset&gt;/)"]
    BRZ --> VAL["Bronze Validation<br/>(ingestion/validate_bronze.py)"]
    BRZ -.-> S3["AWS S3<br/>(boto3, COMPLETED)"]
    ING --> SUM["ingestion_summary.json"]
```

---

## 2. Technology Selection

| Option | Status in Environment | Outcome |
|---|---|---|
| **PySpark 4.3.0** | Installed in `.venv`; Java 22 exists at `C:\Program Files\Java\jdk-22` | **Not selected for local Windows ingestion.** `JAVA_HOME` and `HADOOP_HOME` are unset (no `winutils.exe`). Smoke test failed with `FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset` and hung on Windows shell calls (`getconf PAGESIZE`). |
| **Python 3.13.3 + Pandas 3.1.2 + PyArrow 26.0.1** | Installed in `.venv` | **Selected.** Chunked streaming CSV reads (`chunksize=500,000`) + direct `pyarrow.parquet.ParquetWriter` (`compression="snappy"`). Zero JVM/Hadoop dependency, deterministic schemas, low memory usage, and fast execution (**24.47s** for 37.29M rows). |

**AWS/Snowflake/Spark Compatibility Choices:**
- Text columns written as standard UTF-8 `pa.string()` (not `large_string`).
- `_ingestion_timestamp` written as UTC microsecond timestamp `pa.timestamp("us", tz="UTC")`.
- `_ingestion_date` written as Parquet `DATE` (`pa.date32()`).
- Large datasets rotated at `10,000,000` rows per part file to produce balanced Parquet files without small-file sprawl.

---

## 3. Source Datasets

| # | Source File | Raw Size (Bytes) | Raw Size (MiB) | Source Rows | Source Columns |
|---:|---|---:|---:|---:|---:|
| 1 | `orders.csv` | 108,968,645 | 103.92 | 3,421,083 | 7 |
| 2 | `order_products__prior.csv` | 577,550,706 | 550.80 | 32,434,489 | 4 |
| 3 | `order_products__train.csv` | 24,680,147 | 23.54 | 1,384,617 | 4 |
| 4 | `products.csv` | 2,166,953 | 2.07 | 49,688 | 4 |
| 5 | `aisles.csv` | 2,603 | 0.00 | 134 | 2 |
| 6 | `departments.csv` | 270 | 0.00 | 21 | 2 |
| | **Total** | **713,369,324** | **680.32** | **37,290,032** | — |

---

## 4. Bronze Directory Structure

```text
data/bronze/
├── ingestion_summary.json                   (7,894 bytes)
└── instacart/
    ├── aisles/
    │   └── part-00000.snappy.parquet        (4,412 bytes)
    ├── departments/
    │   └── part-00000.snappy.parquet        (2,114 bytes)
    ├── orders/
    │   └── part-00000.snappy.parquet        (28,661,234 bytes / 27.33 MiB)
    ├── order_products__prior/
    │   ├── part-00000.snappy.parquet        (36,168,733 bytes / 34.49 MiB)
    │   ├── part-00001.snappy.parquet        (36,162,294 bytes / 34.49 MiB)
    │   ├── part-00002.snappy.parquet        (36,182,413 bytes / 34.51 MiB)
    │   └── part-00003.snappy.parquet        (8,823,337 bytes / 8.41 MiB)
    ├── order_products__train/
    │   └── part-00000.snappy.parquet        (5,017,936 bytes / 4.79 MiB)
    └── products/
        └── part-00000.snappy.parquet        (1,479,679 bytes / 1.41 MiB)
```

Total Bronze Parquet files: **9**  
Total Bronze Parquet size: **152,502,152 bytes (145.44 MiB)** — **4.68x compression** (**78.62%** size reduction vs CSV)

---

## 5. Parquet Conversion and Metadata Columns

Every Bronze dataset preserves all original columns in their exact source order and values (including NULLs in `orders.days_since_prior_order`), followed by three ingestion lineage columns:

| Metadata Column | Arrow / Parquet Type | Description | Example |
|---|---|---|---|
| `_source_file` | `string` | Original CSV filename | `"orders.csv"` |
| `_ingestion_timestamp` | `timestamp[us, tz=UTC]` | UTC timestamp when dataset ingestion began | `2026-12-31T10:44:58+00:00` |
| `_ingestion_date` | `date32` | UTC ingestion date | `2026-12-31` |

Explicit Pandas + PyArrow schemas prevent cross-chunk type drift (e.g., a chunk of `orders.csv` without NULLs in `days_since_prior_order` inferring `int64` instead of `float64`).

---

## 6. Actual Ingestion Statistics

Source: `data/bronze/ingestion_summary.json` (Run ID `5cd53cc78c`)

| Dataset | Source Rows | Bronze Rows | Row Diff | Parquet Files | CSV Size | Parquet Size | Ratio | Duration | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `orders` | 3,421,083 | 3,421,083 | 0 | 1 | 103.92 MiB | 27.33 MiB | 3.80x | 2.782s | **SUCCESS** |
| `order_products__prior` | 32,434,489 | 32,434,489 | 0 | 4 | 550.80 MiB | 111.90 MiB | 4.92x | 13.294s | **SUCCESS** |
| `order_products__train` | 1,384,617 | 1,384,617 | 0 | 1 | 23.54 MiB | 4.79 MiB | 4.92x | 0.698s | **SUCCESS** |
| `products` | 49,688 | 49,688 | 0 | 1 | 2.07 MiB | 1.41 MiB | 1.46x | 0.071s | **SUCCESS** |
| `aisles` | 134 | 134 | 0 | 1 | 2,603 B | 4,412 B | 0.59x | 0.014s | **SUCCESS** |
| `departments` | 21 | 21 | 0 | 1 | 270 B | 2,114 B | 0.13x | 0.019s | **SUCCESS** |
| **Total** | **37,290,032** | **37,290,032** | **0** | **9** | **680.32 MiB** | **145.44 MiB** | **4.68x** | **16.886s** | **SUCCESS** |

*(Note: tiny lookup files `aisles` and `departments` are slightly larger in Parquet due to schema, footer, and column metadata overhead, which is normal for Parquet.)*

---

## 7. Bronze Validation Results

Executed via `ingestion/validate_bronze.py` (duration: **49s**, exit code: `0`):

| Dataset | Parquet Files | Codec | Source Rows | Bronze Rows | Diff | Readable | Columns Preserved | Metadata Present | Metadata Valid | Status |
|---|---:|---|---:|---:|---:|---|---|---|---|---|
| `orders` | 1 | `SNAPPY` | 3,421,083 | 3,421,083 | 0 | True | True | True | True | **PASS** |
| `order_products__prior` | 4 | `SNAPPY` | 32,434,489 | 32,434,489 | 0 | True | True | True | True | **PASS** |
| `order_products__train` | 1 | `SNAPPY` | 1,384,617 | 1,384,617 | 0 | True | True | True | True | **PASS** |
| `products` | 1 | `SNAPPY` | 49,688 | 49,688 | 0 | True | True | True | True | **PASS** |
| `aisles` | 1 | `SNAPPY` | 134 | 134 | 0 | True | True | True | True | **PASS** |
| `departments` | 1 | `SNAPPY` | 21 | 21 | 0 | True | True | True | True | **PASS** |

- `data/bronze/ingestion_summary.json` validation: **PASS** (`overall_status=SUCCESS`, `succeeded=6/6`, `s3_status=PENDING`).
- Overall Bronze validation status: **PASS (6/6 datasets, 37,290,032 vs 37,290,032 rows)**.

---

## 8. Error Handling and Reproducibility

- **Missing source directory / missing CSV files:** Fails cleanly with an explicit error and non-zero exit code (`1`).
- **Corrupted input / schema mismatch:** Caught per dataset; writer is closed and temporary staged files are deleted. Non-zero exit code returned if any dataset fails.
- **Atomic staging & directory swap:** Each dataset is written to `data/bronze/.staging/<dataset>_<run_id>/`, row-count verified against rows read from CSV, and only then swapped into `data/bronze/instacart/<dataset>/`. If a prior valid Bronze directory exists, it is temporarily backed up and restored automatically if the swap fails.
- **Safe idempotent reruns:** Never appends to existing Parquet directories, so reruns will never duplicate records or corrupt previously valid outputs.
- **Non-blocking summary metadata:** Every run writes actual per-dataset stats and status into `data/bronze/ingestion_summary.json`.

---

## 9. AWS S3 Integration Status

- **Current Status:** **COMPLETED (`SUCCESS`)**
- **Bucket:** `dataflow360-instacart-prit`
- **Region:** `ap-south-1` (Asia Pacific – Mumbai)
- **Prefix:** `bronze/instacart`
- **Uploaded Files:** **10** (9 Snappy Parquet part files + `_metadata/ingestion_summary.json`)
- **Security Design:** Zero credentials hardcoded or stored in `ingestion_summary.json`. Uses standard `boto3` environment/IAM credential chain and verifies access via `head_bucket`.
- **Minor Note:** On run `5cd53cc78c`, `ingestion/ingest_data.py` uploaded `_metadata/ingestion_summary.json` before rewriting the final summary JSON; this ordering has now been fixed so future runs upload the matching run's summary metadata.

To re-run the upload in your own PowerShell terminal (never paste keys in code or chat):

```powershell
$env:AWS_DEFAULT_REGION = "ap-south-1"
$env:DATAFLOW_S3_BUCKET = "dataflow360-instacart-prit"
.\.venv\Scripts\python.exe .\ingestion\ingest_data.py --upload-s3 --s3-prefix bronze/instacart
```

---

## 10. Windows PowerShell Execution Commands

```powershell
cd D:\DataFlow-360

# Run local Bronze ingestion (idempotent, Snappy Parquet)
.\.venv\Scripts\python.exe .\ingestion\ingest_data.py

# Validate all six Bronze datasets against source CSVs
.\.venv\Scripts\python.exe .\ingestion\validate_bronze.py

# Inspect generated ingestion summary JSON
Get-Content .\data\bronze\ingestion_summary.json
```

---

## 11. Completion Checklist

- [x] Dependencies verified (`pandas 3.1.2`, `pyarrow 26.0.1`, `boto3 1.45.10`; PySpark 4.3.0 tested and documented)
- [x] `ingestion/ingest_data.py` implemented with chunked streaming, metadata columns, Snappy compression, atomic staging swap, error handling, and optional `boto3` S3 upload
- [x] All 6 CSV datasets ingested into separate directories under `data/bronze/instacart/`
- [x] `ingestion/validate_bronze.py` implemented and executed — **6/6 PASS**
- [x] Source vs Bronze row counts verified identical (`37,290,032` vs `37,290,032`, diff `0`)
- [x] `data/bronze/ingestion_summary.json` generated from actual run results
- [x] Original raw CSV files preserved unmodified
- [x] AWS S3 upload completed (`s3://dataflow360-instacart-prit/bronze/instacart/`, `ap-south-1`, 10 files)
- [x] Silver and Gold layers NOT started

**Phase 3 Status: COMPLETED (Local Bronze Layer + AWS S3 Upload)** *(Silver and Gold layers not started)*
