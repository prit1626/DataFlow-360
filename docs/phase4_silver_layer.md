# Phase 4 — Local Silver processing

Run from the repository root in PowerShell. Use the project interpreter with Java on PATH.
This implementation targets the installed classic PySpark 4.3.0 runtime, Python 3.13.3 and JDK 22.
A fresh environment needs the pinned packages in requirements.txt and all six Bronze folders
plus data/bronze/ingestion_summary.json from [Phase 3](phase3_data_ingestion_bronze.md).

```powershell
.\.venv\Scripts\python.exe -B spark/silver_transform.py
.\.venv\Scripts\python.exe -B tests/test_data_quality.py
.\.venv\Scripts\python.exe -B tests/test_silver_rules.py
Get-Content data/silver/silver_summary.json
```

Run one process at a time. Check the exit code after each command. Only use the outputs
for Gold after the run and independent checks succeed.

## Processing and quality rules

Spark reads explicit Parquet file paths, checks the Bronze inventory and row counts,
trims labels and casts integer fields to signed 32-bit integers. The order interval is
a nullable double. Spark SQL runs the unions, joins and validations. No pandas
transformation fallback is used. Each table keeps its source file, ingestion timestamp
and ingestion date. Enriched rows retain the lineage of the base record.

| Table | Unique key | Expected rows for this snapshot |
| --- | --- | ---: |
| aisles | aisle_id | 134 |
| departments | department_id | 21 |
| products | product_id | 49,688 |
| orders | order_id | 3,421,083 |
| products_enriched | product_id | 49,688 |
| order_products | order_id, product_id | 33,819,106 |
| order_products_enriched | order_id, product_id | 33,819,106 |

All keys and cart positions must be positive. Blank labels, null mandatory fields,
duplicate keys and conflicting records stop publication. No duplicate was assumed
safe to discard. First orders must have a null interval. Other intervals must be
between 0 and 30 days. Day indices range from 0 to 6 and hours from 0 to 23.
All orders remain available, including test orders without observed items.
No artificial dates, empty baskets or prices are generated.

Prior and train lines are combined by column name. The source_set must agree with
the source filename and the joined order's eval_set. Reordered must be 0 or 1.
Each lookup key is validated as unique before joining. Inner joins must preserve
the complete input count, so an unmatched aisle, department, product or order
fails the run. Spark reads each output and verifies schema, business rules and keys.
The independent checks also compare enriched records with their parents.
The first-order count and dense order ID check are specific to this Instacart snapshot.

## Local storage and recovery

The native Spark writer needs Windows Hadoop tools unavailable on this host.
The local sink streams unordered Arrow batches from Spark into Snappy Parquet.
It uses PySpark 4.3 private interfaces, so retest before upgrading. Spark may warn
about missing winutils, native Hadoop libraries and pandas 3 compatibility.
The job uses two local workers, a 3 GB JVM heap and project-drive scratch storage
unless SPARK_LOCAL_DIRS is already set. Reserve several GB for shuffles and backups.
Spark caps driver results at 1500 MiB. Combined lines use 500,000 order IDs per range. Wide joins run in ranges of 200,000 order IDs.
Do not collect whole tables.

The active folder is data/silver/instacart. Only read that path, never the entire
data/silver tree. Candidate runs use run-* folders. Validation errors leave the
active version intact. Publication moves the previous tables and summary into
backup-run-* and rolls back on ordinary rename errors. Do not run concurrent
writers or readers during this two-step swap. A power interruption may require
restoring the matching folder and summary from backup. Backups consume disk space.
The active silver_summary.json lists file sizes, schemas, counts and the Bronze run ID.

## Optional S3 upload

Only after account, region, budget and private bucket approval, use an authenticated
least-privilege session. The uploader requires all four bucket public access blocks,
uploads only the active inventory under silver/instacart/<run_id>/, verifies object
lengths and writes the summary last. It does not create buckets or change policies.

```powershell
.\.venv\Scripts\python.exe -B spark/upload_silver.py --bucket $env:DATAFLOW_S3_BUCKET --region $env:AWS_DEFAULT_REGION
```

Cloud upload is separate from local processing. Tests use a mock S3 client.

## Verified local execution on 2026-12-31

Run `run-1fdd270a42cd454b860f8de2dc061743` processed Bronze run `5cd53cc78c`.
The seven tables matched the counts above. The 30 Parquet files total 676,486,151 bytes.
Spark reported no invalid rows or duplicate keys. All 33,819,106 product lines
survived enrichment. Four independent output and mock upload checks passed,
including the 206,209 valid first-order nulls. Four Spark fixture tests passed,
including repeat publication and rollback. No live S3 upload was attempted.
