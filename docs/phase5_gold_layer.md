# Phase 5 — Gold business transformations

See the [data dictionary](gold_data_dictionary.md) for grains, denominators and limitations.

## Local execution

Use the same Python 3.13 environment, Java and pinned PySpark 4.3 dependencies as
[Silver](phase4_silver_layer.md). Run from the repository root in PowerShell, one
command at a time. Stop on any nonzero exit code.

```powershell
.\.venv\Scripts\python.exe -B tests/test_data_quality.py
.\.venv\Scripts\python.exe -B spark/gold_transform.py
.\.venv\Scripts\python.exe -B -m unittest discover -s tests -p 'test_gold*.py' -v
Get-Content data/gold/gold_summary.json
```

The first command validates the active Silver snapshot. The build verifies its manifest,
schemas and counts. Spark SQL builds the order and catalogue summaries first, then
department demand, sequence, time, customer and overall metrics. The shared local Spark
session uses two workers and the Phase 4 Arrow writer. Scratch files live under
data/gold/scratch. Windows Hadoop and pandas warnings may appear. No pandas-based
transformation fallback is used.

Each candidate table is read back and checked for schema and unique keys. Before
publication, gold_checks.py independently counts Silver lines and reorders by
order and product using NumPy and PyArrow batches. It reconciles grouped totals,
rates, shares, baskets and key KPIs. These checks assume this snapshot's dense
positive Instacart identifiers. The source manifest is checked again before publication.

Read only data/gold/instacart and its sibling gold_summary.json. The latter records
the Silver run, file sizes, schema, grain, row counts and execution checks. The KPI
table contains business metrics. Run one writer at a time and avoid concurrent
readers during publication. Each subsequent successful build retains the previous
version in backup-run-*. A failed build may leave a diagnostic run-* directory.
Renames roll back on ordinary publication errors. For power loss, recover the
matching tables and summary from backup.

## Verified local snapshot

Gold run `run-c606f77f7555466eb666d52d7aa4050f` used Silver
`run-31e6d2334efc4b5c9de84066d9a6d73d` on 2027-01-01. Duration was 403.16 seconds.
Seven Snappy Parquet files and the manifest occupy 68,708,540 bytes.

| Gold table | Rows |
| --- | ---: |
| gold_order_summary | 3,421,083 |
| gold_product_performance | 49,688 |
| gold_department_performance | 21 |
| gold_reorder_analysis | 100 |
| gold_order_time_analysis | 168 |
| gold_customer_ordering | 206,209 |
| gold_kpi_summary | 1 |

19,955,360 of 33,819,106 product lines were reorders (59.01%). Basket size averaged
10.11 lines across 3,346,083 observed orders. The remaining 75,000 orders have
withheld baskets. Banana led with 491,291 lines. Produce accounted for 9,888,378
lines (29.24%). Peak hour was 10 and peak day index was 0. Four Silver checks and
six Gold tests passed, including synthetic SQL cases, rollback and mock S3 retries.

## Optional private S3 publication

Only with approved account access, region and budget, run in an authenticated shell.

```powershell
.\.venv\Scripts\python.exe -B spark/upload_gold.py --bucket $env:DATAFLOW_S3_BUCKET --region $env:AWS_DEFAULT_REGION
```

The uploader checks the local inventory and all four bucket public access blocks.
It checks existing keys before upload and verifies SHA-256 and size for each object.
A retry skips matching objects. It uses single PUT requests for this snapshot's small
files. The destination is gold/instacart/<gold-run-id>/ with _metadata/gold_summary.json
last. Expect eight verified objects for this snapshot. The identity must be able to
read bucket public access settings, identify missing keys and read and write the Gold
objects. Missing-key checks can return access denied without bucket listing rights.
No live AWS upload was performed during local validation.
