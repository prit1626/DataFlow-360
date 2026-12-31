# DataFlow 360 — Phase 2: Dataset Inspection and Understanding

> **Status:** COMPLETED  
> **Dataset:** Instacart Market Basket Analysis (`data/raw/instacart/`)  
> **Validation Date:** 2026-12-31  
> **Source Data Integrity:** Original CSV files were inspected read-only and never modified, cleaned, or overwritten.  
> **Environment:** Python 3.13.3 (`.venv\Scripts\python.exe`), chunked/streaming processing for large files.

---

## 1. Executive Summary

Phase 2 verified all six canonical Instacart CSV datasets totaling **37,290,032 records** and **713,369,324 bytes (~680.32 MiB)**. Every primary-key, composite primary-key, and foreign-key referential integrity check **PASSED (12/12 checks, 0 failures, 0 orphan references, 0 null keys, 0 key duplicates)**.

The dataset is clean, internally consistent, and ready for Phase 3 (Bronze-layer ingestion into Parquet). Several important domain characteristics and data-quality observations were captured for downstream Silver/Gold design (see Section 8).

---

## 2. Dataset Inventory and File Sizes

Directory: `data/raw/instacart/`

| # | Filename | Size (Bytes) | Size (MiB) | Total Rows | Columns | Grain |
|---:|---|---:|---:|---:|---:|---|
| 1 | `orders.csv` | 108,968,645 | 103.92 | 3,421,083 | 7 | One row per order |
| 2 | `order_products__prior.csv` | 577,550,706 | 550.80 | 32,434,489 | 4 | One row per product line in a prior order |
| 3 | `order_products__train.csv` | 24,680,147 | 23.54 | 1,384,617 | 4 | One row per product line in a train order |
| 4 | `products.csv` | 2,166,953 | 2.07 | 49,688 | 4 | One row per product |
| 5 | `aisles.csv` | 2,603 | 0.00 | 134 | 2 | One row per aisle |
| 6 | `departments.csv` | 270 | 0.00 | 21 | 2 | One row per department |
| | **Total** | **713,369,324** | **680.32** | **37,290,032** | — | — |

All six canonical filenames match the project specification in `overview.txt`. No unexpected or renamed CSV files are present.

---

## 3. Dataset Schemas, Data Types, and Sample Records

Data types reported below are the actual dtypes inferred by `pandas` (Python 3.13.3).

### 3.1 `orders.csv` (7 columns, 3,421,083 rows)

| Column | pandas Dtype | Role | Notes |
|---|---|---|---|
| `order_id` | `int64` | Primary Key | Contiguous `[1, 3,421,083]` |
| `user_id` | `int64` | Business Entity ID | 206,209 unique users `[1, 206,209]` |
| `eval_set` | `str` | Split Indicator | `prior`, `train`, `test` |
| `order_number` | `int64` | Sequence Number | Per-user order sequence `[1, 100]` |
| `order_dow` | `int64` | Relative Day | Day-of-week code `[0, 6]` (not a calendar date) |
| `order_hour_of_day` | `int64` | Relative Hour | Hour `[0, 23]` |
| `days_since_prior_order` | `float64` | Elapsed Interval | `NaN` on first order; capped at `30.0` |

Sample records:

| order_id | user_id | eval_set | order_number | order_dow | order_hour_of_day | days_since_prior_order |
|---:|---:|---|---:|---:|---:|---:|
| 2539329 | 1 | prior | 1 | 2 | 8 | NaN |
| 2398795 | 1 | prior | 2 | 3 | 7 | 15.0 |
| 473747 | 1 | prior | 3 | 3 | 12 | 21.0 |
| 2254736 | 1 | prior | 4 | 4 | 7 | 29.0 |
| 431534 | 1 | prior | 5 | 4 | 15 | 28.0 |

### 3.2 `order_products__prior.csv` (4 columns, 32,434,489 rows)

| Column | pandas Dtype | Role | Notes |
|---|---|---|---|
| `order_id` | `int64` | Composite PK / FK | References `orders.order_id` |
| `product_id` | `int64` | Composite PK / FK | References `products.product_id` |
| `add_to_cart_order` | `int64` | Measure / Position | Sequence item added to cart `[1, 145]` |
| `reordered` | `int64` | Binary Flag | Strictly `0` or `1` |

Sample records:

| order_id | product_id | add_to_cart_order | reordered |
|---:|---:|---:|---:|
| 2 | 33120 | 1 | 1 |
| 2 | 28985 | 2 | 1 |
| 2 | 9327 | 3 | 0 |
| 2 | 45918 | 4 | 1 |
| 2 | 30035 | 5 | 0 |

### 3.3 `order_products__train.csv` (4 columns, 1,384,617 rows)

Same schema as `order_products__prior.csv`:

| Column | pandas Dtype | Role | Notes |
|---|---|---|---|
| `order_id` | `int64` | Composite PK / FK | References `orders.order_id` |
| `product_id` | `int64` | Composite PK / FK | References `products.product_id` |
| `add_to_cart_order` | `int64` | Measure / Position | Sequence item added to cart `[1, 80]` |
| `reordered` | `int64` | Binary Flag | Strictly `0` or `1` |

Sample records:

| order_id | product_id | add_to_cart_order | reordered |
|---:|---:|---:|---:|
| 1 | 49302 | 1 | 1 |
| 1 | 11109 | 2 | 1 |
| 1 | 10246 | 3 | 0 |
| 1 | 49683 | 4 | 0 |
| 1 | 43633 | 5 | 1 |

### 3.4 `products.csv` (4 columns, 49,688 rows)

| Column | pandas Dtype | Role | Notes |
|---|---|---|---|
| `product_id` | `int64` | Primary Key | Contiguous `[1, 49,688]` |
| `product_name` | `str` | Descriptive Attribute | 0 exact duplicates; 100 case-insensitive duplicates |
| `aisle_id` | `int64` | Foreign Key | References `aisles.aisle_id` |
| `department_id` | `int64` | Foreign Key | References `departments.department_id` |

Sample records:

| product_id | product_name | aisle_id | department_id |
|---:|---|---:|---:|
| 1 | Chocolate Sandwich Cookies | 61 | 19 |
| 2 | All-Seasons Salt | 104 | 13 |
| 3 | Robust Golden Unsweetened Oolong Tea | 94 | 7 |
| 4 | Smart Ones Classic Favorites Mini Rigatoni With Vodka Cream Sauce | 38 | 1 |
| 5 | Green Chile Anytime Sauce | 5 | 13 |

### 3.5 `aisles.csv` (2 columns, 134 rows)

| Column | pandas Dtype | Role | Notes |
|---|---|---|---|
| `aisle_id` | `int64` | Primary Key | Contiguous `[1, 134]` |
| `aisle` | `str` | Descriptive Attribute | All 134 unique |

Sample records: `1: prepared soups salads`, `2: specialty cheeses`, `3: energy granola bars`, `4: instant foods`, `5: marinades meat preparation`.

### 3.6 `departments.csv` (2 columns, 21 rows)

| Column | pandas Dtype | Role | Notes |
|---|---|---|---|
| `department_id` | `int64` | Primary Key | Contiguous `[1, 21]` |
| `department` | `str` | Descriptive Attribute | All 21 unique |

Sample records: `1: frozen`, `2: other`, `3: bakery`, `4: produce`, `5: alcohol`.

---

## 4. Entity-Relationship Diagram

```mermaid
erDiagram
    ORDERS ||--o{ ORDER_PRODUCTS__PRIOR : "order_id (eval_set=prior)"
    ORDERS ||--o{ ORDER_PRODUCTS__TRAIN : "order_id (eval_set=train)"
    PRODUCTS ||--o{ ORDER_PRODUCTS__PRIOR : "product_id"
    PRODUCTS ||--o{ ORDER_PRODUCTS__TRAIN : "product_id"
    AISLES ||--|{ PRODUCTS : "aisle_id"
    DEPARTMENTS ||--|{ PRODUCTS : "department_id"

    ORDERS {
        int64 order_id PK
        int64 user_id
        string eval_set
        int64 order_number
        int64 order_dow
        int64 order_hour_of_day
        float64 days_since_prior_order "NULL on first order"
    }

    ORDER_PRODUCTS__PRIOR {
        int64 order_id PK, FK
        int64 product_id PK, FK
        int64 add_to_cart_order
        int64 reordered
    }

    ORDER_PRODUCTS__TRAIN {
        int64 order_id PK, FK
        int64 product_id PK, FK
        int64 add_to_cart_order
        int64 reordered
    }

    PRODUCTS {
        int64 product_id PK
        string product_name
        int64 aisle_id FK
        int64 department_id FK
    }

    AISLES {
        int64 aisle_id PK
        string aisle
    }

    DEPARTMENTS {
        int64 department_id PK
        string department
    }
```

---

## 5. Primary-Key and Foreign-Key Validation Results

Executed via `ingestion/validate_relationships.py` (with Step 6.1 scripts `validate_orders_key.py` and `validate_keys.py` also re-verified). Composite keys were validated chunked using lossless `uint64` bit-packing and in-place sorting.

### 5.1 Single-Column Primary Keys

| Dataset | Primary Key | Total Rows | Unique Keys | Null Keys | Duplicate Keys | ID Range | Status |
|---|---|---:|---:|---:|---:|---|---|
| `orders.csv` | `order_id` | 3,421,083 | 3,421,083 | 0 | 0 | `[1, 3,421,083]` | **PASS** |
| `products.csv` | `product_id` | 49,688 | 49,688 | 0 | 0 | `[1, 49,688]` | **PASS** |
| `aisles.csv` | `aisle_id` | 134 | 134 | 0 | 0 | `[1, 134]` | **PASS** |
| `departments.csv` | `department_id` | 21 | 21 | 0 | 0 | `[1, 21]` | **PASS** |

### 5.2 Composite Primary Keys

| Dataset | Composite Key | Total Rows | Unique Pairs | Null `order_id` | Null `product_id` | Duplicates | Method | Status |
|---|---|---:|---:|---:|---:|---:|---|---|
| `order_products__prior.csv` | `(order_id, product_id)` | 32,434,489 | 32,434,489 | 0 | 0 | 0 | `uint64_bitpack_sort` | **PASS** |
| `order_products__train.csv` | `(order_id, product_id)` | 1,384,617 | 1,384,617 | 0 | 0 | 0 | `uint64_bitpack_sort` | **PASS** |

### 5.3 Foreign-Key Referential Integrity (Step 6.2)

| Relationship | Total Records | Valid Refs | Invalid (Orphans) | Null Refs | Parent Coverage | Unreferenced Parents | Status |
|---|---:|---:|---:|---:|---:|---:|---|
| `orders.order_id` → `order_products__prior.order_id` | 32,434,489 | 32,434,489 | 0 | 0 | 3,214,874 / 3,421,083 | 206,209 | **PASS** |
| `orders.order_id` → `order_products__train.order_id` | 1,384,617 | 1,384,617 | 0 | 0 | 131,209 / 3,421,083 | 3,289,874 | **PASS** |
| `products.product_id` → `order_products__prior.product_id` | 32,434,489 | 32,434,489 | 0 | 0 | 49,677 / 49,688 | 11 | **PASS** |
| `products.product_id` → `order_products__train.product_id` | 1,384,617 | 1,384,617 | 0 | 0 | 39,123 / 49,688 | 10,565 | **PASS** |
| `aisles.aisle_id` → `products.aisle_id` | 49,688 | 49,688 | 0 | 0 | 134 / 134 | 0 | **PASS** |
| `departments.department_id` → `products.department_id` | 49,688 | 49,688 | 0 | 0 | 21 / 21 | 0 | **PASS** |

### 5.4 Cross-Table `eval_set` & Coverage Checks

- `orders.eval_set` distribution: `prior = 3,214,874`, `train = 131,209`, `test = 75,000` (sum = `3,421,083`).
- `order_id` overlap between `order_products__prior.csv` and `order_products__train.csv`: **0** (strictly disjoint).
- `prior` eval orders matched in `order_products__prior.csv`: **3,214,874 / 3,214,874** (0 missing, 0 wrong `eval_set`).
- `train` eval orders matched in `order_products__train.csv`: **131,209 / 131,209** (0 missing, 0 wrong `eval_set`).
- `test` eval orders appearing in `prior` or `train` files: **0** in `prior`, **0** in `train` (expected — held-out competition test orders have no published line items).
- Combined product coverage (`prior ∪ train`): **49,685 / 49,688** products appear in at least one order; **3 products** are never ordered in either file (11 unreferenced in `prior`, 10,565 unreferenced in `train`).

**Overall Validation Status:** **PASS (12 executed, 12 passed, 0 failed)**

---

## 6. Missing-Value and Duplicate Analysis (Step 7)

Executed via the enhanced chunked profiler `ingestion/profile_dataset.py`. No records were cleaned or removed.

### 6.1 Missing Values Summary

| Dataset | Column | Missing Count | Missing % | Assessment |
|---|---|---:|---:|---|
| `orders.csv` | `days_since_prior_order` | 206,209 | 6.0276% | **Expected NULL** — aligns 100% with `order_number == 1` (one per user) |
| `orders.csv` | All other 6 columns | 0 | 0.0000% | Complete |
| `order_products__prior.csv` | All 4 columns | 0 | 0.0000% | Complete |
| `order_products__train.csv` | All 4 columns | 0 | 0.0000% | Complete |
| `products.csv` | All 4 columns | 0 | 0.0000% | Complete |
| `aisles.csv` | All 2 columns | 0 | 0.0000% | Complete |
| `departments.csv` | All 2 columns | 0 | 0.0000% | Complete |

**`days_since_prior_order` NULL Verification:**
- NULL where `order_number == 1`: **206,209** (equals exact count of unique `user_id`s)
- Non-NULL where `order_number == 1`: **0**
- NULL where `order_number > 1`: **0**
- **Silver-layer decision:** Preserve these NULL values (do not impute `0.0`, because `0.0` is a real value representing same-day repeat orders — **67,755** orders have `days_since_prior_order == 0.0`).

### 6.2 Duplicate Analysis Summary

| Dataset | Within-Chunk Exact Dups | Full-File Exact Row Dups | Duplicate PK | Duplicate Composite Key | Additional Duplicate Patterns |
|---|---:|---:|---:|---:|---|
| `orders.csv` | 0 | 0 | 0 (`order_id`) | 0 (`user_id, order_number`) | 0 duplicates excluding `order_id` |
| `order_products__prior.csv` | 0 | 0 | N/A | 0 (`order_id, product_id`) | Method: lossless `uint64` bit-pack sort |
| `order_products__train.csv` | 0 | 0 | N/A | 0 (`order_id, product_id`) | Method: lossless `uint64` bit-pack sort |
| `products.csv` | 0 | 0 | 0 (`product_id`) | N/A | **0 exact**, **100 case-insensitive** duplicate `product_name` values |
| `aisles.csv` | 0 | 0 | 0 (`aisle_id`) | N/A | 0 exact, 0 case-insensitive duplicate `aisle` names |
| `departments.csv` | 0 | 0 | 0 (`department_id`) | N/A | 0 exact, 0 case-insensitive duplicate `department` names |

**Sample Case-Insensitive Duplicate Product Names in `products.csv`:**

| `product_id` | `product_name` |
|---:|---|
| 23340 | `18-in-1 Hemp Peppermint Pure-Castile Soap` |
| 31845 | `18-In-1 Hemp Peppermint Pure-Castile Soap` |
| 13153 | `Aged Balsamic Vinegar of Modena` |
| 19942 | `Aged Balsamic Vinegar Of Modena` |
| 22583 | `Albacore Solid White Tuna In Water` |
| 24831 | `Albacore Solid White Tuna in Water` |

*(Distinct `product_id`s exist for these rows, so they are NOT primary-key violations, but casing differences should be noted before doing name-based grouping or search in analytics.)*

---

## 7. Row Counts and Statistical Profiling (Step 8)

All numeric statistics were computed via streaming chunked aggregation (Chan's parallel variance formula) across 100% of records.

### 7.1 Numerical Statistics

| Dataset | Column | Non-Null Count | Min | Max | Mean | Std Dev |
|---|---|---:|---:|---:|---:|---:|
| `orders.csv` | `order_id` | 3,421,083 | 1 | 3,421,083 | 1,710,542.0000 | 987,581.7398 |
| `orders.csv` | `user_id` | 3,421,083 | 1 | 206,209 | 102,978.2081 | 59,533.7178 |
| `orders.csv` | `order_number` | 3,421,083 | 1 | 100 | 17.1549 | 17.7332 |
| `orders.csv` | `order_dow` | 3,421,083 | 0 | 6 | 2.7762 | 2.0468 |
| `orders.csv` | `order_hour_of_day` | 3,421,083 | 0 | 23 | 13.4520 | 4.2261 |
| `orders.csv` | `days_since_prior_order` | 3,214,874 | 0 | 30 | 11.1148 | 9.2067 |
| `order_products__prior.csv` | `order_id` | 32,434,489 | 2 | 3,421,083 | 1,710,748.5189 | 987,300.6965 |
| `order_products__prior.csv` | `product_id` | 32,434,489 | 1 | 49,688 | 25,576.3375 | 14,096.6891 |
| `order_products__prior.csv` | `add_to_cart_order` | 32,434,489 | 1 | 145 | 8.3511 | 7.1267 |
| `order_products__prior.csv` | `reordered` | 32,434,489 | 0 | 1 | 0.5897 | 0.4919 |
| `order_products__train.csv` | `order_id` | 1,384,617 | 1 | 3,421,070 | 1,706,297.6211 | 989,732.6489 |
| `order_products__train.csv` | `product_id` | 1,384,617 | 1 | 49,688 | 25,556.2357 | 14,121.2724 |
| `order_products__train.csv` | `add_to_cart_order` | 1,384,617 | 1 | 80 | 8.7580 | 7.4239 |
| `order_products__train.csv` | `reordered` | 1,384,617 | 0 | 1 | 0.5986 | 0.4902 |
| `products.csv` | `product_id` | 49,688 | 1 | 49,688 | 24,844.5000 | 14,343.8344 |
| `products.csv` | `aisle_id` | 49,688 | 1 | 134 | 67.7696 | 38.3162 |
| `products.csv` | `department_id` | 49,688 | 1 | 21 | 11.7287 | 5.8504 |
| `aisles.csv` | `aisle_id` | 134 | 1 | 134 | 67.5000 | 38.8265 |
| `departments.csv` | `department_id` | 21 | 1 | 21 | 11.0000 | 6.2048 |

### 7.2 Key Behavioral & Distribution Metrics

- **Users (`orders.csv`):** 206,209 unique users; orders per user range from **4** (min) to **100** (max, likely censored/capped), mean **16.5904**, median **10.0**.
- **`days_since_prior_order` boundary values:** `0.0` occurs **67,755** times (same-day reorders); `30.0` occurs **369,323** times (capped bucket representing 30+ days).
- **`order_dow` counts (0–6):** `0: 600,905`, `1: 587,478`, `2: 467,260`, `3: 436,972`, `4: 426,339`, `5: 453,368`, `6: 448,761`.
- **`order_hour_of_day`:** All 24 hours `[0, 23]` represented.
- **Prior order-product lines (`order_products__prior.csv`):** 3,214,874 unique orders, 49,677 unique products, average basket size **10.0889** items/order, `reordered=0`: **13,307,953**, `reordered=1`: **19,126,536** (**58.9697%** reorder rate).
- **Train order-product lines (`order_products__train.csv`):** 131,209 unique orders, 39,123 unique products, average basket size **10.5528** items/order, `reordered=0`: **555,793**, `reordered=1`: **828,824** (**59.8594%** reorder rate).

---

## 8. Data-Quality Observations & Downstream Recommendations

1. **Preserve NULLs in `days_since_prior_order`:** All 206,209 NULLs correspond strictly to each user's first order (`order_number == 1`). Keep them NULL in Bronze and Silver; exclude NULLs when computing average days between orders.
2. **Treat `days_since_prior_order == 30.0` and `order_number == 100` as capped values:** Document these censoring boundaries in Gold/analytics reporting rather than treating them as exact unbounded maxima.
3. **Never fabricate calendar dates or revenue:** As documented in `overview.txt`, the dataset has no actual timestamps/dates (`order_dow`, `order_hour_of_day` are relative) and no prices/payment columns. Avoid calling order-line counts "revenue" or inventing calendar dates.
4. **Use LEFT JOINs for product dimension reporting:** 3 products in `products.csv` never appear in either `prior` or `train` order-product files (11 absent from `prior`, 10,565 absent from `train`). Using INNER JOINs from fact lines to `products` would silently drop unordered catalog items.
5. **Handle `test` split transparently:** 75,000 orders in `orders.csv` (`eval_set == 'test'`) have no line items in `order_products__prior.csv` or `order_products__train.csv`. Silver/Gold order-summary models must explicitly distinguish orders with line items from `test` orders.
6. **Be aware of 100 case-insensitive duplicate `product_name` values:** Group/join strictly on `product_id` (not `product_name`). Consider adding a normalized lowercase name column if text search or deduplication analysis is added in Silver.
7. **Legacy Step 6.1 script nuance (non-blocking):** `ingestion/validate_orders_key.py` and `ingestion/validate_keys.py` compute `duplicates = total_rows - unique_non_null_count` without reporting NULLs separately. Because actual NULL counts are 0 across all PK columns, their PASS results are accurate; `ingestion/validate_relationships.py` now reports NULL counts explicitly.
8. **Use Spark/Parquet partitioning for `order_products__prior.csv`:** At 550.80 MiB (32.43M rows) it accounts for ~81% of total raw dataset size and ~87% of total rows, so columnar Parquet storage in Phase 3 will substantially improve read speed and footprint.

---

## 9. Verification Scripts & Reproduction Commands

All Phase 2 scripts are located under `ingestion/` and executed with the project's `.venv`:

```powershell
# Schema & 5-row sample inspection (Steps 1-5)
.\.venv\Scripts\python.exe .\ingestion\inspect_dataset.py

# Existing Step 6.1 primary-key scripts
.\.venv\Scripts\python.exe .\ingestion\validate_orders_key.py
.\.venv\Scripts\python.exe .\ingestion\validate_keys.py

# Step 6.2 primary, composite-key, foreign-key & cross-table validation
.\.venv\Scripts\python.exe .\ingestion\validate_relationships.py

# Steps 7 & 8 chunked missing-value, duplicate & statistical profiling
.\.venv\Scripts\python.exe .\ingestion\profile_dataset.py
```

---

## 10. Final Phase 2 Completion Checklist

- [x] Raw dataset files verified in `data/raw/instacart/` (6 canonical CSVs, exact filenames & sizes)
- [x] Schemas, data types, and sample records verified (`inspect_dataset.py`)
- [x] Single-column primary keys verified with explicit null checks (`orders`, `products`, `aisles`, `departments`)
- [x] Composite primary keys `(order_id, product_id)` verified on both `order_products` tables
- [x] All 6 foreign-key relationships validated (`validate_relationships.py` — 12/12 PASS)
- [x] Missing values (counts & %) and exact cross-chunk/key duplicates analyzed (`profile_dataset.py`)
- [x] Full row counts, unique counts, and streaming numeric statistics recorded
- [x] Original CSV files preserved unmodified
- [x] Findings documented in `docs/phase2_dataset_inspection.md` (with existing `docs/dataset_profile.md` preserved)

**Phase 2 Status: COMPLETED** *(Phase 3 not started)*
