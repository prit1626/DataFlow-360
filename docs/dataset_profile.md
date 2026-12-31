
# DataFlow 360 – Instacart Dataset Profile

## 1. Dataset Overview

The project uses six datasets from the Instacart Market Basket Analysis dataset.

| Dataset | Total Records |
|---|---:|
| orders.csv | 3,421,083 |
| order_products__prior.csv | 32,434,489 |
| order_products__train.csv | 1,384,617 |
| products.csv | 49,688 |
| aisles.csv | 134 |
| departments.csv | 21 |

## 2. Missing Value Analysis

All datasets have zero missing values except:

- Dataset: orders.csv
- Column: days_since_prior_order
- Missing records: 206,209

These missing values are expected because a user's first order does not have a previous order.

Decision: Preserve these NULL values.

## 3. Duplicate Analysis

The initial chunk-based profiling script reported zero complete duplicate rows within individual chunks.

Note: Cross-chunk and key-level duplicate validation is still pending.

## 4. Dataset Relationships

- orders.order_id → order_products.order_id
- order_products.product_id → products.product_id
- products.aisle_id → aisles.aisle_id
- products.department_id → departments.department_id

## 5. Initial Observations

1. order_products__prior.csv is the largest dataset.
2. The dataset contains more than 32 million prior-order product records.
3. The six datasets provide connected order, product and category information.
4. The data is suitable for PySpark-based ETL and analytical processing.
5. Key-level uniqueness and referential-integrity checks remain to be completed.

## 6. Next Steps

- Validate primary-key uniqueness.
- Validate foreign-key relationships.
- Complete dataset quality assessment.
- Begin Bronze-layer ingestion using PySpark.
