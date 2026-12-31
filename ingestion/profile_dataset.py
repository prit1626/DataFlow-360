"""
DataFlow 360 - Phase 2 (Steps 7 & 8)
Memory-Efficient Missing-Value, Duplicate, and Statistical Profiling Script.

Enhances the initial chunk-based profiler to compute:
- File size, row count, column count, column names, and pandas data types
- Missing values per column (count and percentage)
- Exact full-row duplicates across the ENTIRE dataset (not just within chunks)
- Primary-key duplicate counts (orders, products, aisles, departments)
- Composite primary-key duplicate counts (order_id, product_id) for order_products__*
- Important duplicate / domain patterns:
    * orders.csv: duplicate (user_id, order_number), days_since_prior_order null alignment
      with order_number == 1, eval_set breakdown, unique user_id count
    * order_products__*.csv: add_to_cart_order stats, reordered distribution (0/1),
      min/max order_id & product_id, distinct order_id & product_id counts
    * products.csv: duplicate product_name values (case-sensitive & case-insensitive),
      aisle_id / department_id unique counts
    * aisles.csv / departments.csv: duplicate names
- Streaming/chunked numerical statistics (min, max, mean, std) for numeric columns

Does NOT modify, clean, or remove any source CSV records.
"""

from __future__ import annotations

import math
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

DATA_DIR = Path("data/raw/instacart")
CHUNK_SIZE = 500_000

FILES = [
    "orders.csv",
    "order_products__prior.csv",
    "order_products__train.csv",
    "products.csv",
    "aisles.csv",
    "departments.csv",
]


class RunningNumericStats:
    """Numerically stable streaming mean/variance/min/max using Chan's parallel formula."""

    def __init__(self) -> None:
        self.count = 0
        self.mean = 0.0
        self.m2 = 0.0
        self.min_val = math.inf
        self.max_val = -math.inf

    def update(self, series: pd.Series) -> None:
        arr = series.dropna().to_numpy(dtype=np.float64)
        n_b = arr.size
        if n_b == 0:
            return
        mean_b = float(arr.mean())
        m2_b = float(np.sum((arr - mean_b) ** 2))
        min_b = float(arr.min())
        max_b = float(arr.max())

        if self.count == 0:
            self.count = n_b
            self.mean = mean_b
            self.m2 = m2_b
            self.min_val = min_b
            self.max_val = max_b
            return

        delta = mean_b - self.mean
        n_total = self.count + n_b
        self.mean = self.mean + delta * (n_b / n_total)
        self.m2 = self.m2 + m2_b + (delta ** 2) * (self.count * n_b / n_total)
        self.count = n_total
        if min_b < self.min_val:
            self.min_val = min_b
        if max_b > self.max_val:
            self.max_val = max_b

    def summary(self) -> dict[str, Any]:
        if self.count == 0:
            return {"count": 0, "min": None, "max": None, "mean": None, "std": None}
        var = self.m2 / (self.count - 1) if self.count > 1 else 0.0
        return {
            "count": self.count,
            "min": self.min_val,
            "max": self.max_val,
            "mean": round(self.mean, 4),
            "std": round(math.sqrt(max(var, 0.0)), 4),
        }


def _print_header(title: str) -> None:
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


def _profile_basic_chunked(path: Path) -> dict[str, Any]:
    """Single streaming pass for row count, schema, nulls, and numeric stats."""
    total_rows = 0
    columns: list[str] = []
    dtypes: dict[str, str] = {}
    null_counts: dict[str, int] = {}
    numeric_stats: dict[str, RunningNumericStats] = {}
    within_chunk_dups = 0

    for idx, chunk in enumerate(pd.read_csv(path, chunksize=CHUNK_SIZE)):
        if idx == 0:
            columns = list(chunk.columns)
            dtypes = {col: str(dt) for col, dt in chunk.dtypes.items()}
            null_counts = {col: 0 for col in columns}
            for col in columns:
                if pd.api.types.is_numeric_dtype(chunk[col]):
                    numeric_stats[col] = RunningNumericStats()

        total_rows += len(chunk)
        for col, cnt in chunk.isna().sum().items():
            null_counts[col] = null_counts.get(col, 0) + int(cnt)
        for col, tracker in numeric_stats.items():
            if pd.api.types.is_numeric_dtype(chunk[col]):
                tracker.update(chunk[col])
        within_chunk_dups += int(chunk.duplicated().sum())

    null_percentages = {
        col: (round((cnt / total_rows) * 100, 4) if total_rows > 0 else 0.0)
        for col, cnt in null_counts.items()
    }

    return {
        "file_size_bytes": path.stat().st_size,
        "total_rows": total_rows,
        "column_count": len(columns),
        "columns": columns,
        "dtypes": dtypes,
        "null_counts": null_counts,
        "null_percentages": null_percentages,
        "within_chunk_exact_duplicates": within_chunk_dups,
        "numeric_stats": {col: t.summary() for col, t in numeric_stats.items()},
    }


def _profile_order_products_keys(path: Path) -> dict[str, Any]:
    """Exact cross-chunk duplicate & unique key profiling for order_products__*.csv.

    Packs all 4 non-null integer columns losslessly into a single uint64 when bounds allow:
      bits 32..63 : order_id          (32 bits, 0 .. 4,294,967,295)
      bits 16..31 : product_id        (16 bits, 0 .. 65,535)
      bits  4..15 : add_to_cart_order (12 bits, 0 .. 4,095)
      bits  0.. 3 : reordered         ( 4 bits, 0 .. 15)
    """
    packed_chunks: list[np.ndarray] = []
    reordered_counts: dict[int, int] = {}
    null_key_rows = 0
    overflow = False

    for chunk in pd.read_csv(path, chunksize=CHUNK_SIZE):
        for val, cnt in chunk["reordered"].value_counts(dropna=True).items():
            reordered_counts[int(val)] = reordered_counts.get(int(val), 0) + int(cnt)

        valid = chunk.dropna()
        null_key_rows += len(chunk) - len(valid)
        if len(valid) == 0:
            continue

        oid = valid["order_id"].to_numpy(dtype=np.int64)
        pid = valid["product_id"].to_numpy(dtype=np.int64)
        cart = valid["add_to_cart_order"].to_numpy(dtype=np.int64)
        reord = valid["reordered"].to_numpy(dtype=np.int64)

        if (
            oid.min() < 0 or oid.max() > 0xFFFFFFFF
            or pid.min() < 0 or pid.max() > 0xFFFF
            or cart.min() < 0 or cart.max() > 0xFFF
            or reord.min() < 0 or reord.max() > 0xF
        ):
            overflow = True
            break

        packed = (
            (oid.astype(np.uint64) << np.uint64(32))
            | (pid.astype(np.uint64) << np.uint64(16))
            | (cart.astype(np.uint64) << np.uint64(4))
            | reord.astype(np.uint64)
        )
        packed_chunks.append(packed)

    if overflow:
        return {
            "exact_full_row_duplicates": None,
            "duplicate_composite_keys": None,
            "note": "Values exceeded lossless 64-bit packing bounds",
        }

    all_packed = np.concatenate(packed_chunks)
    all_packed.sort()

    exact_full_dups = int(np.sum(all_packed[1:] == all_packed[:-1]))
    comp_keys = all_packed >> np.uint64(16)
    dup_composite_keys = int(np.sum(comp_keys[1:] == comp_keys[:-1]))
    unique_composite_keys = int(comp_keys.size - dup_composite_keys)

    order_ids = all_packed >> np.uint64(32)
    unique_orders = int(np.sum(order_ids[1:] != order_ids[:-1]) + 1)

    product_ids = (all_packed >> np.uint64(16)) & np.uint64(0xFFFF)
    unique_products = int(np.unique(product_ids).size)

    # Free large intermediate buffer explicitly
    del all_packed, comp_keys, order_ids, product_ids

    # Basket size distribution (rows per order / unique_orders)
    total_reordered_lines = reordered_counts.get(1, 0)
    total_lines = sum(reordered_counts.values())
    reorder_rate_pct = round((total_reordered_lines / total_lines) * 100, 4) if total_lines else 0.0
    avg_basket_size = round(total_lines / unique_orders, 4) if unique_orders else 0.0

    # Check if reordered has any values outside {0, 1}
    unexpected_reordered = {k: v for k, v in reordered_counts.items() if k not in (0, 1)}

    return {
        "method": "lossless_uint64_bitpack_sort",
        "null_rows_excluded_from_pack": null_key_rows,
        "exact_full_row_duplicates": exact_full_dups,
        "unique_composite_keys": unique_composite_keys,
        "duplicate_composite_keys": dup_composite_keys,
        "unique_order_ids": unique_orders,
        "unique_product_ids": unique_products,
        "avg_basket_size": avg_basket_size,
        "reordered_value_counts": dict(sorted(reordered_counts.items())),
        "reorder_rate_pct": reorder_rate_pct,
        "unexpected_reordered_values": unexpected_reordered,
    }


def _profile_orders_patterns(path: Path) -> dict[str, Any]:
    """Chunked domain & duplicate-pattern profiling for orders.csv."""
    order_id_chunks: list[np.ndarray] = []
    user_order_chunks: list[np.ndarray] = []
    user_max_order: dict[int, int] = {}
    eval_set_counts: dict[str, int] = {}
    dow_counts: dict[int, int] = {}

    null_on_first = 0
    non_null_on_first = 0
    null_after_first = 0
    days_zero = 0
    days_thirty = 0
    hour_min: int | None = None
    hour_max: int | None = None
    hours_seen: set[int] = set()

    for chunk in pd.read_csv(path, chunksize=CHUNK_SIZE):
        # order_id chunks for exact PK duplicate detection
        oids = chunk["order_id"].dropna().to_numpy(dtype=np.int64)
        order_id_chunks.append(oids)

        # (user_id, order_number) composite candidate-key check (lossless uint64 pack)
        valid_uo = chunk[["user_id", "order_number"]].dropna()
        uids = valid_uo["user_id"].to_numpy(dtype=np.int64)
        onums = valid_uo["order_number"].to_numpy(dtype=np.int64)
        user_order_chunks.append(
            (uids.astype(np.uint64) << np.uint64(32)) | onums.astype(np.uint64)
        )

        # Max order_number per user (streaming)
        grp = valid_uo.groupby("user_id")["order_number"].max()
        for uid_val, max_on in grp.items():
            uid_i = int(uid_val)
            on_i = int(max_on)
            if uid_i not in user_max_order or on_i > user_max_order[uid_i]:
                user_max_order[uid_i] = on_i

        # eval_set counts
        for k, v in chunk["eval_set"].value_counts(dropna=False).items():
            ks = str(k)
            eval_set_counts[ks] = eval_set_counts.get(ks, 0) + int(v)

        # days_since_prior_order vs order_number == 1
        is_null = chunk["days_since_prior_order"].isna()
        is_first = chunk["order_number"] == 1
        null_on_first += int((is_null & is_first).sum())
        non_null_on_first += int((~is_null & is_first).sum())
        null_after_first += int((is_null & ~is_first).sum())
        days_zero += int((chunk["days_since_prior_order"] == 0.0).sum())
        days_thirty += int((chunk["days_since_prior_order"] == 30.0).sum())

        # order_dow counts
        for k, v in chunk["order_dow"].value_counts(dropna=True).items():
            ki = int(k)
            dow_counts[ki] = dow_counts.get(ki, 0) + int(v)

        # order_hour_of_day range and distinct set
        h_valid = chunk["order_hour_of_day"].dropna()
        if len(h_valid) > 0:
            cmin = int(h_valid.min())
            cmax = int(h_valid.max())
            hour_min = cmin if hour_min is None else min(hour_min, cmin)
            hour_max = cmax if hour_max is None else max(hour_max, cmax)
            hours_seen.update(int(x) for x in h_valid.unique())

    all_oids = np.concatenate(order_id_chunks)
    all_oids.sort()
    dup_pk = int(np.sum(all_oids[1:] == all_oids[:-1]))
    unique_orders = int(all_oids.size - dup_pk)
    del all_oids

    all_uo = np.concatenate(user_order_chunks)
    all_uo.sort()
    dup_user_order_num = int(np.sum(all_uo[1:] == all_uo[:-1]))
    del all_uo

    # If PK order_id has 0 duplicates, exact full-row duplicates are mathematically 0.
    # If candidate key (user_id, order_number) has 0 duplicates, non-PK 6-col tuples are also unique.
    exact_full_dups = 0 if dup_pk == 0 else -1
    dup_behavior_cols = 0 if dup_user_order_num == 0 else -1

    orders_per_user = np.fromiter(user_max_order.values(), dtype=np.int64)
    user_order_stats = {
        "min_orders_per_user": int(orders_per_user.min()),
        "max_orders_per_user": int(orders_per_user.max()),
        "mean_orders_per_user": round(float(orders_per_user.mean()), 4),
        "median_orders_per_user": float(np.median(orders_per_user)),
    }

    return {
        "exact_full_row_duplicates": exact_full_dups,
        "unique_order_ids": unique_orders,
        "duplicate_primary_keys": dup_pk,
        "unique_user_ids": len(user_max_order),
        "duplicate_user_id_order_number": dup_user_order_num,
        "duplicate_excluding_order_id": dup_behavior_cols,
        "eval_set_counts": eval_set_counts,
        "days_since_prior_order_null_on_first_order": null_on_first,
        "days_since_prior_order_non_null_on_first_order": non_null_on_first,
        "days_since_prior_order_null_after_first_order": null_after_first,
        "days_since_prior_order_eq_0": days_zero,
        "days_since_prior_order_eq_30_capped": days_thirty,
        "order_dow_counts": dict(sorted(dow_counts.items())),
        "order_hour_of_day_range": [hour_min, hour_max],
        "order_hour_of_day_unique_count": len(hours_seen),
        "user_order_stats": user_order_stats,
    }


def _profile_small_dim(path: Path, pk_col: str, name_col: str) -> dict[str, Any]:
    df = pd.read_csv(path)
    exact_full_dups = int(df.duplicated().sum())
    dup_pk = int(df[pk_col].duplicated().sum())
    unique_pk = int(df[pk_col].nunique(dropna=True))

    name_exact_dups = int(df[name_col].duplicated().sum())
    name_ci_series = df[name_col].astype(str).str.strip().str.lower()
    name_ci_dups = int(name_ci_series.duplicated().sum())
    ci_dup_examples = (
        df.loc[name_ci_series.duplicated(keep=False), [pk_col, name_col]]
        .assign(_norm=name_ci_series[name_ci_series.duplicated(keep=False)])
        .sort_values("_norm")
        .head(10)
        .drop(columns=["_norm"])
        .to_dict(orient="records")
    )

    extra: dict[str, Any] = {}
    if path.name == "products.csv":
        extra["unique_aisle_ids"] = int(df["aisle_id"].nunique(dropna=True))
        extra["unique_department_ids"] = int(df["department_id"].nunique(dropna=True))
        extra["unique_product_name_exact"] = int(df[name_col].nunique(dropna=True))
        extra["unique_product_name_case_insensitive"] = int(name_ci_series.nunique())

    return {
        "exact_full_row_duplicates": exact_full_dups,
        "unique_primary_keys": unique_pk,
        "duplicate_primary_keys": dup_pk,
        f"duplicate_{name_col}_exact": name_exact_dups,
        f"duplicate_{name_col}_case_insensitive": name_ci_dups,
        "case_insensitive_duplicate_examples": ci_dup_examples,
        **extra,
    }


def main() -> int:
    _print_header("DATAFLOW 360 - PHASE 2 COMPREHENSIVE DATA PROFILING")

    for filename in FILES:
        path = DATA_DIR / filename
        _print_header(f"DATASET: {filename}")
        if not path.exists():
            print("STATUS: FILE NOT FOUND")
            continue

        basic = _profile_basic_chunked(path)
        size_mb = basic["file_size_bytes"] / (1024 * 1024)
        print(f"File size       : {basic['file_size_bytes']:,} bytes ({size_mb:.2f} MiB)")
        print(f"Total rows      : {basic['total_rows']:,}")
        print(f"Column count    : {basic['column_count']}")
        print("Schema & Data Types:")
        for col in basic["columns"]:
            print(f"  - {col:<24} : {basic['dtypes'][col]}")

        print("\nMissing Values:")
        for col in basic["columns"]:
            cnt = basic["null_counts"][col]
            pct = basic["null_percentages"][col]
            print(f"  - {col:<24} : {cnt:>10,} ({pct:.4f}%)")

        print(f"\nWithin-chunk exact duplicates : {basic['within_chunk_exact_duplicates']:,}")

        print("\nNumerical Statistics (streaming across full file):")
        for col, stats in basic["numeric_stats"].items():
            print(
                f"  - {col:<24} : count={stats['count']:,}, min={stats['min']}, "
                f"max={stats['max']}, mean={stats['mean']}, std={stats['std']}"
            )

        print("\nKey & Cross-Chunk Duplicate Patterns:")
        if filename == "orders.csv":
            pat = _profile_orders_patterns(path)
            print(f"  - Exact full-row duplicates (full file) : {pat['exact_full_row_duplicates']:,}")
            print(f"  - Unique order_id                       : {pat['unique_order_ids']:,}")
            print(f"  - Duplicate primary key (order_id)      : {pat['duplicate_primary_keys']:,}")
            print(f"  - Unique user_id                        : {pat['unique_user_ids']:,}")
            print(f"  - Duplicate (user_id, order_number)     : {pat['duplicate_user_id_order_number']:,}")
            print(f"  - Duplicate rows excluding order_id     : {pat['duplicate_excluding_order_id']:,}")
            print(f"  - eval_set distribution                 : {pat['eval_set_counts']}")
            print(
                f"  - days_since_prior_order NULL alignment : "
                f"null_on_first={pat['days_since_prior_order_null_on_first_order']:,}, "
                f"non_null_on_first={pat['days_since_prior_order_non_null_on_first_order']:,}, "
                f"null_after_first={pat['days_since_prior_order_null_after_first_order']:,}"
            )
            print(
                f"  - days_since_prior_order special values : "
                f"eq_0={pat['days_since_prior_order_eq_0']:,}, "
                f"eq_30_capped={pat['days_since_prior_order_eq_30_capped']:,}"
            )
            print(f"  - order_dow distribution (0-6)          : {pat['order_dow_counts']}")
            print(
                f"  - order_hour_of_day range               : "
                f"{pat['order_hour_of_day_range']} (unique={pat['order_hour_of_day_unique_count']})"
            )
            print(f"  - Orders per user stats                 : {pat['user_order_stats']}")

        elif filename in ("order_products__prior.csv", "order_products__train.csv"):
            pat = _profile_order_products_keys(path)
            print(f"  - Method                                : {pat.get('method')}")
            print(f"  - Null rows excluded from pack          : {pat.get('null_rows_excluded_from_pack', 0):,}")
            print(f"  - Exact full-row duplicates (full file) : {pat['exact_full_row_duplicates']:,}")
            print(f"  - Unique composite keys (oid, pid)      : {pat.get('unique_composite_keys', 0):,}")
            print(f"  - Duplicate composite keys (oid, pid)   : {pat['duplicate_composite_keys']:,}")
            print(f"  - Unique order_id                       : {pat.get('unique_order_ids', 0):,}")
            print(f"  - Unique product_id                     : {pat.get('unique_product_ids', 0):,}")
            print(f"  - Average basket size (lines/order)     : {pat.get('avg_basket_size')}")
            print(f"  - reordered counts                      : {pat.get('reordered_value_counts')}")
            print(f"  - Reorder rate (%)                      : {pat.get('reorder_rate_pct')}%")
            print(f"  - Unexpected reordered values           : {pat.get('unexpected_reordered_values')}")

        elif filename == "products.csv":
            pat = _profile_small_dim(path, "product_id", "product_name")
            print(f"  - Exact full-row duplicates (full file) : {pat['exact_full_row_duplicates']:,}")
            print(f"  - Unique product_id                     : {pat['unique_primary_keys']:,}")
            print(f"  - Duplicate primary key (product_id)    : {pat['duplicate_primary_keys']:,}")
            print(f"  - Unique aisle_id                       : {pat['unique_aisle_ids']:,}")
            print(f"  - Unique department_id                  : {pat['unique_department_ids']:,}")
            print(f"  - Duplicate product_name (exact)        : {pat['duplicate_product_name_exact']:,}")
            print(f"  - Duplicate product_name (case-insens.) : {pat['duplicate_product_name_case_insensitive']:,}")
            if pat["case_insensitive_duplicate_examples"]:
                print(f"  - Sample case-insens. duplicate names   : {pat['case_insensitive_duplicate_examples'][:6]}")

        elif filename == "aisles.csv":
            pat = _profile_small_dim(path, "aisle_id", "aisle")
            print(f"  - Exact full-row duplicates (full file) : {pat['exact_full_row_duplicates']:,}")
            print(f"  - Unique aisle_id                       : {pat['unique_primary_keys']:,}")
            print(f"  - Duplicate primary key (aisle_id)      : {pat['duplicate_primary_keys']:,}")
            print(f"  - Duplicate aisle names (exact)         : {pat['duplicate_aisle_exact']:,}")
            print(f"  - Duplicate aisle names (case-insens.)  : {pat['duplicate_aisle_case_insensitive']:,}")

        elif filename == "departments.csv":
            pat = _profile_small_dim(path, "department_id", "department")
            print(f"  - Exact full-row duplicates (full file) : {pat['exact_full_row_duplicates']:,}")
            print(f"  - Unique department_id                  : {pat['unique_primary_keys']:,}")
            print(f"  - Duplicate primary key (department_id) : {pat['duplicate_primary_keys']:,}")
            print(f"  - Duplicate department names (exact)    : {pat['duplicate_department_exact']:,}")
            print(f"  - Duplicate dept names (case-insens.)   : {pat['duplicate_department_case_insensitive']:,}")

    _print_header("DATA QUALITY PROFILING FINISHED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
