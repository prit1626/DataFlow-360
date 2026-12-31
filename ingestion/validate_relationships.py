"""
DataFlow 360 - Phase 2 (Step 6.2)
Referential Integrity, Foreign-Key, and Key-Level Relationship Validation.

Validates:
- Primary keys (with explicit null checks):
    * orders.csv (order_id)
    * products.csv (product_id)
    * aisles.csv (aisle_id)
    * departments.csv (department_id)
- Composite primary keys (chunked, memory-efficient):
    * order_products__prior.csv (order_id, product_id)
    * order_products__train.csv (order_id, product_id)
- Foreign-key relationships:
    * orders.order_id -> order_products__prior.order_id
    * orders.order_id -> order_products__train.order_id
    * products.product_id -> order_products__prior.product_id
    * products.product_id -> order_products__train.product_id
    * aisles.aisle_id -> products.aisle_id
    * departments.department_id -> products.department_id
- Cross-table integrity checks:
    * eval_set alignment between orders.csv and order_products__prior / __train
    * Overlap of order_id between prior and train order_products tables
    * Coverage (parent records with/without matching child records)
    * Orphan/invalid reference detection

Does NOT modify any source CSV files.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

DATA_DIR = Path("data/raw/instacart")
CHUNK_SIZE = 500_000


def _build_id_presence(
    values: np.ndarray, max_dense_id: int = 20_000_000
) -> tuple[np.ndarray, int, int]:
    """Return a compact lookup structure for integer IDs."""
    arr = np.asarray(values, dtype=np.int64)
    if arr.size == 0:
        return np.zeros(0, dtype=bool), 0, -1
    min_id = int(arr.min())
    max_id = int(arr.max())
    if min_id >= 0 and max_id <= max_dense_id:
        mask = np.zeros(max_id + 1, dtype=bool)
        mask[arr] = True
        return mask, min_id, max_id
    return np.unique(arr), min_id, max_id


def _check_membership(
    child_ids: np.ndarray,
    lookup: np.ndarray,
    min_id: int,
    max_id: int,
) -> np.ndarray:
    """Return boolean array indicating which child_ids exist in parent lookup."""
    arr = np.asarray(child_ids, dtype=np.int64)
    if lookup.dtype == bool:
        in_range = (arr >= 0) & (arr <= max_id)
        valid = np.zeros(arr.shape[0], dtype=bool)
        if np.any(in_range):
            valid[in_range] = lookup[arr[in_range]]
        return valid
    return np.isin(arr, lookup)


def _validate_single_pk(
    filename: str, pk_col: str, chunk_size: int = CHUNK_SIZE
) -> dict[str, Any]:
    path = DATA_DIR / filename
    total_rows = 0
    null_count = 0
    seen_chunks: list[np.ndarray] = []

    for chunk in pd.read_csv(path, usecols=[pk_col], chunksize=chunk_size):
        total_rows += len(chunk)
        s = chunk[pk_col]
        nulls = int(s.isna().sum())
        null_count += nulls
        valid = s.dropna()
        if len(valid) > 0:
            seen_chunks.append(valid.to_numpy(dtype=np.int64))

    if seen_chunks:
        all_ids = np.concatenate(seen_chunks)
        all_ids.sort()
        dup_count = int(np.sum(all_ids[1:] == all_ids[:-1]))
        unique_count = int(all_ids.size - dup_count)
        min_id = int(all_ids[0])
        max_id = int(all_ids[-1])
    else:
        dup_count = 0
        unique_count = 0
        min_id = None
        max_id = None

    status = "PASS" if (null_count == 0 and dup_count == 0 and total_rows > 0) else "FAIL"
    return {
        "file": filename,
        "primary_key": pk_col,
        "total_rows": total_rows,
        "null_keys": null_count,
        "unique_keys": unique_count,
        "duplicate_keys": dup_count,
        "min_id": min_id,
        "max_id": max_id,
        "status": status,
    }


def _validate_composite_pk(
    filename: str,
    key_cols: tuple[str, str] = ("order_id", "product_id"),
    chunk_size: int = CHUNK_SIZE,
) -> dict[str, Any]:
    """Chunked composite PK validation using lossless uint64 bit-packing when in range."""
    path = DATA_DIR / filename
    col_a, col_b = key_cols
    total_rows = 0
    null_a = 0
    null_b = 0
    null_any = 0
    packed_chunks: list[np.ndarray] = []
    use_fallback = False

    for chunk in pd.read_csv(path, usecols=[col_a, col_b], chunksize=chunk_size):
        total_rows += len(chunk)
        sa = chunk[col_a]
        sb = chunk[col_b]
        na = sa.isna()
        nb = sb.isna()
        null_a += int(na.sum())
        null_b += int(nb.sum())
        any_null = na | nb
        null_any += int(any_null.sum())

        valid = chunk.loc[~any_null]
        if len(valid) == 0:
            continue

        a_vals = valid[col_a].to_numpy(dtype=np.int64)
        b_vals = valid[col_b].to_numpy(dtype=np.int64)
        if (
            a_vals.min() < 0
            or b_vals.min() < 0
            or a_vals.max() > 0xFFFFFFFF
            or b_vals.max() > 0xFFFFFFFF
        ):
            use_fallback = True
            break

        packed = (a_vals.astype(np.uint64) << np.uint64(32)) | b_vals.astype(np.uint64)
        packed_chunks.append(packed)

    if use_fallback:
        # Exact fallback using Python set (only triggered if IDs exceed uint32).
        seen: set[tuple[int, int]] = set()
        total_rows = 0
        null_any = 0
        dup_count = 0
        for chunk in pd.read_csv(path, usecols=[col_a, col_b], chunksize=chunk_size):
            total_rows += len(chunk)
            valid = chunk.dropna(subset=[col_a, col_b])
            null_any += len(chunk) - len(valid)
            for a_val, b_val in zip(valid[col_a].astype(int), valid[col_b].astype(int)):
                key = (a_val, b_val)
                if key in seen:
                    dup_count += 1
                else:
                    seen.add(key)
        unique_count = len(seen)
        method = "python_set_fallback"
    else:
        if packed_chunks:
            all_keys = np.concatenate(packed_chunks)
            all_keys.sort()
            dup_count = int(np.sum(all_keys[1:] == all_keys[:-1]))
            unique_count = int(all_keys.size - dup_count)
        else:
            dup_count = 0
            unique_count = 0
        method = "uint64_bitpack_sort"

    status = "PASS" if (null_any == 0 and dup_count == 0 and total_rows > 0) else "FAIL"
    return {
        "file": filename,
        "composite_key": list(key_cols),
        "method": method,
        "total_rows": total_rows,
        "null_order_id": null_a,
        "null_product_id": null_b,
        "rows_with_any_null_key": null_any,
        "unique_composite_keys": unique_count,
        "duplicate_composite_keys": dup_count,
        "status": status,
    }


def _load_parent_table_keys(
    filename: str, cols: list[str], chunk_size: int = CHUNK_SIZE
) -> pd.DataFrame:
    path = DATA_DIR / filename
    frames = []
    for chunk in pd.read_csv(path, usecols=cols, chunksize=chunk_size):
        frames.append(chunk)
    return pd.concat(frames, ignore_index=True)


def _validate_fk_chunked(
    relationship_name: str,
    parent_file: str,
    parent_col: str,
    child_file: str,
    child_col: str,
    parent_lookup: np.ndarray,
    parent_min: int,
    parent_max: int,
    parent_unique_count: int,
    chunk_size: int = CHUNK_SIZE,
    track_distinct_children: bool = False,
) -> tuple[dict[str, Any], np.ndarray | None]:
    path = DATA_DIR / child_file
    total_rows = 0
    null_refs = 0
    valid_refs = 0
    invalid_refs = 0
    invalid_samples: set[int] = set()

    matched_parent_mask = (
        np.zeros(parent_lookup.shape[0], dtype=bool)
        if (track_distinct_children and parent_lookup.dtype == bool)
        else None
    )
    distinct_children_chunks: list[np.ndarray] = []

    for chunk in pd.read_csv(path, usecols=[child_col], chunksize=chunk_size):
        total_rows += len(chunk)
        s = chunk[child_col]
        na_mask = s.isna()
        n_null = int(na_mask.sum())
        null_refs += n_null

        valid_s = s.loc[~na_mask]
        if len(valid_s) == 0:
            continue

        ids = valid_s.to_numpy(dtype=np.int64)
        ok = _check_membership(ids, parent_lookup, parent_min, parent_max)
        n_ok = int(ok.sum())
        n_bad = int(ids.size - n_ok)
        valid_refs += n_ok
        invalid_refs += n_bad

        if n_bad > 0 and len(invalid_samples) < 10:
            for val in np.unique(ids[~ok])[: 10 - len(invalid_samples)]:
                invalid_samples.add(int(val))

        if matched_parent_mask is not None and n_ok > 0:
            matched_parent_mask[ids[ok]] = True
        elif track_distinct_children:
            distinct_children_chunks.append(np.unique(ids))

    if matched_parent_mask is not None:
        distinct_valid_parent_refs = int(matched_parent_mask.sum())
    elif distinct_children_chunks:
        all_distinct = np.unique(np.concatenate(distinct_children_chunks))
        ok_d = _check_membership(all_distinct, parent_lookup, parent_min, parent_max)
        distinct_valid_parent_refs = int(ok_d.sum())
    else:
        distinct_valid_parent_refs = 0

    unreferenced_parents = parent_unique_count - distinct_valid_parent_refs
    status = (
        "PASS"
        if (null_refs == 0 and invalid_refs == 0 and total_rows > 0)
        else "FAIL"
    )

    result = {
        "relationship": relationship_name,
        "parent_table": parent_file,
        "parent_key": parent_col,
        "child_table": child_file,
        "child_key": child_col,
        "total_records": total_rows,
        "valid_references": valid_refs,
        "invalid_references": invalid_refs,
        "null_references": null_refs,
        "parent_unique_keys": parent_unique_count,
        "referenced_parent_keys": distinct_valid_parent_refs,
        "unreferenced_parent_keys": unreferenced_parents,
        "orphan_sample_ids": sorted(invalid_samples),
        "status": status,
    }
    return result, matched_parent_mask


def _print_table_section(title: str) -> None:
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


def main() -> int:
    _print_table_section("DATAFLOW 360 - PHASE 2 RELATIONSHIP & KEY VALIDATION")

    # ------------------------------------------------------------------
    # 1. Verify required source files exist
    # ------------------------------------------------------------------
    required_files = [
        "orders.csv",
        "order_products__prior.csv",
        "order_products__train.csv",
        "products.csv",
        "aisles.csv",
        "departments.csv",
    ]
    missing_files = [f for f in required_files if not (DATA_DIR / f).exists()]
    if missing_files:
        print(f"ERROR: Missing required files in {DATA_DIR}: {missing_files}")
        return 1

    # ------------------------------------------------------------------
    # 2. Single-column Primary Key Validation (with explicit null checks)
    # ------------------------------------------------------------------
    _print_table_section("1. SINGLE-COLUMN PRIMARY KEY VALIDATION")
    pk_results = [
        _validate_single_pk("orders.csv", "order_id"),
        _validate_single_pk("products.csv", "product_id"),
        _validate_single_pk("aisles.csv", "aisle_id"),
        _validate_single_pk("departments.csv", "department_id"),
    ]
    for r in pk_results:
        print(
            f"  [{r['status']}] {r['file']} ({r['primary_key']}): "
            f"rows={r['total_rows']:,}, unique={r['unique_keys']:,}, "
            f"nulls={r['null_keys']:,}, duplicates={r['duplicate_keys']:,}, "
            f"range=[{r['min_id']:,}, {r['max_id']:,}]"
        )

    # ------------------------------------------------------------------
    # 3. Composite Primary Key Validation
    # ------------------------------------------------------------------
    _print_table_section("2. COMPOSITE PRIMARY KEY VALIDATION (order_id, product_id)")
    cpk_results = [
        _validate_composite_pk("order_products__prior.csv"),
        _validate_composite_pk("order_products__train.csv"),
    ]
    for r in cpk_results:
        print(
            f"  [{r['status']}] {r['file']}: "
            f"rows={r['total_rows']:,}, unique_pairs={r['unique_composite_keys']:,}, "
            f"null_order_id={r['null_order_id']:,}, null_product_id={r['null_product_id']:,}, "
            f"duplicates={r['duplicate_composite_keys']:,} (method={r['method']})"
        )

    # ------------------------------------------------------------------
    # 4. Build compact parent key lookup structures
    # ------------------------------------------------------------------
    orders_df = _load_parent_table_keys("orders.csv", ["order_id", "eval_set"])
    order_ids = orders_df["order_id"].dropna().to_numpy(dtype=np.int64)
    orders_lookup, orders_min, orders_max = _build_id_presence(order_ids)
    orders_unique_count = int(np.unique(order_ids).size)

    products_df = _load_parent_table_keys("products.csv", ["product_id"])
    product_ids = products_df["product_id"].dropna().to_numpy(dtype=np.int64)
    products_lookup, products_min, products_max = _build_id_presence(product_ids)
    products_unique_count = int(np.unique(product_ids).size)

    aisles_df = _load_parent_table_keys("aisles.csv", ["aisle_id"])
    aisle_ids = aisles_df["aisle_id"].dropna().to_numpy(dtype=np.int64)
    aisles_lookup, aisles_min, aisles_max = _build_id_presence(aisle_ids)
    aisles_unique_count = int(np.unique(aisle_ids).size)

    departments_df = _load_parent_table_keys("departments.csv", ["department_id"])
    department_ids = departments_df["department_id"].dropna().to_numpy(dtype=np.int64)
    departments_lookup, depts_min, depts_max = _build_id_presence(department_ids)
    departments_unique_count = int(np.unique(department_ids).size)

    # ------------------------------------------------------------------
    # 5. Foreign-Key Validation (Step 6.2)
    # ------------------------------------------------------------------
    _print_table_section("3. FOREIGN-KEY REFERENTIAL INTEGRITY VALIDATION")
    fk_results: list[dict[str, Any]] = []

    fk_prior_orders, prior_order_mask = _validate_fk_chunked(
        "orders.order_id -> order_products__prior.order_id",
        "orders.csv",
        "order_id",
        "order_products__prior.csv",
        "order_id",
        orders_lookup,
        orders_min,
        orders_max,
        orders_unique_count,
        track_distinct_children=True,
    )
    fk_results.append(fk_prior_orders)

    fk_train_orders, train_order_mask = _validate_fk_chunked(
        "orders.order_id -> order_products__train.order_id",
        "orders.csv",
        "order_id",
        "order_products__train.csv",
        "order_id",
        orders_lookup,
        orders_min,
        orders_max,
        orders_unique_count,
        track_distinct_children=True,
    )
    fk_results.append(fk_train_orders)

    fk_prior_products, prior_prod_mask = _validate_fk_chunked(
        "products.product_id -> order_products__prior.product_id",
        "products.csv",
        "product_id",
        "order_products__prior.csv",
        "product_id",
        products_lookup,
        products_min,
        products_max,
        products_unique_count,
        track_distinct_children=True,
    )
    fk_results.append(fk_prior_products)

    fk_train_products, train_prod_mask = _validate_fk_chunked(
        "products.product_id -> order_products__train.product_id",
        "products.csv",
        "product_id",
        "order_products__train.csv",
        "product_id",
        products_lookup,
        products_min,
        products_max,
        products_unique_count,
        track_distinct_children=True,
    )
    fk_results.append(fk_train_products)

    fk_products_aisles, _ = _validate_fk_chunked(
        "aisles.aisle_id -> products.aisle_id",
        "aisles.csv",
        "aisle_id",
        "products.csv",
        "aisle_id",
        aisles_lookup,
        aisles_min,
        aisles_max,
        aisles_unique_count,
        track_distinct_children=True,
    )
    fk_results.append(fk_products_aisles)

    fk_products_depts, _ = _validate_fk_chunked(
        "departments.department_id -> products.department_id",
        "departments.csv",
        "department_id",
        "products.csv",
        "department_id",
        departments_lookup,
        depts_min,
        depts_max,
        departments_unique_count,
        track_distinct_children=True,
    )
    fk_results.append(fk_products_depts)

    for r in fk_results:
        print(
            f"\n  [{r['status']}] {r['relationship']}\n"
            f"         Total records     : {r['total_records']:,}\n"
            f"         Valid references  : {r['valid_references']:,}\n"
            f"         Invalid (orphans) : {r['invalid_references']:,}\n"
            f"         Null references   : {r['null_references']:,}\n"
            f"         Parent coverage   : {r['referenced_parent_keys']:,} / "
            f"{r['parent_unique_keys']:,} "
            f"(unreferenced: {r['unreferenced_parent_keys']:,})"
        )
        if r["orphan_sample_ids"]:
            print(f"         Sample orphan IDs : {r['orphan_sample_ids']}")

    # ------------------------------------------------------------------
    # 6. Cross-Table eval_set & Disjointness Checks
    # ------------------------------------------------------------------
    _print_table_section("4. CROSS-TABLE eval_set & COVERAGE CHECKS")
    eval_checks: dict[str, Any] = {}
    if prior_order_mask is not None and train_order_mask is not None:
        overlap_orders = int(np.sum(prior_order_mask & train_order_mask))
        eval_counts = orders_df["eval_set"].value_counts(dropna=False).to_dict()
        eval_counts = {str(k): int(v) for k, v in eval_counts.items()}

        prior_order_ids_in_orders = orders_df.loc[
            orders_df["eval_set"] == "prior", "order_id"
        ].to_numpy(dtype=np.int64)
        train_order_ids_in_orders = orders_df.loc[
            orders_df["eval_set"] == "train", "order_id"
        ].to_numpy(dtype=np.int64)
        test_order_ids_in_orders = orders_df.loc[
            orders_df["eval_set"] == "test", "order_id"
        ].to_numpy(dtype=np.int64)

        prior_exact_match = int(np.sum(prior_order_mask[prior_order_ids_in_orders]))
        prior_missing = int(len(prior_order_ids_in_orders) - prior_exact_match)
        prior_wrong_eval = int(np.sum(prior_order_mask) - prior_exact_match)

        train_exact_match = int(np.sum(train_order_mask[train_order_ids_in_orders]))
        train_missing = int(len(train_order_ids_in_orders) - train_exact_match)
        train_wrong_eval = int(np.sum(train_order_mask) - train_exact_match)

        test_in_prior = int(np.sum(prior_order_mask[test_order_ids_in_orders]))
        test_in_train = int(np.sum(train_order_mask[test_order_ids_in_orders]))

        eval_checks = {
            "orders_eval_set_counts": eval_counts,
            "prior_train_order_id_overlap": overlap_orders,
            "prior_eval_orders_matched_in_prior_file": prior_exact_match,
            "prior_eval_orders_missing_line_items": prior_missing,
            "prior_file_orders_with_non_prior_eval_set": prior_wrong_eval,
            "train_eval_orders_matched_in_train_file": train_exact_match,
            "train_eval_orders_missing_line_items": train_missing,
            "train_file_orders_with_non_train_eval_set": train_wrong_eval,
            "test_eval_orders_in_prior_file": test_in_prior,
            "test_eval_orders_in_train_file": test_in_train,
        }

        print(f"  orders.eval_set counts              : {eval_counts}")
        print(f"  Overlap (prior vs train order_id)   : {overlap_orders:,}")
        print(
            f"  prior eval orders matched           : {prior_exact_match:,} / "
            f"{len(prior_order_ids_in_orders):,} (missing={prior_missing:,}, wrong_eval={prior_wrong_eval:,})"
        )
        print(
            f"  train eval orders matched           : {train_exact_match:,} / "
            f"{len(train_order_ids_in_orders):,} (missing={train_missing:,}, wrong_eval={train_wrong_eval:,})"
        )
        print(
            f"  test eval orders in prior/train     : prior={test_in_prior:,}, train={test_in_train:,}"
        )

    # Product coverage across both order_products tables combined
    if prior_prod_mask is not None and train_prod_mask is not None:
        any_prod_mask = prior_prod_mask | train_prod_mask
        products_ordered_any = int(np.sum(any_prod_mask))
        products_never_ordered = products_unique_count - products_ordered_any
        eval_checks["products_ordered_in_prior_or_train"] = products_ordered_any
        eval_checks["products_never_ordered_in_prior_or_train"] = products_never_ordered
        print(
            f"  Products ordered (prior U train)    : {products_ordered_any:,} / "
            f"{products_unique_count:,} (never ordered: {products_never_ordered:,})"
        )

    # ------------------------------------------------------------------
    # 7. Overall Status
    # ------------------------------------------------------------------
    all_checks = pk_results + cpk_results + fk_results
    all_passed = all(c["status"] == "PASS" for c in all_checks)
    overall_status = "PASS" if all_passed else "FAIL"

    _print_table_section(f"OVERALL VALIDATION STATUS: {overall_status}")
    summary_line = (
        f"Checks executed: {len(all_checks)} | "
        f"Passed: {sum(c['status'] == 'PASS' for c in all_checks)} | "
        f"Failed: {sum(c['status'] == 'FAIL' for c in all_checks)}"
    )
    print(f"  {summary_line}")

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
