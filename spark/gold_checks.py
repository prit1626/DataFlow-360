"""Independent, bounded-memory reconciliation of staged or published Gold."""
import json
import numpy as np
import pyarrow.parquet as pq


def check(condition, message):
    if not condition:
        raise ValueError(message)


def verify(root, silver):
    base = root / "instacart"
    src = silver / "instacart"
    meta = json.loads((silver / "silver_summary.json").read_text(encoding="utf-8-sig"))

    def table(name):
        return pq.read_table(base / ("gold_" + name))

    k = table("kpi_summary").to_pylist()[0]
    check(k["silver_run_id"] == meta["run_id"], "Wrong source snapshot")
    orders = pq.read_table(src / "orders", columns=["order_id", "user_id", "order_dow",
                           "order_hour_of_day", "eval_set", "order_number", "days_since_prior_order"])
    oid = orders["order_id"].to_numpy()
    check(oid.min() > 0 and oid.max() <= 2 * len(oid), "Expected dense Instacart order IDs")
    products = pq.read_table(src / "products", columns=["product_id","department_id"])
    pid = products["product_id"].to_numpy()
    check(pid.min() > 0 and pid.max() <= 2 * len(pid), "Expected dense product IDs")
    sizes = np.zeros(oid.max()+1, dtype=np.int64)
    repeats = np.zeros_like(sizes)
    demand = np.zeros(pid.max()+1, dtype=np.int64)
    again = np.zeros_like(demand)
    for path in (src / "order_products").glob("*.parquet"):
        for batch in pq.ParquetFile(path).iter_batches(batch_size=262144,
                                                       columns=["order_id","product_id","reordered"]):
            ids, prods, flags = [a.to_numpy() for a in batch.columns]
            np.add.at(sizes, ids, 1)
            np.add.at(repeats, ids, flags)
            demand += np.bincount(prods, minlength=len(demand))
            again += np.bincount(prods[flags == 1], minlength=len(again))
    lines, rep = int(sizes.sum()), int(repeats.sum())
    observed = sizes[oid] > 0
    import pyarrow.compute as pc
    check(np.array_equal(observed, pc.not_equal(orders["eval_set"], "test").to_numpy()),
          "Withheld baskets mismatch")
    gold = table("order_summary")
    ids = gold["order_id"].to_numpy()
    check(np.array_equal(np.sort(ids), np.sort(oid)), "Order IDs")
    for key, values in [("basket_size", sizes), ("reordered_items", repeats),
                        ("non_reordered_items", sizes-repeats)]:
        check(np.array_equal(gold[key].fill_null(-1).to_numpy(),
                             np.where(sizes[ids]>0, values[ids], -1)), key)
    check(np.array_equal(gold["has_observed_items"].to_numpy(), sizes[ids]>0), "Basket flag")
    check(np.allclose(gold["basket_reorder_rate"].to_numpy(),
                      repeats[ids]/np.where(sizes[ids]>0,sizes[ids],np.nan), equal_nan=True), "Basket rates")
    del gold
    p = table("product_performance")
    ids = p["product_id"].to_numpy()
    check(np.array_equal(np.sort(ids), np.sort(pid)), "Product IDs")
    check(np.array_equal(p["total_order_lines"].to_numpy(), demand[ids]) and
          np.array_equal(p["reorder_count"].to_numpy(), again[ids]), "Product totals")
    ranking = pid[np.lexsort((pid,-demand[pid]))]
    check(np.array_equal(ids[np.argsort(p["product_rank"].to_numpy())], ranking), "Ranks")
    customers = np.unique(orders["user_id"].to_numpy())
    hours = np.bincount(orders["order_hour_of_day"].to_numpy())
    days = np.bincount(orders["order_dow"].to_numpy())
    expect = dict(total_customers=len(customers), total_orders=len(oid),
                  total_observed_orders=int(observed.sum()), total_test_orders=int((~observed).sum()),
                  total_products=len(pid), total_purchased_products=int(np.count_nonzero(demand)),
                  total_departments=meta["datasets"]["departments"]["rows"],
                  total_aisles=meta["datasets"]["aisles"]["rows"], total_order_lines=lines,
                  total_reordered_lines=rep, peak_order_hour=int(hours.argmax()),
                  peak_order_dow=int(days.argmax()), top_product_id=int(ranking[0]))
    for key, value in expect.items():
        check(k[key] == value, key)
    for key, value in [("avg_basket_size", lines/observed.sum()), ("overall_reorder_rate", rep/lines),
                       ("avg_orders_per_customer", len(oid)/len(customers)),
                       ("avg_recorded_days_between_orders", np.nanmean(orders["days_since_prior_order"].to_numpy()))]:
        check(np.isclose(k[key], value), key)

    for name, column in [("product_performance","reorder_count"), ("department_performance","reorder_count"),
                         ("reorder_analysis","reordered_lines"), ("order_time_analysis","reorder_count"),
                         ("customer_ordering","total_reordered_lines")]:
        t = table(name)
        counts = t["total_order_lines"].to_numpy()
        r = t[column].to_numpy()
        check(counts.sum() == lines and r.sum() == rep and np.all((r >= 0) & (r <= counts)), name)
        check(np.allclose(t["reorder_rate"].to_numpy(), r/np.where(counts>0, counts, np.nan),
                          equal_nan=True), name + " rates")
        if "total_orders" in t.column_names:
            check(t["total_orders"].to_numpy().sum() == len(oid), name + " orders")
        if "observed_orders" in t.column_names:
            check(t["observed_orders"].to_numpy().sum() == observed.sum(), name + " observed")
        if name == "department_performance":
            check(len(t) == expect["total_departments"] and
                  np.allclose(t["demand_share"].to_numpy(), counts/lines), "Department share")
        if name == "customer_ordering":
            check(np.array_equal(np.sort(t["user_id"].to_numpy()), customers), "Customer IDs")
        if name == "order_time_analysis":
            check(len(t) <= 168 and np.allclose(t["order_share"].to_numpy(),
                  t["total_orders"].to_numpy()/len(oid)), "Time share")
    return expect
