"""Build a local Gold snapshot from the active Silver manifest."""
import json
import os
import time
import uuid
from datetime import datetime, timezone

if __package__:
    from .silver_transform import ROOT, SILVER, session, read, write, require
else:
    from silver_transform import ROOT, SILVER, session, read, write, require

GOLD = ROOT / "data/gold"
KEYS = {
    "order_summary": "order_id",
    "product_performance": "product_id",
    "department_performance": "department_id",
    "reorder_analysis": "order_number",
    "order_time_analysis": "order_dow,order_hour_of_day",
    "customer_ordering": "user_id",
    "kpi_summary": "silver_run_id",
}


def source():
    report = json.loads((SILVER / "silver_summary.json").read_text(encoding="utf-8-sig"))
    tables = report["datasets"]
    base = SILVER / "instacart"
    require(report["status"] == "SUCCESS" and len(tables) == 7, "Invalid Silver report")
    for name, ds in tables.items():
        files = {p.name: p.stat().st_size for p in (base / name).glob("*.parquet")}
        require(files and files == ds["files"] and ds["rows"] == ds["unique_keys"]
                and ds["invalid_rows"] == 0, f"Invalid Silver input {name}")
    return report


def build(spark, stage, silver):
    stats = {}
    for name, meta in silver["datasets"].items():
        df = read(spark, SILVER / "instacart" / name)
        require(dict(df.dtypes) == meta["schema"] and df.count() == meta["rows"], name)
        df.createOrReplaceTempView(name)
    print("Verified Silver", silver["run_id"], flush=True)

    def save(name, sql):
        print("Building", name, flush=True)
        path = stage / "instacart" / ("gold_" + name)
        frame = spark.sql(sql)
        n = write(frame, path)
        saved = read(spark, path)
        saved.createOrReplaceTempView(name)
        key = KEYS[name]
        check = spark.sql(f"SELECT count(*), count(distinct {key}) FROM {name}").first()
        require(n > 0 and n == check[0] == check[1] and frame.dtypes == saved.dtypes,
                f"Invalid grain or schema for {name}")
        stats["gold_" + name] = dict(rows=n, key=key, schema=dict(saved.dtypes),
                                      files={p.name: p.stat().st_size for p in path.glob("*.parquet")})
        print("PASS", name, n, flush=True)

    save("order_summary", """
        WITH baskets AS (
          SELECT order_id, count(*) basket_size, sum(reordered) reordered_items
          FROM order_products GROUP BY order_id
        )
        SELECT order_id, user_id, eval_set, order_number, order_dow, order_hour_of_day,
               days_since_prior_order, basket_size, reordered_items,
               basket_size - reordered_items non_reordered_items,
               try_divide(reordered_items,basket_size) basket_reorder_rate,
               basket_size IS NOT NULL has_observed_items
        FROM orders LEFT JOIN baskets USING(order_id)
    """)
    save("product_performance", """
        WITH demand AS (
          SELECT product_id, count(*) total_order_lines, sum(reordered) reorder_count,
                 avg(add_to_cart_order) avg_cart_position
          FROM order_products GROUP BY product_id
        ), catalog AS (
          SELECT product_id, product_name, aisle_id, aisle, department_id, department,
                 coalesce(total_order_lines,0) total_order_lines,
                 coalesce(reorder_count,0) reorder_count, avg_cart_position
          FROM products_enriched LEFT JOIN demand USING(product_id)
        )
        SELECT *, total_order_lines distinct_orders,
               total_order_lines - reorder_count non_reorder_count,
               try_divide(reorder_count,total_order_lines) reorder_rate,
               row_number() OVER (ORDER BY total_order_lines DESC, product_id) product_rank,
               row_number() OVER (PARTITION BY department_id
                                  ORDER BY total_order_lines DESC, product_id) department_rank
        FROM catalog
    """)
    save("department_performance", """
        WITH catalog AS (
          SELECT department_id, count(*) catalog_product_count,
                 count_if(total_order_lines > 0) distinct_products_purchased,
                 sum(total_order_lines) total_order_lines, sum(reorder_count) reorder_count
          FROM product_performance GROUP BY department_id
        ), reach AS (
          SELECT department_id, count(distinct order_id) distinct_orders
          FROM order_products_enriched GROUP BY department_id
        )
        SELECT department_id, department, coalesce(catalog_product_count,0) catalog_product_count,
               coalesce(distinct_products_purchased,0) distinct_products_purchased,
               coalesce(total_order_lines,0) total_order_lines, coalesce(reorder_count,0) reorder_count,
               coalesce(distinct_orders,0) distinct_orders,
               try_divide(reorder_count,total_order_lines) reorder_rate,
               try_divide(coalesce(total_order_lines,0),sum(total_order_lines) OVER ()) demand_share,
               row_number() OVER (ORDER BY coalesce(total_order_lines,0) DESC, department_id) department_rank
        FROM departments LEFT JOIN catalog USING(department_id) LEFT JOIN reach USING(department_id)
    """)
    save("reorder_analysis", """
        SELECT order_number, count(*) observed_orders, sum(basket_size) total_order_lines,
               sum(reordered_items) reordered_lines, sum(non_reordered_items) non_reordered_lines,
               sum(reordered_items)/sum(basket_size) reorder_rate, avg(basket_size) avg_basket_size,
               count_if(reordered_items > 0) orders_with_reorders,
               count_if(reordered_items > 0)/count(*) orders_with_reorders_rate
        FROM order_summary WHERE has_observed_items GROUP BY order_number
    """)
    save("order_time_analysis", """
        SELECT order_dow, order_hour_of_day, count(*) total_orders,
               count(basket_size) observed_orders, count(distinct user_id) unique_customers,
               coalesce(sum(basket_size),0) total_order_lines, avg(basket_size) avg_basket_size,
               coalesce(sum(reordered_items),0) reorder_count,
               try_divide(sum(reordered_items),sum(basket_size)) reorder_rate,
               count(*)/sum(count(*)) OVER () order_share
        FROM order_summary GROUP BY order_dow, order_hour_of_day
    """)
    save("customer_ordering", """
        SELECT user_id, count(*) total_orders, count(basket_size) observed_orders,
               coalesce(sum(basket_size),0) total_order_lines, avg(basket_size) avg_basket_size,
               coalesce(sum(reordered_items),0) total_reordered_lines,
               try_divide(sum(reordered_items),sum(basket_size)) reorder_rate,
               avg(days_since_prior_order) avg_recorded_days_between_orders,
               max(order_number) max_order_number, mode(order_hour_of_day,true) preferred_order_hour,
               mode(order_dow,true) preferred_order_dow
        FROM order_summary GROUP BY user_id
    """)
    spark.sql("SELECT :run AS silver_run_id", args={"run": silver["run_id"]}).createOrReplaceTempView("snapshot_id")
    save("kpi_summary", """
        SELECT silver_run_id, count(distinct user_id) total_customers, count(*) total_orders,
               count(basket_size) total_observed_orders, count_if(eval_set='test') total_test_orders,
               (SELECT count(*) FROM products) total_products,
               (SELECT count_if(total_order_lines>0) FROM product_performance) total_purchased_products,
               (SELECT count(*) FROM departments) total_departments, (SELECT count(*) FROM aisles) total_aisles,
               sum(basket_size) total_order_lines, sum(reordered_items) total_reordered_lines,
               try_divide(sum(reordered_items),sum(basket_size)) overall_reorder_rate,
               avg(basket_size) avg_basket_size, count(*)/count(distinct user_id) avg_orders_per_customer,
               avg(days_since_prior_order) avg_recorded_days_between_orders,
               (SELECT order_hour_of_day FROM order_time_analysis GROUP BY order_hour_of_day
                ORDER BY sum(total_orders) DESC, order_hour_of_day LIMIT 1) peak_order_hour,
               (SELECT order_dow FROM order_time_analysis GROUP BY order_dow
                ORDER BY sum(total_orders) DESC, order_dow LIMIT 1) peak_order_dow,
               (SELECT product_id FROM product_performance WHERE product_rank=1) top_product_id,
               (SELECT department_id FROM department_performance WHERE department_rank=1) top_department_id,
               current_timestamp() gold_generated_at
        FROM order_summary CROSS JOIN snapshot_id GROUP BY silver_run_id
    """)
    return stats


def publish(stage, root=GOLD):
    backup = root / ("backup-" + stage.name)
    old, new = [], []
    try:
        for name in ("instacart", "gold_summary.json"):
            target = root / name
            if target.exists():
                backup.mkdir(exist_ok=True)
                target.rename(backup / name)
                old.append(name)
            (stage / name).rename(target)
            new.append(name)
    except Exception:
        for name in reversed(new):
            (root / name).rename(stage / name)
        for name in old:
            (backup / name).rename(root / name)
        raise
    stage.rmdir()


def main():
    start = time.monotonic()
    silver = source()
    stage = GOLD / ("run-" + uuid.uuid4().hex)
    stage.mkdir(parents=True)
    os.environ["SPARK_LOCAL_DIRS"] = str(GOLD / "scratch")
    spark = session()
    try:
        stats = build(spark, stage, silver)
    finally:
        spark.stop()
    if __package__:
        from .gold_checks import verify
    else:
        from gold_checks import verify
    checks = verify(stage, SILVER)
    require(source() == silver, "Silver changed during build")
    report = dict(status="SUCCESS", run_id=stage.name, silver_run_id=silver["run_id"],
                  datasets=stats, checks=checks, duration_seconds=round(time.monotonic()-start, 2),
                  timestamp=datetime.now(timezone.utc).isoformat())
    (stage / "gold_summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    publish(stage)
    print("SUCCESS", report["run_id"], checks)


if __name__ == "__main__":
    main()
