"""Exercise the real SQL on a tiny fixture with withheld baskets and ties."""
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark import gold_transform as gold


class GoldRules(unittest.TestCase):
    def test_publish_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for label in ("first", "second", "broken"):
                stage = root / label
                (stage / "instacart").mkdir(parents=True)
                (stage / "instacart" / "marker").write_text(label)
                if label == "broken":
                    with self.assertRaises(OSError):
                        gold.publish(stage, root)
                else:
                    (stage / "gold_summary.json").write_text(label)
                    gold.publish(stage, root)
            self.assertEqual((root / "instacart/marker").read_text(), "second")
            self.assertEqual((root / "gold_summary.json").read_text(), "second")

    def test_small_snapshot(self):
        with tempfile.TemporaryDirectory(dir=gold.GOLD) as tmp:
            root = Path(tmp)
            orders = dict(order_id=[1,2,3], user_id=[1,1,2], eval_set=["prior","test","train"],
                          order_number=[1,2,1], order_dow=[4,3,2], order_hour_of_day=[13,9,9],
                          days_since_prior_order=[None,7.0,None])
            items = dict(order_id=[1,1,3], product_id=[1,2,2], reordered=[0,0,0], add_to_cart_order=[1,2,1])
            products = dict(product_id=[1,2,3], product_name=["a","b","c"], department_id=[1,1,2],
                            department=["one","one","two"], aisle_id=[1,1,1], aisle=["a"]*3)
            tables = dict(orders=orders, order_products=items, products=products,
                          products_enriched=products, order_products_enriched=dict(**items, department_id=[1]*3),
                          departments=dict(department_id=[1,2],department=["one","two"]),
                          aisles=dict(aisle_id=[1]))
            meta = dict(run_id="test", datasets={})
            for name, data in tables.items():
                path = root / "instacart" / name
                path.mkdir(parents=True)
                table = pa.table(data)
                pq.write_table(table, path / "part.parquet")
                types = {"int64":"bigint","string":"string","double":"double"}
                meta["datasets"][name] = dict(rows=len(table),
                    schema={f.name: types[str(f.type)] for f in table.schema})
            with patch.object(gold,"SILVER",root), patch.dict(os.environ,{"SPARK_LOCAL_DIRS": str(gold.GOLD/"scratch")}):
                spark = gold.session()
                try:
                    spark.conf.set("spark.sql.shuffle.partitions","2")
                    gold.build(spark, root / "out", meta)
                finally:
                    spark.stop()

            def rows(name, key):
                data = pq.read_table(root / "out/instacart" / ("gold_" + name))
                return {r[key]:r for r in data.to_pylist()}

            self.assertIsNone(rows("order_summary","order_id")[2]["basket_size"])
            self.assertIsNone(rows("product_performance","product_id")[3]["reorder_rate"])
            dept = rows("department_performance","department_id")
            self.assertEqual(dept[1]["distinct_orders"], 2)
            self.assertIsNone(dept[2]["reorder_rate"])
            user = rows("customer_ordering","user_id")[1]
            self.assertEqual(user["preferred_order_hour"], 9)
            self.assertEqual(user["preferred_order_dow"], 3)
            self.assertEqual(rows("kpi_summary","silver_run_id")["test"]["avg_basket_size"], 1.5)


if __name__ == "__main__":
    unittest.main(verbosity=2)
