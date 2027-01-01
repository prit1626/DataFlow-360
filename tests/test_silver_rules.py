"""Small Spark checks using synthetic records and isolated temporary paths."""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark import silver_transform as silver


class RuleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = silver.session()
        cls.spark.conf.set("spark.sql.shuffle.partitions", "2")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_duplicate_and_null_keys_fail(self):
        for expression in ("1", "CAST(NULL AS INT)"):
            df = self.spark.range(2).selectExpr(expression + " AS product_id")
            with self.assertRaises(ValueError):
                silver.validate(df, "products", 2)

    def test_invalid_order(self):
        df = self.spark.sql("""SELECT 1 AS order_id, 1 AS order_number, 'train' AS eval_set,
                            0 AS order_dow, 24 AS order_hour_of_day, 0 AS days_since_prior_order""")
        with self.assertRaises(ValueError):
            silver.validate(df, "orders", 1)

    def test_invalid_line(self):
        df = self.spark.sql("""SELECT 1 AS order_id, 2 AS product_id, 1 AS add_to_cart_order,
                            2 AS reordered, 'prior' AS source_set, 'train' AS eval_set,
                            'order_products__prior.csv' AS _source_file""")
        with self.assertRaises(ValueError):
            silver.validate(df, "order_products", 1)

    def test_repeat_publish_and_rollback(self):
        with tempfile.TemporaryDirectory(dir=silver.SILVER) as tmp:
            root = Path(tmp)
            with patch.object(silver, "SILVER", root):
                df = self.spark.range(3).selectExpr("id + 1 AS aisle_id")
                for attempt in ("one", "two", "broken"):
                    stage = root / attempt
                    silver.write(df, stage / "instacart/aisles")
                    if attempt == "broken":
                        with self.assertRaises(OSError):
                            silver.publish(stage)
                    else:
                        (stage / "silver_summary.json").write_text(attempt)
                        silver.publish(stage)
                    output = silver.read(self.spark, root / "instacart/aisles")
                    self.assertEqual(silver.validate(output, "aisles", 3)["rows"], 3)
                self.assertEqual((root / "silver_summary.json").read_text(), "two")


if __name__ == "__main__":
    unittest.main(verbosity=2)
