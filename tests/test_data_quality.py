"""Independent checks on published Silver data. No writes or cloud access."""
import json
import unittest
from unittest.mock import Mock
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

DATA = Path(__file__).resolve().parents[1] / "data"
BASE = DATA / "silver/instacart"


sys.path.insert(0, str(DATA.parent))
from spark.upload_silver import upload


class SilverQuality(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = json.loads((BASE.parent / "silver_summary.json").read_text())
        cls.bronze = json.loads((DATA / "bronze/ingestion_summary.json").read_text(encoding="utf-8-sig"))

    def test_upload_policy_and_manifest(self):
        client = Mock()
        flags = ["BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"]
        config = dict.fromkeys(flags, False)
        client.get_public_access_block.return_value = {"PublicAccessBlockConfiguration": config}
        with self.assertRaises(ValueError):
            upload(client, "test")
        client.upload_file.assert_not_called()
        config.update(dict.fromkeys(flags, True))
        def size(**kwargs):
            path = Path(client.upload_file.call_args.args[0])
            return {"ContentLength": path.stat().st_size}
        client.head_object.side_effect = size
        self.assertEqual(upload(client, "test"), len(list(BASE.rglob("*.parquet"))) + 1)
        self.assertTrue(client.upload_file.call_args.args[2].endswith("silver_summary.json"))

    def test_manifest(self):
        self.assertEqual(self.report["bronze_run"], self.bronze["run_id"])
        counts = {x["dataset_name"]: x["bronze_row_count"] for x in self.bronze["datasets"]}
        self.assertEqual(counts, self.report["input_rows"])
        total = counts.pop("order_products__prior") + counts.pop("order_products__train")
        counts.update(order_products=total, order_products_enriched=total,
                      products_enriched=counts["products"])
        self.assertEqual(set(counts), {d.name for d in BASE.iterdir()})
        self.assertEqual(set(counts), set(self.report["datasets"]))
        for name, expected in counts.items():
            stats = self.report["datasets"][name]
            files = list((BASE / name).glob("*.parquet"))
            self.assertEqual(stats["files"], {p.name: p.stat().st_size for p in files})
            self.assertEqual(expected, sum(pq.read_metadata(p).num_rows for p in files))
            self.assertEqual((stats["rows"], stats["unique_keys"], stats["invalid_rows"]),
                             (expected, expected, 0))
            for path in files:
                schema = pq.read_schema(path)
                self.assertEqual(schema.names, list(stats["schema"]))
                for field in schema:
                    if field.name.endswith("_id"):
                        self.assertEqual(field.type, pa.int32())

    def test_first_orders(self):
        orders = pq.read_table(BASE / "orders", columns=["order_number", "days_since_prior_order"])
        missing = pc.is_null(orders["days_since_prior_order"])
        self.assertTrue(missing.equals(pc.equal(orders["order_number"], 1)))
        self.assertEqual(pc.sum(missing).as_py(), 206209)

    def compare_parent(self, child, parent, key, columns):
        indices = pc.index_in(child[key], value_set=parent[key])
        self.assertEqual(indices.null_count, 0, key)
        for col in columns:
            expected = pc.take(parent[col], indices)
            if isinstance(expected, pa.ChunkedArray):
                expected = expected.combine_chunks()
            self.assertTrue(child[col].equals(expected), col)

    def test_enrichment(self):
        products = pq.read_table(BASE / "products_enriched").combine_chunks().to_batches()[0]
        self.compare_parent(products, pq.read_table(BASE / "products"), "product_id",
                            ["product_name", "department_id", "aisle_id"])
        for key, label in [("aisle_id", "aisle"), ("department_id", "department")]:
            self.compare_parent(products, pq.read_table(BASE / (label + "s")), key, [label])
        orders = pq.read_table(BASE / "orders", columns=["order_id", "user_id", "eval_set"])
        # Sort once so order_id - 1 maps directly to a parent row for this snapshot.
        orders = orders.sort_by("order_id").combine_chunks().to_batches()[0]
        splits = {"prior": 0, "train": 0}
        for path in (BASE / "order_products_enriched").glob("*.parquet"):
            for batch in pq.ParquetFile(path).iter_batches(batch_size=131072):
                self.compare_parent(batch, products, "product_id",
                                    ["product_name", "aisle_id", "department_id", "aisle", "department"])
                indices = pc.subtract(batch["order_id"], 1)
                for col in ("order_id", "user_id", "eval_set"):
                    self.assertTrue(batch[col].equals(pc.take(orders[col], indices)), col)
                self.assertTrue(batch["source_set"].equals(batch["eval_set"]))
                for split in splits:
                    splits[split] += pc.sum(pc.equal(batch["source_set"], split)).as_py()
        for split, rows in splits.items():
            self.assertEqual(rows, self.report["input_rows"]["order_products__" + split])


if __name__ == "__main__":
    unittest.main(verbosity=2)
