"""Validate the active Gold snapshot and exercise the S3 client offline."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock

import pyarrow.parquet as pq
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from spark.gold_checks import verify
from spark.gold_transform import GOLD, SILVER, KEYS, source
from spark.upload_gold import upload, inventory


class GoldQuality(unittest.TestCase):
    def test_manifest(self):
        prefix, files = inventory(GOLD)
        self.assertTrue(prefix.startswith("gold/instacart/run-"))
        self.assertEqual({p.parent.name for p in files.values() if p.suffix == ".parquet"},
                         {"gold_" + name for name in KEYS})
        self.assertEqual(source()["status"], "SUCCESS")

    def test_reconciliation(self):
        verify(GOLD, SILVER)

    def test_time_cells_and_department_totals(self):
        import numpy as np
        base = GOLD / "instacart"
        def values(table, name):
            return table[name].to_numpy()
        def slots(table):
            return values(table, "order_dow") * 24 + values(table, "order_hour_of_day")
        times = pq.read_table(base / "gold_order_time_analysis")
        orders = pq.read_table(SILVER / "instacart/orders", columns=["order_dow","order_hour_of_day"])
        self.assertTrue(np.array_equal(np.bincount(slots(orders))[slots(times)], values(times,"total_orders")))
        products = pq.read_table(base / "gold_product_performance")
        dept = pq.read_table(base / "gold_department_performance")
        totals = np.bincount(values(products,"department_id"), weights=values(products,"total_order_lines"))
        self.assertTrue(np.array_equal(totals[values(dept,"department_id")], values(dept,"total_order_lines")))

    def test_private_resumable_upload(self):
        client = Mock()
        config = {}
        client.get_public_access_block.return_value = {"PublicAccessBlockConfiguration": config}
        with self.assertRaises(ValueError):
            upload(client, "fake")
        client.put_object.assert_not_called()
        config.update(BlockPublicAcls=True, IgnorePublicAcls=True,
                      BlockPublicPolicy=True, RestrictPublicBuckets=True)
        saved = {}

        def head(Key, **kwargs):
            if Key not in saved:
                raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
            return saved[Key]

        def put(Key, Body, ChecksumSHA256, **kwargs):
            saved[Key] = dict(ContentLength=Path(Body.name).stat().st_size, ChecksumSHA256=ChecksumSHA256)

        client.head_object.side_effect = head
        client.put_object.side_effect = put
        n = upload(client, "fake")
        self.assertTrue(list(saved)[-1].endswith("_metadata/gold_summary.json"))
        self.assertEqual(upload(client, "fake"), n)
        self.assertEqual(client.put_object.call_count, n)


if __name__ == "__main__":
    unittest.main(verbosity=2)
