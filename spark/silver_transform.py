"""Local PySpark Silver pipeline. Run from the project root."""
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.pandas.serializers import ArrowStreamSerializer
from pyspark.serializers import read_int, UTF8Deserializer
from pyspark.util import _load_from_socket

ROOT = Path(__file__).resolve().parents[1]
BRONZE = ROOT / "data/bronze"
SILVER = ROOT / "data/silver"
META = "_source_file _ingestion_timestamp _ingestion_date".split()
LINE = "order_id product_id add_to_cart_order reordered"
FIELDS = {
    "aisles": "aisle_id aisle",
    "departments": "department_id department",
    "products": "product_id product_name aisle_id department_id",
    "orders": "order_id user_id eval_set order_number order_dow order_hour_of_day days_since_prior_order",
    "order_products__prior": LINE,
    "order_products__train": LINE,
}
TEXT = {"aisle", "department", "product_name", "eval_set", "source_set"}
GAP = "days_since_prior_order"


def session():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_DIRS", str(SILVER / "scratch"))
    spark = (SparkSession.builder.master("local[2]").appName("DataFlow Silver")
             .config("spark.driver.memory", "3g")
             .config("spark.driver.maxResultSize", "1500m")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "64")
             .config("spark.sql.files.maxPartitionBytes", "4m")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "65536")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read(spark, directory):
    paths = sorted(p.as_uri() for p in directory.resolve().glob("*.parquet"))
    require(paths, f"No Parquet in {directory}")
    return spark.read.parquet(*paths)


class UnorderedBatches(ArrowStreamSerializer):
    """Stream Spark 4.3 Arrow results without buffering for row ordering."""
    def load_stream(self, stream):
        count = 0
        for batch in super().load_stream(stream):
            count += 1
            yield batch
        size = read_int(stream)
        if size == -1:
            raise RuntimeError(UTF8Deserializer().loads(stream))
        require(size == count, "Incomplete Arrow stream")
        for _ in range(size):
            read_int(stream)


def write(df, directory, prefix="part"):
    # Local Windows sink. Spark performs all transformations and joins.
    directory.mkdir(parents=True, exist_ok=True)
    port, secret, server = df._jdf.collectAsArrowToPython()
    writer = None
    rows = parts = 0
    try:
        with _load_from_socket((port, secret), UnorderedBatches()) as batches:
            for batch in batches:
                if writer is None:
                    path = directory / f"{prefix}-{parts:05}.snappy.parquet"
                    writer = pq.ParquetWriter(path, batch.schema, compression="snappy")
                    parts += 1
                writer.write_batch(batch)
                rows += batch.num_rows
                if rows >= parts * 5_000_000:
                    writer.close()
                    writer = None
    finally:
        if writer:
            writer.close()
        server.getResult()
    return rows


def clean(df, name):
    cols = FIELDS[name].split()
    require(set(df.columns) == set(cols + META), f"{name}: unexpected columns")
    exprs = []
    for col in cols:
        value = F.col(col)
        if col in TEXT:
            value = F.trim(value)
        elif col == GAP:
            value = value.cast("double")
        else:
            require(dict(df.dtypes)[col] in ("bigint", "int"), f"Invalid type for {col}")
            value = value.cast("int")
        exprs.append(value.alias(col))
    return df.select(*exprs, *META)


def validate(df, name, expected):
    rules = []
    keys = [df.columns[0]]
    for col in df.columns:
        c = F.col(col)
        if col != GAP:
            rules.append(c.isNotNull())
        if col in TEXT:
            rules.append(F.length(c) > 0)
        if col.endswith("_id") or col in ("order_number", "add_to_cart_order"):
            rules.append(c > 0)
    if "order_number" in df.columns:
        gap = F.col(GAP)
        rules += [F.col("eval_set").isin("prior", "train", "test"),
                  F.col("order_dow").between(0, 6),
                  F.col("order_hour_of_day").between(0, 23),
                  gap.isNull() == (F.col("order_number") == 1),
                  gap.isNull() | gap.between(0, 30)]
    if "reordered" in df.columns:
        keys = ["order_id", "product_id"]
        rules += [F.col("reordered").isin(0, 1),
                  F.col("source_set").isin("prior", "train"),
                  F.col("_source_file") == F.concat(F.lit("order_products__"),
                                                   F.col("source_set"), F.lit(".csv"))]
        if "eval_set" in df.columns:
            rules.append(F.col("eval_set") == F.col("source_set"))
    valid = F.lit(True)
    for rule in rules:
        valid = valid & rule
    row = df.agg(F.count("*").alias("rows"),
                 F.countDistinct(*keys).alias("unique_keys"),
                 F.sum(F.when(valid, 0).otherwise(1)).alias("invalid_rows")).first()
    require(row.rows == expected == row.unique_keys and row.invalid_rows == 0,
            f"{name}: expected {expected}, got {row}")
    return row.asDict()


def build(spark, stage):
    summary = json.loads((BRONZE / "ingestion_summary.json").read_text(encoding="utf-8-sig"))
    inputs = {x["dataset_name"]: x for x in summary["datasets"]}
    require(summary["overall_status"] == "SUCCESS" and set(inputs) == set(FIELDS),
            "Incomplete Bronze ingestion")
    counts = {}
    frames = {}
    for name, info in inputs.items():
        folder = BRONZE / "instacart" / name
        df = clean(read(spark, folder), name)
        counts[name] = df.count()
        require(counts[name] > 0 and counts[name] == info["bronze_row_count"] == info["source_row_count"]
                and len(list(folder.glob("*.parquet"))) == info["parquet_file_count"],
                f"{name}: Bronze manifest mismatch")
        frames[name] = df
    print("Bronze verified", counts, flush=True)
    outputs = {}

    def save(name, df, expected, step=None):
        print("Writing", name, flush=True)
        folder = stage / "instacart" / name
        if step:
            # Limit JVM results for wide rows. Range predicates push into both join inputs.
            high = frames["orders"].agg(F.max("order_id")).first()[0]
            rows = 0
            for start in range(1, high + 1, step):
                chunk = df.where(F.col("order_id").between(start, start + step - 1))
                rows += write(chunk, folder, f"part-{start:010}")
                print(name, "rows written", rows, flush=True)
        else:
            rows = write(df, folder)
        require(rows == expected, f"{name}: row loss or join expansion")
        result = read(spark, folder)
        require(result.dtypes == df.dtypes, f"{name}: schema mismatch")
        stats = validate(result, name, expected)
        stats["files"] = {p.name: p.stat().st_size for p in folder.glob("*.parquet")}
        stats["schema"] = dict(result.dtypes)
        outputs[name] = stats
        print("PASS", name, expected, flush=True)
        return result

    for name in ("aisles", "departments", "products", "orders"):
        frames[name] = save(name, frames[name], counts[name])
    products = (frames["products"]
                .join(frames["aisles"].select("aisle_id", "aisle"), "aisle_id")
                .join(frames["departments"].select("department_id", "department"), "department_id")
                .select(*frames["products"].columns, "aisle", "department"))
    products = save("products_enriched", products, counts["products"])

    def lines(split):
        return frames["order_products__" + split].withColumn("source_set", F.lit(split))

    total = sum(n for k, n in counts.items() if k.startswith("order_products__"))
    items = save("order_products", lines("prior").unionByName(lines("train")), total, step=500_000)
    enriched = (items.join(F.broadcast(frames["orders"].drop(*META)), "order_id")
                .join(F.broadcast(products.drop(*META)), "product_id"))
    save("order_products_enriched", enriched, total, step=200_000)
    return {"bronze_run": summary["run_id"], "input_rows": counts, "datasets": outputs,
            "spark_version": spark.version, "engine": "PySpark SQL / PyArrow Parquet sink",
            "status": "SUCCESS", "timestamp": datetime.now(timezone.utc).isoformat()}


def publish(stage):
    backup = SILVER / ("backup-" + stage.name)
    backup.mkdir()
    old, new = [], []
    try:
        for name in ("instacart", "silver_summary.json"):
            target = SILVER / name
            if target.exists():
                target.rename(backup / name)
                old.append(name)
            (stage / name).rename(target)
            new.append(name)
    except Exception:
        for name in reversed(new):
            (SILVER / name).rename(stage / name)
        for name in old:
            (backup / name).rename(SILVER / name)
        raise
    stage.rmdir()
    print("Previous outputs preserved in", backup)


def main():
    stage = SILVER / ("run-" + uuid.uuid4().hex)
    spark = session()
    try:
        report = build(spark, stage)
    finally:
        spark.stop()
    report["run_id"] = stage.name
    (stage / "silver_summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    publish(stage)
    print("SUCCESS", stage.name)


if __name__ == "__main__":
    main()
