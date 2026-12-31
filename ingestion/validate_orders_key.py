
import pandas as pd
from pathlib import Path

FILE_PATH = Path("data/raw/instacart/orders.csv")
CHUNK_SIZE = 200_000

total_rows = 0
unique_order_ids = set()

print("=" * 60)
print("ORDERS PRIMARY KEY VALIDATION")
print("=" * 60)

for chunk in pd.read_csv(
    FILE_PATH,
    usecols=["order_id"],
    chunksize=CHUNK_SIZE
):
    total_rows += len(chunk)

    # Collect unique order IDs across all chunks
    unique_order_ids.update(chunk["order_id"].dropna())

unique_count = len(unique_order_ids)
duplicate_count = total_rows - unique_count

print(f"Total rows: {total_rows:,}")
print(f"Unique order IDs: {unique_count:,}")
print(f"Duplicate IDs: {duplicate_count:,}")

if duplicate_count == 0:
    print("Result: PASSED")
else:
    print("Result: FAILED")

print("=" * 60)
