
import pandas as pd
from pathlib import Path

# Project dataset directory
DATA_DIR = Path("data/raw/instacart")

# Instacart source files
FILES = [
    "orders.csv",
    "order_products__prior.csv",
    "order_products__train.csv",
    "products.csv",
    "aisles.csv",
    "departments.csv"
]

print("=" * 70)
print("DATAFLOW 360 - DATASET SCHEMA INSPECTION")
print("=" * 70)

for file_name in FILES:

    file_path = DATA_DIR / file_name

    print(f"\n\nDATASET: {file_name}")
    print("-" * 70)

    if not file_path.exists():
        print("STATUS: FILE NOT FOUND")
        continue

    try:
        # Read only five records to avoid loading large files
        df = pd.read_csv(file_path, nrows=5)

        print("STATUS: SUCCESS")
        print(f"Columns: {list(df.columns)}")

        print("\nData Types:")
        print(df.dtypes)

        print("\nSample Records:")
        print(df.to_string(index=False))

    except Exception as error:
        print(f"ERROR: {error}")

print("\n" + "=" * 70)
print("DATASET INSPECTION COMPLETED")
print("=" * 70)
