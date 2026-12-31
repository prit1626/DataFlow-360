
import pandas as pd
from pathlib import Path

DATA_DIR = Path("data/raw/instacart")

# Tables and their expected primary keys
tables = {
    "products.csv": "product_id",
    "aisles.csv": "aisle_id",
    "departments.csv": "department_id",
}

print("\n========== PRIMARY KEY VALIDATION ==========")

for filename, key_column in tables.items():
    file_path = DATA_DIR / filename
    df = pd.read_csv(file_path)

    total_rows = len(df)
    unique_values = df[key_column].nunique()
    duplicate_count = total_rows - unique_values

    print(f"\nFile: {filename}")
    print(f"Primary key: {key_column}")
    print(f"Total rows: {total_rows}")
    print(f"Unique values: {unique_values}")
    print(f"Duplicate values: {duplicate_count}")

    if duplicate_count == 0:
        print("Result: PASSED")
    else:
        print("Result: FAILED")
