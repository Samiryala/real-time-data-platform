
from pathlib import Path
import pandas as pd

DATASET_PATH = Path("data/raw/Online Retail.xlsx")


def main():
    if not DATASET_PATH.exists():
        raise FileNotFoundError(f"Dataset not found: {DATASET_PATH}")

    df = pd.read_excel(DATASET_PATH)

    print("\n=== DATASET SHAPE ===")
    print(df.shape)

    print("\n=== COLUMNS ===")
    print(df.columns.tolist())

    print("\n=== DATA TYPES ===")
    print(df.dtypes)

    print("\n=== FIRST 10 ROWS ===")
    print(df.head(10).to_string())

    print("\n=== MISSING VALUES ===")
    print(df.isnull().sum())

    print("\n=== DUPLICATES ===")
    print(df.duplicated().sum())

    print("\n=== DATE RANGE ===")
    print(df["InvoiceDate"].min())
    print(df["InvoiceDate"].max())

    print("\n=== COUNTRIES ===")
    print(df["Country"].nunique())

    print("\n=== EXACT DUPLICATES ===")
    duplicates = df[df.duplicated(keep=False)]

    print("Duplicate rows:", len(duplicates))
    print(duplicates.head(20).to_string())

    print("\n=== CANCELLATION RECORDS ===")
    print(df["InvoiceNo"].astype(str).str.startswith("C").sum())

    print("\n=== NEGATIVE QUANTITIES ===")
    print((df["Quantity"] < 0).sum())

    print("\n=== ZERO OR NEGATIVE PRICES ===")
    print((df["UnitPrice"] <= 0).sum())


if __name__ == "__main__":
    main()
