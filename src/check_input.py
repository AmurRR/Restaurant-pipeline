import csv
import shutil
import sys

from common import RAW_CSV

EXPECTED = ["Order ID", "Customer ID", "Category", "Item", "Price", "Quantity",
            "Order Total", "Order Date", "Payment Method"]


def main():
    problems = []
    if shutil.which("java") is None:
        problems.append("Java not found on PATH (Spark needs Java 17 or 21).")
    try:
        import pyspark
        print("PySpark version:", pyspark.__version__)
    except ImportError:
        problems.append("PySpark is not installed (pip install pyspark==4.0.5).")

    try:
        import numpy
    except ImportError:
        problems.append("numpy is not installed (pip install numpy) - Spark ML needs it.")

    if not RAW_CSV.exists():
        problems.append(f"Raw data file missing: {RAW_CSV}")
    else:
        with open(RAW_CSV, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            header = next(reader)
            n = sum(1 for _ in reader)
        if header != EXPECTED:
            problems.append(f"Unexpected columns: {header}")
        if n == 0:
            problems.append("Raw file has no rows.")
        print(f"Raw file OK: {RAW_CSV.name} with {n} rows and {len(header)} columns")

    if problems:
        for p in problems:
            print("PROBLEM:", p)
        sys.exit(1)
    print("All input checks passed.")


if __name__ == "__main__":
    main()
