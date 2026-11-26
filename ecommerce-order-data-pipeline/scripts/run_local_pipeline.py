"""CLI entry point to execute the End-to-End E-Commerce Data Engineering Pipeline locally."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.local_runner.simulator import execute_local_pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the End-to-End E-Commerce Pipeline locally.")
    parser.add_argument("--batch-date", default="2026-11-26")
    parser.add_argument("--customers", type=int, default=80)
    parser.add_argument("--orders", type=int, default=400)
    args = parser.parse_args()

    result = execute_local_pipeline(
        batch_date=args.batch_date,
        num_customers=args.customers,
        num_orders=args.orders,
    )

    print("=== Pipeline Execution Summary ===")
    print(f"Lambda Triggered Jobs: {result['lambda_response']['triggered_jobs']}")
    print("Warehouse Table Row Counts:")
    for table, count in result["loaded_table_counts"].items():
        print(f"  - {table}: {count} rows")

    print("\n=== Generated SQL Business Reports ===")
    for report in result["reports"]:
        print(f"\n--- {report['title']} ---")
        print(report["dataframe"].to_string(index=False))
        print(f"Saved CSV: {report['csv_path']}")


if __name__ == "__main__":
    main()
