"""Load PySpark-curated datasets into Snowflake using internal stages and COPY/MERGE."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from config.pipeline_config import PipelineConfig

TABLE_STAGE_FILES = {
    "DIM_CUSTOMERS": "dim_customers",
    "DIM_PRODUCTS": "dim_products",
    "FACT_ORDERS": "fact_orders",
    "AGG_CUSTOMER_REVENUE": "agg_customer_revenue",
    "AGG_DAILY_SALES": "agg_daily_sales",
}


def get_snowflake_connection(config: PipelineConfig) -> Any:
    """Create a Snowflake connection using configured credentials."""
    import snowflake.connector

    return snowflake.connector.connect(
        account=config.snowflake_account,
        user=config.snowflake_user,
        password=config.snowflake_password,
        role=config.snowflake_role,
        warehouse=config.snowflake_warehouse,
        database=config.snowflake_database,
        schema=config.snowflake_schema,
    )


def load_curated_to_snowflake(curated_csv_root: Path, config: PipelineConfig) -> dict[str, int]:
    """Stage curated CSV files into Snowflake and load target analytics tables.

    Uses PUT to upload local/curated CSVs to an internal Snowflake stage,
    TRUNCATES staging tables, and loads into target tables.
    """
    conn = get_snowflake_connection(config)
    loaded_rows: dict[str, int] = {}

    try:
        with conn.cursor() as cur:
            cur.execute(f"USE WAREHOUSE {config.snowflake_warehouse}")
            cur.execute(f"USE DATABASE {config.snowflake_database}")
            cur.execute(f"USE SCHEMA {config.snowflake_schema}")

            for table_name, folder_name in TABLE_STAGE_FILES.items():
                dataset_dir = curated_csv_root / folder_name
                csv_files = sorted(dataset_dir.glob("*.csv"))
                if not csv_files:
                    raise FileNotFoundError(f"No CSV files found for {table_name} in {dataset_dir}")

                stage_prefix = f"@{config.snowflake_stage}/{folder_name}"
                cur.execute(f"REMOVE {stage_prefix}")

                for csv_path in csv_files:
                    posix_path = csv_path.resolve().as_posix()
                    cur.execute(f"PUT 'file://{posix_path}' {stage_prefix} AUTO_COMPRESS=TRUE OVERWRITE=TRUE")

                cur.execute(f"TRUNCATE TABLE IF EXISTS {table_name}")
                copy_sql = f"""
                    COPY INTO {table_name}
                    FROM {stage_prefix}
                    FILE_FORMAT = (
                        TYPE = 'CSV'
                        FIELD_OPTIONALLY_ENCLOSED_BY = '"'
                        SKIP_HEADER = 1
                        NULL_IF = ('', 'NULL', 'null')
                    )
                    ON_ERROR = 'ABORT_STATEMENT'
                """
                cur.execute(copy_sql)
                cur.execute(f"SELECT COUNT(*) FROM {table_name}")
                loaded_rows[table_name] = int(cur.fetchone()[0])

        conn.commit()
    finally:
        conn.close()

    return loaded_rows


def main() -> None:
    config = PipelineConfig()
    parser = argparse.ArgumentParser(description="Load curated CSV datasets into Snowflake.")
    parser.add_argument("--curated-csv-root", type=Path, required=True)
    args = parser.parse_args()

    counts = load_curated_to_snowflake(args.curated_csv_root, config)
    for table, count in counts.items():
        print(f"Loaded {count} rows into {table}")


if __name__ == "__main__":
    main()
