"""Generate realistic synthetic e-commerce datasets (orders, customers, products).

Includes intentional data-quality anomalies (duplicate order rows, whitespace,
mixed-case statuses, and cancelled orders) so downstream PySpark/ETL cleaning
and validation rules can be exercised and tested end-to-end.
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

DEFAULT_OUTPUT_DIR = Path(__file__).resolve().parents[2] / "data" / "raw"

COUNTRIES = [
    ("United States", ["New York", "Austin", "Seattle", "Chicago", "San Jose"]),
    ("Canada", ["Toronto", "Vancouver", "Montreal"]),
    ("United Kingdom", ["London", "Manchester", "Edinburgh"]),
    ("India", ["Bengaluru", "Pune", "Mumbai", "Hyderabad"]),
    ("Germany", ["Berlin", "Munich", "Hamburg"]),
]

SEGMENTS = ["Consumer", "Corporate", "VIP", "Small Business"]

PRODUCTS_CATALOG = [
    ("PROD-1001", "Wireless Noise-Cancelling Headphones", "Electronics", "Audio", 199.99, 95.00),
    ("PROD-1002", "Mechanical Gaming Keyboard", "Electronics", "Peripherals", 129.50, 58.00),
    ("PROD-1003", "4K USB-C Monitor 27-inch", "Electronics", "Displays", 379.00, 210.00),
    ("PROD-1004", "Ergonomic Mesh Office Chair", "Furniture", "Seating", 289.00, 140.00),
    ("PROD-1005", "Standing Desk Converter", "Furniture", "Desks", 165.00, 78.00),
    ("PROD-1006", "Insulated Stainless Water Bottle", "Lifestyle", "Drinkware", 29.99, 9.50),
    ("PROD-1007", "Smart Fitness Watch", "Electronics", "Wearables", 249.00, 115.00),
    ("PROD-1008", "Minimalist Leather Backpack", "Accessories", "Bags", 119.00, 48.00),
    ("PROD-1009", "USB-C Multiport Hub", "Electronics", "Peripherals", 49.99, 18.00),
    ("PROD-1010", "Ceramic Pour-Over Coffee Set", "Home & Kitchen", "Coffee", 54.00, 20.00),
    ("PROD-1011", "LED Desk Lamp with Wireless Charger", "Home & Kitchen", "Lighting", 64.50, 24.00),
    ("PROD-1012", "Running Shoes Pro", "Apparel", "Footwear", 139.00, 55.00),
]

ORDER_STATUSES = ["COMPLETED", "COMPLETED", "COMPLETED", "SHIPPED", "CANCELLED", "RETURNED", "completed"]
PAYMENT_METHODS = ["Credit Card", "Debit Card", "UPI", "PayPal", "Apple Pay"]


def generate_customers(num_customers: int, rng: random.Random) -> list[dict[str, str]]:
    """Build synthetic customer records."""
    first_names = [
        "Aarav", "Priya", "Liam", "Emma", "Noah", "Olivia", "Sophia", "Ethan",
        "Maya", "Rohan", "Lucas", "Chloe", "Ananya", "Mason", "Isabella", "Kabir",
    ]
    last_names = [
        "Sharma", "Patel", "Johnson", "Williams", "Brown", "Miller", "Garcia",
        "Nair", "Smith", "Davis", "Muller", "Wilson", "Verma", "Taylor",
    ]
    base_date = datetime(2024, 1, 1)
    customers: list[dict[str, str]] = []

    for idx in range(1, num_customers + 1):
        country, cities = rng.choice(COUNTRIES)
        first = rng.choice(first_names)
        last = rng.choice(last_names)
        signup = base_date + timedelta(days=rng.randint(0, 650))
        customers.append(
            {
                "customer_id": f"CUST-{idx:04d}",
                "customer_name": f" {first} {last} " if idx % 15 == 0 else f"{first} {last}",
                "email": f"{first.lower()}.{last.lower()}.{idx}@example.com",
                "country": country,
                "city": rng.choice(cities),
                "segment": rng.choice(SEGMENTS),
                "signup_date": signup.strftime("%Y-%m-%d"),
            }
        )
    return customers


def generate_products() -> list[dict[str, str]]:
    """Build product dimension records from the curated catalog."""
    return [
        {
            "product_id": pid,
            "product_name": name,
            "category": cat,
            "sub_category": sub_cat,
            "unit_price": f"{price:.2f}",
            "unit_cost": f"{cost:.2f}",
        }
        for pid, name, cat, sub_cat, price, cost in PRODUCTS_CATALOG
    ]


def generate_orders(
    num_orders: int,
    customers: list[dict[str, str]],
    products: list[dict[str, str]],
    rng: random.Random,
    batch_date: str,
) -> list[dict[str, str]]:
    """Build synthetic order line records across a rolling 60-day window."""
    end_dt = datetime.strptime(batch_date, "%Y-%m-%d")
    orders: list[dict[str, str]] = []

    for idx in range(1, num_orders + 1):
        customer = rng.choice(customers)
        product = rng.choice(products)
        order_dt = end_dt - timedelta(
            days=rng.randint(0, 60),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
        )
        quantity = rng.randint(1, 5)
        discount_pct = rng.choice([0.0, 0.0, 0.05, 0.10, 0.15, 0.20])
        status = rng.choice(ORDER_STATUSES)
        order_row = {
            "order_id": f"ORD-{idx:06d}",
            "customer_id": customer["customer_id"],
            "product_id": product["product_id"],
            "order_timestamp": order_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "quantity": str(quantity),
            "unit_price": product["unit_price"],
            "discount_pct": f"{discount_pct:.2f}",
            "order_status": status,
            "payment_method": rng.choice(PAYMENT_METHODS),
        }
        orders.append(order_row)

        # Inject occasional duplicate rows to validate ETL deduplication
        if idx % 50 == 0:
            orders.append(dict(order_row))

    return orders


def write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> None:
    """Write rows to a UTF-8 CSV file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_all_datasets(
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    num_customers: int = 80,
    num_orders: int = 400,
    seed: int = 42,
    batch_date: str = "2026-11-26",
) -> dict[str, Path]:
    """Generate customers.csv, products.csv, and orders.csv in output_dir."""
    rng = random.Random(seed)
    customers = generate_customers(num_customers, rng)
    products = generate_products()
    orders = generate_orders(num_orders, customers, products, rng, batch_date)

    files = {
        "customers": output_dir / "customers.csv",
        "products": output_dir / "products.csv",
        "orders": output_dir / "orders.csv",
    }

    write_csv(
        files["customers"],
        ["customer_id", "customer_name", "email", "country", "city", "segment", "signup_date"],
        customers,
    )
    write_csv(
        files["products"],
        ["product_id", "product_name", "category", "sub_category", "unit_price", "unit_cost"],
        products,
    )
    write_csv(
        files["orders"],
        [
            "order_id",
            "customer_id",
            "product_id",
            "order_timestamp",
            "quantity",
            "unit_price",
            "discount_pct",
            "order_status",
            "payment_method",
        ],
        orders,
    )
    return files


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate sample e-commerce datasets.")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--customers", type=int, default=80)
    parser.add_argument("--orders", type=int, default=400)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--batch-date", type=str, default="2026-11-26")
    args = parser.parse_args()

    created = generate_all_datasets(
        output_dir=args.output_dir,
        num_customers=args.customers,
        num_orders=args.orders,
        seed=args.seed,
        batch_date=args.batch_date,
    )
    for name, path in created.items():
        print(f"Generated {name}: {path}")


if __name__ == "__main__":
    main()
