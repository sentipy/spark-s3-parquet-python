import pandas as pd
import numpy as np
from datetime import datetime
import os

# Configuration
np.random.seed(42)  # For reproducibility
OUTPUT_DIR = "./sample_data"
NUM_USERS = 1000
NUM_PRODUCTS = 200
NUM_EVENTS_PER_MONTH = 5000
NUM_SALES_PER_BATCH = 2000

countries = ["USA", "Canada", "UK", "Germany", "France", "Australia", "Japan", "Brazil"]


def create_users():
    # Creating the Users Dataset
    users_df = pd.DataFrame({
        "user_id": range(1, NUM_USERS + 1),
        "username": [f"user_{i}" for i in range(1, NUM_USERS + 1)],
        "email": [f"user_{i}@example.com" for i in range(1, NUM_USERS + 1)],
        "country": np.random.choice(countries, NUM_USERS),
        "signup_date": pd.to_datetime("2022-01-01") + pd.to_timedelta(
            np.random.randint(0, 730, NUM_USERS), unit="D"
        ),
        "is_premium": np.random.choice([True, False], NUM_USERS, p=[0.2, 0.8])
    })

    users_df.to_parquet(f"{OUTPUT_DIR}/users/users.parquet", index=False, coerce_timestamps="ms", allow_truncated_timestamps=True)
    print(f"Created users.parquet: {len(users_df)} records")


def create_products():
    # Creating the Products Dataset
    categories = ["Electronics", "Clothing", "Home & Garden", "Sports", "Books", "Toys", "Food"]
    brands = ["BrandA", "BrandB", "BrandC", "BrandD", "BrandE", "Generic"]

    products_df = pd.DataFrame({
        "product_id": range(1, NUM_PRODUCTS + 1),
        "product_name": [f"Product {i}" for i in range(1, NUM_PRODUCTS + 1)],
        "category": np.random.choice(categories, NUM_PRODUCTS),
        "brand": np.random.choice(brands, NUM_PRODUCTS),
        "price": np.round(np.random.uniform(9.99, 499.99, NUM_PRODUCTS), 2),
        "in_stock": np.random.choice([True, False], NUM_PRODUCTS, p=[0.85, 0.15])
    })

    products_df.to_parquet(f"{OUTPUT_DIR}/products/products.parquet", index=False, coerce_timestamps="ms", allow_truncated_timestamps=True)
    print(f"Created products.parquet: {len(products_df)} records")


def create_events():
    # Creating Partitioned Events Data
    event_types = ["page_view", "search", "add_to_cart", "remove_from_cart",
                   "purchase", "login", "logout"]
    event_weights = [0.4, 0.2, 0.15, 0.05, 0.08, 0.07, 0.05]

    # Generate 6 months of event data
    for month in range(1, 7):
        start_date = datetime(2024, month, 1)
        end_date = datetime(2024, month + 1, 1) if month < 12 else datetime(2025, 1, 1)
        days_in_month = (end_date - start_date).days

        # Generate random timestamps within the month
        timestamps = pd.to_datetime(start_date) + pd.to_timedelta(
            np.random.uniform(0, days_in_month * 24 * 60, NUM_EVENTS_PER_MONTH), unit="m"
        )

        events_df = pd.DataFrame({
            "event_id": [f"evt_{month}_{i}" for i in range(NUM_EVENTS_PER_MONTH)],
            "user_id": np.random.randint(1, NUM_USERS + 1, NUM_EVENTS_PER_MONTH),
            "event_type": np.random.choice(event_types, NUM_EVENTS_PER_MONTH, p=event_weights),
            "product_id": np.random.randint(1, NUM_PRODUCTS + 1, NUM_EVENTS_PER_MONTH),
            "timestamp": timestamps,
            "session_id": [f"sess_{np.random.randint(1, 10000)}" for _ in range(NUM_EVENTS_PER_MONTH)],
            "device": np.random.choice(["mobile", "desktop", "tablet"],
                                       NUM_EVENTS_PER_MONTH, p=[0.5, 0.35, 0.15])
        }).sort_values("timestamp").reset_index(drop=True)

        # Create Hive-style partition directory
        partition_path = f"{OUTPUT_DIR}/events/year=2024/month={month:02d}"
        os.makedirs(partition_path, exist_ok=True)
        events_df.to_parquet(f"{partition_path}/events.parquet", index=False, coerce_timestamps="ms", allow_truncated_timestamps=True)
        print(f"Created events for 2024-{month:02d}: {len(events_df)} records")


def create_sales():
    # Creating Batch Sales Files
    statuses = ["completed", "pending", "cancelled", "refunded"]
    status_weights = [0.85, 0.08, 0.04, 0.03]

    for batch in range(1, 6):
        order_dates = pd.to_datetime("2024-01-01") + pd.to_timedelta(
            np.random.randint(0, 90, NUM_SALES_PER_BATCH), unit="D"
        )

        quantities = np.random.randint(1, 5, NUM_SALES_PER_BATCH)
        base_prices = np.random.uniform(9.99, 499.99, NUM_SALES_PER_BATCH)

        sales_df = pd.DataFrame({
            "order_id": [f"ORD-{batch}-{i:05d}" for i in range(NUM_SALES_PER_BATCH)],
            "customer_id": np.random.randint(1, NUM_USERS + 1, NUM_SALES_PER_BATCH),
            "product_id": np.random.randint(1, NUM_PRODUCTS + 1, NUM_SALES_PER_BATCH),
            "quantity": quantities,
            "amount": np.round(base_prices * quantities, 2),
            "status": np.random.choice(statuses, NUM_SALES_PER_BATCH, p=status_weights),
            "order_date": order_dates,
            "shipping_country": np.random.choice(countries, NUM_SALES_PER_BATCH)
        }).sort_values("order_date").reset_index(drop=True)

        sales_df.to_parquet(f"{OUTPUT_DIR}/sales/batch_{batch:03d}.parquet", index=False, coerce_timestamps="ms", allow_truncated_timestamps=True)
        print(f"Created batch_{batch:03d}.parquet: {len(sales_df)} records")


# Create output directories
for subdir in ["users", "products", "events", "sales"]:
    os.makedirs(f"{OUTPUT_DIR}/{subdir}", exist_ok=True)

create_users()
create_products()
create_events()
create_sales()
