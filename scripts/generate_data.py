"""
generate_data.py
----------------
Generates 100,000 rows of messy e-commerce sales data with:
- Deliberate null values
- Duplicate user IDs
- Inconsistent date formats
- Various data quality issues

Run: python generate_data.py
Output: data/raw_sales_data.csv
"""

import csv
import random
import os
from datetime import datetime, timedelta
from typing import Optional

# Configuration
NUM_ROWS = 100_000
OUTPUT_DIR = "data"
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "raw_sales_data.csv")

# Seed for reproducibility
random.seed(42)

# Sample data pools
PRODUCTS = [
    ("Wireless Mouse", "Electronics", 29.99),
    ("Mechanical Keyboard", "Electronics", 89.99),
    ("USB-C Hub", "Electronics", 45.00),
    ("Monitor Stand", "Office", 59.99),
    ("Desk Lamp", "Office", 34.99),
    ("Ergonomic Chair", "Furniture", 299.99),
    ("Standing Desk", "Furniture", 499.99),
    ("Webcam HD", "Electronics", 79.99),
    ("Noise Canceling Headphones", "Electronics", 199.99),
    ("Laptop Sleeve", "Accessories", 24.99),
    ("Phone Charger", "Electronics", 19.99),
    ("Bluetooth Speaker", "Electronics", 49.99),
    ("Cable Organizer", "Accessories", 12.99),
    ("Mouse Pad XL", "Accessories", 15.99),
    ("Screen Cleaner Kit", "Accessories", 9.99),
    ("External SSD 1TB", "Electronics", 119.99),
    ("Portable Power Bank", "Electronics", 39.99),
    ("Smart Watch", "Electronics", 249.99),
    ("Fitness Tracker", "Electronics", 99.99),
    ("Wireless Earbuds", "Electronics", 129.99),
]

FIRST_NAMES = [
    "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda",
    "David", "Elizabeth", "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica",
    "Thomas", "Sarah", "Charles", "Karen", "Christopher", "Lisa", "Daniel", "Nancy",
    "Matthew", "Betty", "Anthony", "Margaret", "Mark", "Sandra", "Donald", "Ashley",
    "Steven", "Kimberly", "Paul", "Emily", "Andrew", "Donna", "Joshua", "Michelle",
    "Kenneth", "Dorothy", "Kevin", "Carol", "Brian", "Amanda", "George", "Melissa",
    "Timothy", "Deborah", "Ronald", "Stephanie", "Edward", "Rebecca", "Jason", "Sharon",
]

LAST_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis",
    "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson",
    "Thomas", "Taylor", "Moore", "Jackson", "Martin", "Lee", "Perez", "Thompson",
    "White", "Harris", "Sanchez", "Clark", "Ramirez", "Lewis", "Robinson", "Walker",
    "Young", "Allen", "King", "Wright", "Scott", "Torres", "Nguyen", "Hill", "Flores",
    "Green", "Adams", "Nelson", "Baker", "Hall", "Rivera", "Campbell", "Mitchell",
]

CITIES = [
    "New York", "Los Angeles", "Chicago", "Houston", "Phoenix", "Philadelphia",
    "San Antonio", "San Diego", "Dallas", "San Jose", "Austin", "Jacksonville",
    "Fort Worth", "Columbus", "Charlotte", "San Francisco", "Indianapolis", "Seattle",
    "Denver", "Washington", "Boston", "El Paso", "Nashville", "Detroit", "Portland",
    "Las Vegas", "Memphis", "Louisville", "Baltimore", "Milwaukee", "Albuquerque",
]

STATES = [
    "NY", "CA", "IL", "TX", "AZ", "PA", "FL", "OH", "NC", "WA", "CO", "DC", "MA",
    "TN", "MI", "OR", "NV", "MD", "WI", "NM", "KY", "GA", "IN", "MO", "MN", "VA",
]

PAYMENT_METHODS = ["Credit Card", "Debit Card", "PayPal", "Apple Pay", "Google Pay", "Bank Transfer"]

# Different date formats to create inconsistency
DATE_FORMATS = [
    "%Y-%m-%d",           # 2024-01-15
    "%m/%d/%Y",           # 01/15/2024
    "%d-%m-%Y",           # 15-01-2024
    "%Y/%m/%d",           # 2024/01/15
    "%m-%d-%Y",           # 01-15-2024
    "%d/%m/%Y",           # 15/01/2024
    "%B %d, %Y",          # January 15, 2024
    "%b %d %Y",           # Jan 15 2024
    "%Y%m%d",             # 20240115
]


def generate_user_id() -> str:
    """Generate a user ID with some duplicates."""
    # Create a pool of user IDs, some will be reused
    if random.random() < 0.3:  # 30% chance of using a "popular" user ID
        return f"USR{random.randint(1, 1000):05d}"
    else:
        return f"USR{random.randint(1, 50000):05d}"


def generate_date(start_year: int = 2023, end_year: int = 2025) -> str:
    """Generate a date with inconsistent formats."""
    start_date = datetime(start_year, 1, 1)
    end_date = datetime(end_year, 12, 31)
    
    random_date = start_date + timedelta(
        days=random.randint(0, (end_date - start_date).days)
    )
    
    # Pick a random date format
    date_format = random.choice(DATE_FORMATS)
    return random_date.strftime(date_format)


def maybe_null(value, null_probability: float = 0.05) -> Optional[str]:
    """Return None with given probability, otherwise return the value."""
    if random.random() < null_probability:
        return None
    return value


def generate_email(first_name: str, last_name: str) -> Optional[str]:
    """Generate an email address with some nulls and variations."""
    if random.random() < 0.08:  # 8% chance of null email
        return None
    
    domains = ["gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "email.com", "company.org"]
    separators = [".", "_", ""]
    
    separator = random.choice(separators)
    domain = random.choice(domains)
    
    # Various email formats
    formats = [
        f"{first_name.lower()}{separator}{last_name.lower()}@{domain}",
        f"{first_name.lower()}{random.randint(1, 999)}@{domain}",
        f"{first_name[0].lower()}{last_name.lower()}@{domain}",
        f"{last_name.lower()}{separator}{first_name.lower()}@{domain}",
    ]
    
    return random.choice(formats)


def generate_phone() -> Optional[str]:
    """Generate a phone number with various formats and some nulls."""
    if random.random() < 0.12:  # 12% chance of null phone
        return None
    
    area_code = random.randint(200, 999)
    exchange = random.randint(200, 999)
    subscriber = random.randint(1000, 9999)
    
    formats = [
        f"{area_code}-{exchange}-{subscriber}",
        f"({area_code}) {exchange}-{subscriber}",
        f"{area_code}.{exchange}.{subscriber}",
        f"+1{area_code}{exchange}{subscriber}",
        f"{area_code}{exchange}{subscriber}",
    ]
    
    return random.choice(formats)


def generate_quantity() -> Optional[int]:
    """Generate order quantity with some nulls and outliers."""
    if random.random() < 0.03:  # 3% null
        return None
    
    if random.random() < 0.02:  # 2% outliers
        return random.randint(50, 500)
    
    return random.randint(1, 10)


def generate_discount() -> Optional[float]:
    """Generate discount percentage with nulls."""
    if random.random() < 0.4:  # 40% no discount (null)
        return None
    
    discounts = [5, 10, 15, 20, 25, 30, 50]
    return random.choice(discounts)


def generate_row(order_id: int) -> dict:
    """Generate a single row of messy data."""
    product = random.choice(PRODUCTS)
    first_name = random.choice(FIRST_NAMES)
    last_name = random.choice(LAST_NAMES)
    city = random.choice(CITIES)
    state = random.choice(STATES)
    
    # Base quantity and price
    quantity = generate_quantity()
    unit_price = product[2]
    
    # Calculate total (may have issues due to nulls)
    if quantity is not None:
        discount = generate_discount()
        if discount:
            total = round(quantity * unit_price * (1 - discount / 100), 2)
        else:
            total = round(quantity * unit_price, 2)
    else:
        total = None if random.random() < 0.5 else unit_price
    
    return {
        "order_id": f"ORD{order_id:07d}",
        "user_id": generate_user_id(),
        "first_name": maybe_null(first_name, 0.02),
        "last_name": maybe_null(last_name, 0.02),
        "email": generate_email(first_name, last_name),
        "phone": generate_phone(),
        "order_date": maybe_null(generate_date(), 0.01),
        "product_name": maybe_null(product[0], 0.01),
        "category": maybe_null(product[1], 0.05),
        "unit_price": maybe_null(str(unit_price), 0.02),
        "quantity": quantity,
        "discount_percent": generate_discount(),
        "total_amount": total,
        "payment_method": maybe_null(random.choice(PAYMENT_METHODS), 0.03),
        "shipping_city": maybe_null(city, 0.04),
        "shipping_state": maybe_null(state, 0.04),
        "order_status": maybe_null(random.choice(["Completed", "Pending", "Shipped", "Cancelled", "Returned"]), 0.02),
    }


def main():
    """Generate the messy CSV file."""
    # Create output directory if it doesn't exist
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    print(f"Generating {NUM_ROWS:,} rows of messy e-commerce data...")
    
    # Define CSV columns
    fieldnames = [
        "order_id", "user_id", "first_name", "last_name", "email", "phone",
        "order_date", "product_name", "category", "unit_price", "quantity",
        "discount_percent", "total_amount", "payment_method", "shipping_city",
        "shipping_state", "order_status"
    ]
    
    # Generate and write data
    with open(OUTPUT_FILE, 'w', newline='', encoding='utf-8') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        
        for i in range(1, NUM_ROWS + 1):
            row = generate_row(i)
            writer.writerow(row)
            
            # Progress indicator
            if i % 10000 == 0:
                print(f"  Generated {i:,} rows...")
    
    print(f"\nData generation complete!")
    print(f"Output file: {OUTPUT_FILE}")
    print(f"Total rows: {NUM_ROWS:,}")
    
    # Print data quality summary
    print("\n--- Data Quality Summary (Intentional Issues) ---")
    print("- ~30% duplicate user IDs (from limited pool)")
    print("- ~1-12% null values across various columns")
    print("- ~9 different date formats used")
    print("- ~2% quantity outliers (50-500 units)")
    print("- ~5 different phone number formats")


if __name__ == "__main__":
    main()
