"""
Simple data loader using pandas - loads CSV directly to PostgreSQL
"""
import os
import pandas as pd
from sqlalchemy import create_engine, text
from datetime import datetime
import re

# Configuration
DATABASE_URL = (
    f"postgresql://{os.getenv('POSTGRES_USER', 'postgres')}:"
    f"{os.getenv('POSTGRES_PASSWORD', 'postgres')}@"
    f"{os.getenv('POSTGRES_HOST', 'localhost')}:"
    f"{os.getenv('POSTGRES_PORT', '5432')}/"
    f"{os.getenv('POSTGRES_DB', 'ecommerce')}"
)

CSV_PATH = os.getenv('CSV_PATH', '/app/data/raw_sales_data.csv')

def parse_date(date_str):
    """Parse multiple date formats."""
    if pd.isna(date_str) or str(date_str).strip() == '':
        return None
    
    date_str = str(date_str).strip()
    formats = [
        "%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y", "%Y/%m/%d",
        "%m-%d-%Y", "%d/%m/%Y", "%B %d, %Y", "%b %d %Y", "%Y%m%d"
    ]
    
    for fmt in formats:
        try:
            return datetime.strptime(date_str, fmt).strftime("%Y-%m-%d")
        except:
            continue
    return None

def main():
    print(f"Loading data from: {CSV_PATH}")
    print(f"Database: {DATABASE_URL.replace(os.getenv('POSTGRES_PASSWORD', 'postgres'), '***')}")
    
    # Read CSV
    df = pd.read_csv(CSV_PATH, dtype=str)
    print(f"Read {len(df)} rows from CSV")
    
    # Clean data - drop rows with null critical fields
    critical = ['order_id', 'user_id', 'order_date', 'product_name']
    df_clean = df.dropna(subset=critical)
    print(f"After dropping nulls: {len(df_clean)} rows")
    
    # Parse dates
    df_clean['order_date'] = df_clean['order_date'].apply(parse_date)
    df_clean = df_clean[df_clean['order_date'].notna()]
    print(f"After date parsing: {len(df_clean)} rows")
    
    # Create engine and load to staging
    engine = create_engine(DATABASE_URL)
    
    # Load to staging.raw_orders
    df_clean.to_sql(
        'raw_orders', 
        engine, 
        schema='staging',
        if_exists='replace',
        index=False
    )
    print(f"Loaded {len(df_clean)} rows to staging.raw_orders")
    
    # Load dimension tables
    users = df_clean[['user_id', 'first_name', 'last_name', 'email', 'phone']].drop_duplicates(subset=['user_id'])
    users.to_sql('dim_users', engine, schema='clean', if_exists='replace', index=False)
    print(f"Loaded {len(users)} users to clean.dim_users")
    
    products = df_clean[['product_name', 'category']].drop_duplicates(subset=['product_name'])
    products.to_sql('dim_products', engine, schema='clean', if_exists='replace', index=False)
    print(f"Loaded {len(products)} products to clean.dim_products")
    
    # Verify
    with engine.connect() as conn:
        result = conn.execute(text("SELECT COUNT(*) FROM staging.raw_orders"))
        count = result.scalar()
        print(f"\nVerification: {count} rows in staging.raw_orders")
    
    print("\nData load complete!")

if __name__ == "__main__":
    main()
