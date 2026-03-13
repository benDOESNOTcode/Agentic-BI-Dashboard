"""
etl_job.py
----------
PySpark ETL job that:
1. Reads the messy CSV data
2. Drops null values (for critical fields)
3. Standardizes date formats
4. Deduplicates records
5. Writes clean data to PostgreSQL

Run: spark-submit --packages org.postgresql:postgresql:42.6.0 etl_job.py
"""

import os
import sys
from datetime import datetime
from typing import Optional
import uuid

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, regexp_replace, trim, lower, upper,
    to_date, coalesce, lit, row_number, count,
    current_timestamp, udf, concat_ws
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    IntegerType, DateType
)


# Configuration
CONFIG = {
    "input_path": os.getenv("INPUT_PATH", "/opt/spark/work/data/raw_sales_data.csv"),
    "postgres_host": os.getenv("POSTGRES_HOST", "postgres"),
    "postgres_port": os.getenv("POSTGRES_PORT", "5432"),
    "postgres_db": os.getenv("POSTGRES_DB", "ecommerce"),
    "postgres_user": os.getenv("POSTGRES_USER", "postgres"),
    "postgres_password": os.getenv("POSTGRES_PASSWORD", "postgres"),
}

# JDBC URL
JDBC_URL = f"jdbc:postgresql://{CONFIG['postgres_host']}:{CONFIG['postgres_port']}/{CONFIG['postgres_db']}"

# Connection properties
JDBC_PROPERTIES = {
    "user": CONFIG["postgres_user"],
    "password": CONFIG["postgres_password"],
    "driver": "org.postgresql.Driver"
}


def create_spark_session() -> SparkSession:
    """Create and configure SparkSession."""
    return (
        SparkSession.builder
        .appName("Agentic BI Pipeline - ETL Job")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .config("spark.sql.shuffle.partitions", "10")
        .getOrCreate()
    )


def parse_date_udf():
    """Create UDF for parsing multiple date formats."""
    
    date_formats = [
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
    
    def parse_date(date_str: Optional[str]) -> Optional[str]:
        if date_str is None or date_str.strip() == "":
            return None
        
        date_str = date_str.strip()
        
        for fmt in date_formats:
            try:
                parsed = datetime.strptime(date_str, fmt)
                return parsed.strftime("%Y-%m-%d")
            except ValueError:
                continue
        
        return None
    
    return udf(parse_date, StringType())


def read_csv_data(spark: SparkSession, path: str):
    """Read raw CSV data with schema inference."""
    print(f"Reading CSV from: {path}")
    
    # Define schema to avoid inference issues
    schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("unit_price", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("discount_percent", StringType(), True),
        StructField("total_amount", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("shipping_city", StringType(), True),
        StructField("shipping_state", StringType(), True),
        StructField("order_status", StringType(), True),
    ])
    
    df = (
        spark.read
        .option("header", "true")
        .option("nullValue", "")
        .option("emptyValue", "")
        .schema(schema)
        .csv(path)
    )
    
    print(f"Raw data count: {df.count()}")
    return df


def clean_data(df, batch_id: str):
    """Apply data cleaning transformations."""
    print("Applying data cleaning transformations...")
    
    # Register UDF for date parsing
    standardize_date = parse_date_udf()
    
    # Step 1: Trim whitespace from all string columns
    for column in df.columns:
        df = df.withColumn(column, trim(col(column)))
    
    # Step 2: Replace empty strings with None
    for column in df.columns:
        df = df.withColumn(
            column,
            when(col(column) == "", None).otherwise(col(column))
        )
    
    # Step 3: Drop rows with null in critical fields
    critical_fields = ["order_id", "user_id", "order_date", "product_name"]
    df_filtered = df.dropna(subset=critical_fields)
    dropped_count = df.count() - df_filtered.count()
    print(f"Dropped {dropped_count} rows with null critical fields")
    
    # Step 4: Standardize dates
    df_dated = df_filtered.withColumn(
        "order_date_clean",
        standardize_date(col("order_date"))
    )
    
    # Drop rows where date couldn't be parsed
    df_dated = df_dated.filter(col("order_date_clean").isNotNull())
    
    # Step 5: Convert date string to proper date type
    df_dated = df_dated.withColumn(
        "order_date_parsed",
        to_date(col("order_date_clean"), "yyyy-MM-dd")
    )
    
    # Step 6: Cast numeric columns
    df_typed = (
        df_dated
        .withColumn(
            "unit_price_clean",
            col("unit_price").cast(DoubleType())
        )
        .withColumn(
            "quantity_clean",
            col("quantity").cast(IntegerType())
        )
        .withColumn(
            "discount_percent_clean",
            col("discount_percent").cast(DoubleType())
        )
        .withColumn(
            "total_amount_clean",
            col("total_amount").cast(DoubleType())
        )
    )
    
    # Step 7: Handle nulls in numeric fields with sensible defaults
    df_typed = (
        df_typed
        .withColumn(
            "quantity_clean",
            coalesce(col("quantity_clean"), lit(1))
        )
        .withColumn(
            "discount_percent_clean",
            coalesce(col("discount_percent_clean"), lit(0.0))
        )
    )
    
    # Step 8: Recalculate total if missing
    df_typed = df_typed.withColumn(
        "total_amount_final",
        coalesce(
            col("total_amount_clean"),
            col("unit_price_clean") * col("quantity_clean") * (1 - col("discount_percent_clean") / 100)
        )
    )
    
    # Step 9: Standardize text fields
    df_standardized = (
        df_typed
        .withColumn("email_clean", lower(col("email")))
        .withColumn("payment_method_clean", trim(col("payment_method")))
        .withColumn("order_status_clean", trim(col("order_status")))
        .withColumn("shipping_city_clean", trim(col("shipping_city")))
        .withColumn("shipping_state_clean", upper(trim(col("shipping_state"))))
    )
    
    # Step 10: Add batch ID and timestamp
    df_final = (
        df_standardized
        .withColumn("etl_batch_id", lit(batch_id))
        .withColumn("processed_at", current_timestamp())
    )
    
    # Step 11: Deduplicate by order_id (keep first occurrence)
    window_spec = Window.partitionBy("order_id").orderBy("processed_at")
    df_deduped = (
        df_final
        .withColumn("row_num", row_number().over(window_spec))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )
    
    print(f"Cleaned data count: {df_deduped.count()}")
    
    return df_deduped


def prepare_fact_orders(df):
    """Prepare the fact_orders dataframe for loading."""
    return df.select(
        col("order_id"),
        col("user_id"),
        col("first_name"),
        col("last_name"),
        col("email_clean").alias("email"),
        col("phone"),
        col("order_date_parsed").alias("order_date"),
        col("product_name"),
        col("category"),
        col("unit_price_clean").alias("unit_price"),
        col("quantity_clean").alias("quantity"),
        col("discount_percent_clean").alias("discount_percent"),
        col("total_amount_final").alias("total_amount"),
        col("payment_method_clean").alias("payment_method"),
        col("shipping_city_clean").alias("shipping_city"),
        col("shipping_state_clean").alias("shipping_state"),
        col("order_status_clean").alias("order_status"),
        col("etl_batch_id")
    )


def prepare_dim_users(df):
    """Extract unique users for dimension table."""
    window_spec = Window.partitionBy("user_id").orderBy("order_date")
    
    return (
        df
        .withColumn("row_num", row_number().over(window_spec))
        .filter(col("row_num") == 1)
        .select(
            col("user_id"),
            col("first_name"),
            col("last_name"),
            col("email_clean").alias("email"),
            col("phone")
        )
        .distinct()
    )


def prepare_dim_products(df):
    """Extract unique products for dimension table."""
    return (
        df
        .select(
            col("product_name"),
            col("category")
        )
        .distinct()
        .filter(col("product_name").isNotNull())
    )


def prepare_dim_locations(df):
    """Extract unique locations for dimension table."""
    return (
        df
        .select(
            col("shipping_city_clean").alias("city"),
            col("shipping_state_clean").alias("state")
        )
        .distinct()
        .filter(
            (col("city").isNotNull()) | (col("state").isNotNull())
        )
    )


def write_to_postgres(df, table_name: str, mode: str = "append"):
    """Write DataFrame to PostgreSQL table."""
    print(f"Writing to PostgreSQL table: {table_name} (mode: {mode})")
    
    (
        df.write
        .jdbc(
            url=JDBC_URL,
            table=table_name,
            mode=mode,
            properties=JDBC_PROPERTIES
        )
    )
    
    print(f"Successfully wrote {df.count()} rows to {table_name}")


def log_etl_job(spark: SparkSession, batch_id: str, status: str, 
                rows_processed: int, rows_inserted: int, error_msg: str = None):
    """Log ETL job execution to database."""
    log_df = spark.createDataFrame([{
        "job_name": "daily_ecommerce_etl",
        "batch_id": batch_id,
        "start_time": datetime.now().isoformat(),
        "end_time": datetime.now().isoformat(),
        "status": status,
        "rows_processed": rows_processed,
        "rows_inserted": rows_inserted,
        "rows_updated": 0,
        "rows_rejected": rows_processed - rows_inserted,
        "error_message": error_msg
    }])
    
    try:
        write_to_postgres(log_df, "analytics.etl_job_log", "append")
    except Exception as e:
        print(f"Warning: Could not log ETL job: {e}")


def main():
    """Main ETL pipeline execution."""
    print("=" * 60)
    print("Agentic BI Pipeline - ETL Job")
    print(f"Start Time: {datetime.now().isoformat()}")
    print("=" * 60)
    
    # Generate batch ID
    batch_id = f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
    print(f"Batch ID: {batch_id}")
    
    # Initialize Spark
    spark = create_spark_session()
    
    try:
        # Step 1: Read raw data
        raw_df = read_csv_data(spark, CONFIG["input_path"])
        initial_count = raw_df.count()
        
        # Step 2: Clean and transform data
        clean_df = clean_data(raw_df, batch_id)
        clean_df.cache()
        
        clean_count = clean_df.count()
        
        # Step 3: Prepare dimension tables
        print("\nPreparing dimension tables...")
        
        users_df = prepare_dim_users(clean_df)
        print(f"  - Unique users: {users_df.count()}")
        
        products_df = prepare_dim_products(clean_df)
        print(f"  - Unique products: {products_df.count()}")
        
        locations_df = prepare_dim_locations(clean_df)
        print(f"  - Unique locations: {locations_df.count()}")
        
        # Step 4: Prepare fact table
        orders_df = prepare_fact_orders(clean_df)
        print(f"  - Orders to load: {orders_df.count()}")
        
        # Step 5: Write to PostgreSQL
        print("\nWriting to PostgreSQL...")
        
        # Write dimensions first (use overwrite for idempotency)
        write_to_postgres(users_df, "clean.dim_users", "overwrite")
        write_to_postgres(products_df, "clean.dim_products", "overwrite")
        write_to_postgres(locations_df, "clean.dim_locations", "overwrite")
        
        # Write staging table (raw cleaned data)
        write_to_postgres(orders_df, "staging.raw_orders", "overwrite")
        
        # Log success
        log_etl_job(spark, batch_id, "SUCCESS", initial_count, clean_count)
        
        print("\n" + "=" * 60)
        print("ETL Job Completed Successfully!")
        print(f"  - Initial rows: {initial_count:,}")
        print(f"  - Clean rows: {clean_count:,}")
        print(f"  - Rows dropped: {initial_count - clean_count:,}")
        print(f"End Time: {datetime.now().isoformat()}")
        print("=" * 60)
        
    except Exception as e:
        print(f"\nETL Job Failed: {str(e)}")
        log_etl_job(spark, batch_id, "FAILED", 0, 0, str(e))
        raise
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
