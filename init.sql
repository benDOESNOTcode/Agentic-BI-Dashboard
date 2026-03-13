-- init.sql
-- PostgreSQL initialization script for Agentic BI Pipeline
-- Creates clean destination tables for transformed e-commerce data

-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Create schema for clean data
CREATE SCHEMA IF NOT EXISTS clean;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- =====================================================
-- CLEAN SCHEMA - Destination tables for ETL
-- =====================================================

-- Users dimension table (deduplicated)
CREATE TABLE IF NOT EXISTS clean.dim_users (
    user_key SERIAL PRIMARY KEY,
    user_id VARCHAR(20) UNIQUE NOT NULL,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(255),
    phone VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Products dimension table
CREATE TABLE IF NOT EXISTS clean.dim_products (
    product_key SERIAL PRIMARY KEY,
    product_name VARCHAR(255) UNIQUE NOT NULL,
    category VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Locations dimension table
CREATE TABLE IF NOT EXISTS clean.dim_locations (
    location_key SERIAL PRIMARY KEY,
    city VARCHAR(100),
    state VARCHAR(10),
    UNIQUE(city, state),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Date dimension table
CREATE TABLE IF NOT EXISTS clean.dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE UNIQUE NOT NULL,
    day_of_week INTEGER,
    day_of_month INTEGER,
    day_of_year INTEGER,
    week_of_year INTEGER,
    month INTEGER,
    month_name VARCHAR(20),
    quarter INTEGER,
    year INTEGER,
    is_weekend BOOLEAN,
    is_holiday BOOLEAN DEFAULT FALSE
);

-- Orders fact table (cleaned)
CREATE TABLE IF NOT EXISTS clean.fact_orders (
    order_key SERIAL PRIMARY KEY,
    order_id VARCHAR(20) UNIQUE NOT NULL,
    user_key INTEGER REFERENCES clean.dim_users(user_key),
    product_key INTEGER REFERENCES clean.dim_products(product_key),
    location_key INTEGER REFERENCES clean.dim_locations(location_key),
    date_key INTEGER REFERENCES clean.dim_date(date_key),
    order_date DATE NOT NULL,
    unit_price DECIMAL(10, 2),
    quantity INTEGER,
    discount_percent DECIMAL(5, 2),
    total_amount DECIMAL(12, 2),
    payment_method VARCHAR(50),
    order_status VARCHAR(50),
    etl_batch_id VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for performance
CREATE INDEX IF NOT EXISTS idx_fact_orders_user ON clean.fact_orders(user_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_product ON clean.fact_orders(product_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_date ON clean.fact_orders(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_order_date ON clean.fact_orders(order_date);
CREATE INDEX IF NOT EXISTS idx_fact_orders_status ON clean.fact_orders(order_status);

-- =====================================================
-- STAGING SCHEMA - For raw data landing
-- =====================================================

-- Staging table for raw CSV data
CREATE TABLE IF NOT EXISTS staging.raw_orders (
    id SERIAL PRIMARY KEY,
    order_id VARCHAR(20),
    user_id VARCHAR(20),
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(255),
    phone VARCHAR(50),
    order_date VARCHAR(100),  -- Kept as VARCHAR due to inconsistent formats
    product_name VARCHAR(255),
    category VARCHAR(100),
    unit_price VARCHAR(50),
    quantity VARCHAR(20),
    discount_percent VARCHAR(20),
    total_amount VARCHAR(50),
    payment_method VARCHAR(50),
    shipping_city VARCHAR(100),
    shipping_state VARCHAR(10),
    order_status VARCHAR(50),
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    etl_batch_id VARCHAR(50)
);

-- =====================================================
-- ANALYTICS SCHEMA - For aggregated views and reports
-- =====================================================

-- Daily sales summary
CREATE TABLE IF NOT EXISTS analytics.daily_sales_summary (
    summary_date DATE PRIMARY KEY,
    total_orders INTEGER,
    total_revenue DECIMAL(14, 2),
    avg_order_value DECIMAL(10, 2),
    unique_customers INTEGER,
    top_category VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Product performance
CREATE TABLE IF NOT EXISTS analytics.product_performance (
    product_key INTEGER PRIMARY KEY REFERENCES clean.dim_products(product_key),
    total_quantity_sold INTEGER,
    total_revenue DECIMAL(14, 2),
    avg_discount DECIMAL(5, 2),
    order_count INTEGER,
    return_rate DECIMAL(5, 4),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Customer segments
CREATE TABLE IF NOT EXISTS analytics.customer_segments (
    user_key INTEGER PRIMARY KEY REFERENCES clean.dim_users(user_key),
    segment_name VARCHAR(50),
    total_orders INTEGER,
    total_spent DECIMAL(14, 2),
    avg_order_value DECIMAL(10, 2),
    first_order_date DATE,
    last_order_date DATE,
    days_since_last_order INTEGER,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ETL job tracking
CREATE TABLE IF NOT EXISTS analytics.etl_job_log (
    job_id SERIAL PRIMARY KEY,
    job_name VARCHAR(100) NOT NULL,
    batch_id VARCHAR(50),
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP,
    status VARCHAR(20) NOT NULL,
    rows_processed INTEGER,
    rows_inserted INTEGER,
    rows_updated INTEGER,
    rows_rejected INTEGER,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- LLM Query Audit Log - Track all LLM-generated SQL for observability
CREATE TABLE IF NOT EXISTS analytics.llm_query_audit (
    audit_id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    question TEXT NOT NULL,
    generated_sql TEXT,
    execution_status VARCHAR(20) NOT NULL,  -- 'success', 'error', 'blocked'
    execution_time_ms DECIMAL(10, 2),
    row_count INTEGER,
    error_message TEXT,
    model_name VARCHAR(50) DEFAULT 'llama2'
);

-- Indexes for audit log queries
CREATE INDEX IF NOT EXISTS idx_llm_audit_timestamp ON analytics.llm_query_audit(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_llm_audit_status ON analytics.llm_query_audit(execution_status);

-- =====================================================
-- POPULATE DATE DIMENSION (2020-2030)
-- =====================================================

INSERT INTO clean.dim_date (date_key, full_date, day_of_week, day_of_month, day_of_year, week_of_year, month, month_name, quarter, year, is_weekend)
SELECT 
    TO_CHAR(datum, 'YYYYMMDD')::INTEGER AS date_key,
    datum AS full_date,
    EXTRACT(DOW FROM datum) AS day_of_week,
    EXTRACT(DAY FROM datum) AS day_of_month,
    EXTRACT(DOY FROM datum) AS day_of_year,
    EXTRACT(WEEK FROM datum) AS week_of_year,
    EXTRACT(MONTH FROM datum) AS month,
    TO_CHAR(datum, 'Month') AS month_name,
    EXTRACT(QUARTER FROM datum) AS quarter,
    EXTRACT(YEAR FROM datum) AS year,
    EXTRACT(DOW FROM datum) IN (0, 6) AS is_weekend
FROM (
    SELECT '2020-01-01'::DATE + sequence.day AS datum
    FROM generate_series(0, 4017) AS sequence(day)
) DQ
ON CONFLICT (date_key) DO NOTHING;

-- =====================================================
-- HELPER FUNCTIONS
-- =====================================================

-- Function to get or create user key
CREATE OR REPLACE FUNCTION clean.get_or_create_user_key(
    p_user_id VARCHAR(20),
    p_first_name VARCHAR(100),
    p_last_name VARCHAR(100),
    p_email VARCHAR(255),
    p_phone VARCHAR(50)
) RETURNS INTEGER AS $$
DECLARE
    v_user_key INTEGER;
BEGIN
    SELECT user_key INTO v_user_key
    FROM clean.dim_users
    WHERE user_id = p_user_id;
    
    IF v_user_key IS NULL THEN
        INSERT INTO clean.dim_users (user_id, first_name, last_name, email, phone)
        VALUES (p_user_id, p_first_name, p_last_name, p_email, p_phone)
        RETURNING user_key INTO v_user_key;
    END IF;
    
    RETURN v_user_key;
END;
$$ LANGUAGE plpgsql;

-- Function to get or create product key
CREATE OR REPLACE FUNCTION clean.get_or_create_product_key(
    p_product_name VARCHAR(255),
    p_category VARCHAR(100)
) RETURNS INTEGER AS $$
DECLARE
    v_product_key INTEGER;
BEGIN
    SELECT product_key INTO v_product_key
    FROM clean.dim_products
    WHERE product_name = p_product_name;
    
    IF v_product_key IS NULL THEN
        INSERT INTO clean.dim_products (product_name, category)
        VALUES (p_product_name, p_category)
        RETURNING product_key INTO v_product_key;
    END IF;
    
    RETURN v_product_key;
END;
$$ LANGUAGE plpgsql;

-- Function to get or create location key
CREATE OR REPLACE FUNCTION clean.get_or_create_location_key(
    p_city VARCHAR(100),
    p_state VARCHAR(10)
) RETURNS INTEGER AS $$
DECLARE
    v_location_key INTEGER;
BEGIN
    SELECT location_key INTO v_location_key
    FROM clean.dim_locations
    WHERE city = p_city AND state = p_state;
    
    IF v_location_key IS NULL AND (p_city IS NOT NULL OR p_state IS NOT NULL) THEN
        INSERT INTO clean.dim_locations (city, state)
        VALUES (p_city, p_state)
        ON CONFLICT (city, state) DO NOTHING
        RETURNING location_key INTO v_location_key;
        
        -- If insert didn't return (due to conflict), fetch it
        IF v_location_key IS NULL THEN
            SELECT location_key INTO v_location_key
            FROM clean.dim_locations
            WHERE city = p_city AND state = p_state;
        END IF;
    END IF;
    
    RETURN v_location_key;
END;
$$ LANGUAGE plpgsql;

-- Grant permissions (adjust as needed)
GRANT ALL PRIVILEGES ON SCHEMA clean TO postgres;
GRANT ALL PRIVILEGES ON SCHEMA staging TO postgres;
GRANT ALL PRIVILEGES ON SCHEMA analytics TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA clean TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA staging TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA analytics TO postgres;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA clean TO postgres;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA staging TO postgres;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA analytics TO postgres;

-- Summary
DO $$
BEGIN
    RAISE NOTICE 'Database initialization complete!';
    RAISE NOTICE 'Schemas created: clean, staging, analytics';
    RAISE NOTICE 'Tables created in clean schema: dim_users, dim_products, dim_locations, dim_date, fact_orders';
    RAISE NOTICE 'Tables created in staging schema: raw_orders';
    RAISE NOTICE 'Tables created in analytics schema: daily_sales_summary, product_performance, customer_segments, etl_job_log';
END $$;
