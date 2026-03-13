"""
daily_etl.py
------------
Airflow DAG that triggers the PySpark ETL job daily.
This DAG orchestrates the e-commerce data pipeline:
1. Validates source data exists
2. Triggers PySpark ETL job
3. Validates data in PostgreSQL
4. Sends notification on completion
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.trigger_rule import TriggerRule
import os
import logging

# Configuration
CONFIG = {
    "data_path": "/opt/airflow/data/raw_sales_data.csv",
    "spark_script": "/opt/spark/work/scripts/etl_job.py",
    "spark_master": "spark://spark-master:7077",
    "postgres_conn_id": "postgres_ecommerce",
}

# Default DAG arguments
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["data-alerts@company.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

# DAG definition
dag = DAG(
    dag_id="daily_ecommerce_etl",
    default_args=default_args,
    description="Daily ETL pipeline for e-commerce sales data",
    schedule_interval="0 2 * * *",  # Run daily at 2 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "ecommerce", "pyspark", "daily"],
    doc_md="""
    ## Daily E-commerce ETL Pipeline
    
    This DAG runs a daily ETL process that:
    1. **Validates** source CSV file exists
    2. **Executes** PySpark job to clean and transform data
    3. **Verifies** data was loaded correctly to PostgreSQL
    4. **Logs** pipeline metrics
    
    ### Dependencies
    - Apache Spark cluster (spark-master:7077)
    - PostgreSQL database (postgres:5432)
    - Source data file at `/opt/airflow/data/raw_sales_data.csv`
    
    ### Contacts
    - **Owner**: Data Engineering Team
    - **On-call**: data-alerts@company.com
    """,
)


def check_source_file(**context):
    """Check if source CSV file exists."""
    logger = logging.getLogger(__name__)
    data_path = CONFIG["data_path"]
    
    if os.path.exists(data_path):
        file_size = os.path.getsize(data_path)
        logger.info(f"Source file found: {data_path}")
        logger.info(f"File size: {file_size:,} bytes")
        
        # Push file info to XCom for downstream tasks
        context["ti"].xcom_push(key="source_file_size", value=file_size)
        return "file_exists"
    else:
        logger.error(f"Source file not found: {data_path}")
        return "file_missing"


def validate_postgres_data(**context):
    """Validate data was loaded into PostgreSQL."""
    logger = logging.getLogger(__name__)
    
    try:
        # Create connection (using default postgres connection)
        hook = PostgresHook(postgres_conn_id="postgres_default")
        
        # Check row counts
        queries = {
            "staging_orders": "SELECT COUNT(*) FROM staging.raw_orders",
            "dim_users": "SELECT COUNT(*) FROM clean.dim_users",
            "dim_products": "SELECT COUNT(*) FROM clean.dim_products",
        }
        
        results = {}
        for name, query in queries.items():
            try:
                result = hook.get_first(query)
                results[name] = result[0] if result else 0
                logger.info(f"{name}: {results[name]:,} rows")
            except Exception as e:
                logger.warning(f"Could not query {name}: {e}")
                results[name] = 0
        
        # Validation checks
        if results.get("staging_orders", 0) == 0:
            raise ValueError("No data found in staging.raw_orders table")
        
        # Push results to XCom
        context["ti"].xcom_push(key="row_counts", value=results)
        
        return results
        
    except Exception as e:
        logger.error(f"Validation failed: {e}")
        raise


def log_pipeline_metrics(**context):
    """Log pipeline execution metrics."""
    logger = logging.getLogger(__name__)
    ti = context["ti"]
    
    # Get metrics from XCom
    source_file_size = ti.xcom_pull(key="source_file_size", task_ids="check_source_file")
    row_counts = ti.xcom_pull(key="row_counts", task_ids="validate_data")
    
    logger.info("=" * 50)
    logger.info("Pipeline Execution Summary")
    logger.info("=" * 50)
    logger.info(f"Execution Date: {context['execution_date']}")
    logger.info(f"Source File Size: {source_file_size:,} bytes" if source_file_size else "N/A")
    
    if row_counts:
        for table, count in row_counts.items():
            logger.info(f"  {table}: {count:,} rows")
    
    logger.info("=" * 50)


def handle_failure(**context):
    """Handle pipeline failure."""
    logger = logging.getLogger(__name__)
    logger.error("Pipeline failed! Sending alert...")
    
    # In production, integrate with PagerDuty, Slack, etc.
    # For now, just log the failure
    logger.error(f"DAG: {context['dag'].dag_id}")
    logger.error(f"Task: {context['task'].task_id}")
    logger.error(f"Execution Date: {context['execution_date']}")


# Task definitions
with dag:
    
    # Start task
    start = EmptyOperator(
        task_id="start",
        doc="Pipeline start marker"
    )
    
    # Check source file exists
    check_source = BranchPythonOperator(
        task_id="check_source_file",
        python_callable=check_source_file,
        provide_context=True,
        doc="Verify source CSV file exists before processing"
    )
    
    # Source file exists - continue pipeline
    file_exists = EmptyOperator(
        task_id="file_exists",
        doc="Source file validation passed"
    )
    
    # Source file missing - fail pipeline
    file_missing = PythonOperator(
        task_id="file_missing",
        python_callable=handle_failure,
        provide_context=True,
        doc="Handle missing source file"
    )
    
    # Run PySpark ETL job
    run_spark_etl = BashOperator(
        task_id="run_spark_etl",
        bash_command="""
            # Submit Spark job to cluster
            spark-submit \
                --master {{ params.spark_master }} \
                --deploy-mode client \
                --driver-memory 2g \
                --executor-memory 2g \
                --executor-cores 2 \
                --packages org.postgresql:postgresql:42.6.0 \
                --conf spark.sql.legacy.timeParserPolicy=LEGACY \
                {{ params.spark_script }}
        """,
        params={
            "spark_master": CONFIG["spark_master"],
            "spark_script": CONFIG["spark_script"],
        },
        env={
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB": "ecommerce",
            "POSTGRES_USER": "postgres",
            "POSTGRES_PASSWORD": "postgres",
            "INPUT_PATH": CONFIG["data_path"],
            "PYSPARK_PYTHON": "python3",
        },
        doc="Execute PySpark ETL job on Spark cluster"
    )
    
    # Alternative: Run ETL locally (for development/testing)
    run_etl_local = BashOperator(
        task_id="run_etl_local",
        bash_command="""
            cd /opt/airflow/scripts && \
            python etl_job.py
        """,
        env={
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB": "ecommerce",
            "POSTGRES_USER": "postgres",
            "POSTGRES_PASSWORD": "postgres",
            "INPUT_PATH": CONFIG["data_path"],
        },
        doc="Run ETL job locally (fallback/dev mode)",
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    
    # Validate data in PostgreSQL
    validate_data = PythonOperator(
        task_id="validate_data",
        python_callable=validate_postgres_data,
        provide_context=True,
        doc="Validate ETL job loaded data correctly"
    )
    
    # Update analytics aggregations
    update_analytics = PostgresOperator(
        task_id="update_analytics",
        postgres_conn_id="postgres_default",
        sql="""
            -- Update daily sales summary
            INSERT INTO analytics.daily_sales_summary (
                summary_date,
                total_orders,
                total_revenue,
                avg_order_value,
                unique_customers,
                top_category,
                updated_at
            )
            SELECT 
                order_date,
                COUNT(DISTINCT order_id),
                COALESCE(SUM(total_amount), 0),
                COALESCE(AVG(total_amount), 0),
                COUNT(DISTINCT user_id),
                (
                    SELECT category 
                    FROM staging.raw_orders r2 
                    WHERE r2.order_date::date = r.order_date::date
                    GROUP BY category 
                    ORDER BY COUNT(*) DESC 
                    LIMIT 1
                ),
                NOW()
            FROM staging.raw_orders r
            WHERE order_date IS NOT NULL
            GROUP BY order_date
            ON CONFLICT (summary_date) 
            DO UPDATE SET 
                total_orders = EXCLUDED.total_orders,
                total_revenue = EXCLUDED.total_revenue,
                avg_order_value = EXCLUDED.avg_order_value,
                unique_customers = EXCLUDED.unique_customers,
                top_category = EXCLUDED.top_category,
                updated_at = NOW();
        """,
        doc="Update analytics summary tables",
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    
    # Log metrics
    log_metrics = PythonOperator(
        task_id="log_metrics",
        python_callable=log_pipeline_metrics,
        provide_context=True,
        doc="Log pipeline execution metrics"
    )
    
    # End task
    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        doc="Pipeline end marker"
    )
    
    # Define task dependencies
    start >> check_source >> [file_exists, file_missing]
    
    file_exists >> run_spark_etl >> validate_data >> update_analytics >> log_metrics >> end
    
    file_missing >> end


# Additional DAG for data generation (utility)
generate_data_dag = DAG(
    dag_id="generate_sample_data",
    default_args=default_args,
    description="Generate sample e-commerce data for testing",
    schedule_interval=None,  # Manual trigger only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["utility", "data-generation"],
)

with generate_data_dag:
    generate_task = BashOperator(
        task_id="generate_data",
        bash_command="cd /opt/airflow/scripts && python generate_data.py",
        doc="Generate 100K rows of sample e-commerce data"
    )
