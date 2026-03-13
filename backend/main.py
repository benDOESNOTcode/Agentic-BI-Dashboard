"""
main.py
-------
FastAPI backend for Agentic BI Pipeline
Provides REST API endpoints for:
- Data queries and analytics
- LLM-powered natural language to SQL
- Dashboard metrics
- LLM Query Auditing for production observability
"""

import os
import uuid
import json
import re
from datetime import datetime
from typing import Optional, List
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Depends, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session
import structlog

from langchain_community.llms import Ollama
from langchain.prompts import PromptTemplate
from langchain.chains import LLMChain

# Configure structured logging for audit trail
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.processors.JSONRenderer()
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger("llm_audit")

# Configuration
DATABASE_URL = (
    f"postgresql://{os.getenv('POSTGRES_USER', 'postgres')}:"
    f"{os.getenv('POSTGRES_PASSWORD', 'postgres')}@"
    f"{os.getenv('POSTGRES_HOST', 'localhost')}:"
    f"{os.getenv('POSTGRES_PORT', '5432')}/"
    f"{os.getenv('POSTGRES_DB', 'ecommerce')}"
)

OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434")

# Database setup
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


# Pydantic models
class HealthResponse(BaseModel):
    status: str
    timestamp: datetime
    database: str
    llm: str


class QueryRequest(BaseModel):
    question: str = Field(..., description="Natural language question about the data")
    

class QueryResponse(BaseModel):
    question: str
    sql_query: str
    results: List[dict]
    execution_time_ms: float


class SalesSummary(BaseModel):
    total_orders: int
    total_revenue: float
    avg_order_value: float
    unique_customers: int
    top_category: Optional[str]


class DailySales(BaseModel):
    date: str
    orders: int
    revenue: float


class ProductPerformance(BaseModel):
    product_name: str
    category: str
    total_sold: int
    revenue: float


# Audit log models
class QueryAuditLog(BaseModel):
    """Model for LLM query audit entries"""
    audit_id: int
    timestamp: datetime
    question: str
    generated_sql: Optional[str] = None
    execution_status: str  # success, error, blocked
    execution_time_ms: float
    row_count: Optional[int] = None
    error_message: Optional[str] = None
    model_name: str = "llama2"
    
    model_config = {"protected_namespaces": ()}


class QueryAuditListResponse(BaseModel):
    """Response model for audit log list"""
    total: int
    logs: List[QueryAuditLog]


# Audit logging functions
def log_llm_query(
    question: str,
    generated_sql: str,
    status: str,
    execution_time_ms: float,
    row_count: Optional[int] = None,
    error_message: Optional[str] = None,
    model_name: str = "llama2"
) -> str:
    """
    Log LLM-generated SQL query for auditing and prompt-tuning.
    Logs to both structured logger and database.
    Returns the audit log ID.
    """
    audit_id = str(uuid.uuid4())[:8]
    
    # Structured log entry
    log_entry = {
        "audit_id": audit_id,
        "question": question,
        "generated_sql": generated_sql,
        "status": status,
        "execution_time_ms": round(execution_time_ms, 2),
        "row_count": row_count,
        "error_message": error_message,
        "model": model_name,
    }
    
    # Log based on status
    if status == "success":
        logger.info("llm_query_success", **log_entry)
    elif status == "blocked":
        logger.warning("llm_query_blocked", **log_entry)
    else:
        logger.error("llm_query_error", **log_entry)
    
    # Store in database for persistence
    try:
        with engine.connect() as conn:
            conn.execute(text("""
                INSERT INTO analytics.llm_query_audit 
                (question, generated_sql, execution_status, 
                 execution_time_ms, row_count, error_message, model_name)
                VALUES (:question, :sql, :status, 
                        :exec_time, :rows, :error, :model)
            """), {
                "question": question,
                "sql": generated_sql,
                "status": status,
                "exec_time": execution_time_ms,
                "rows": row_count,
                "error": error_message,
                "model": model_name,
            })
            conn.commit()
    except Exception as e:
        logger.warning(f"Could not persist audit log to database: {e}")
    
    return audit_id


# Dependency for database session
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# LLM setup
def get_llm():
    """Get Ollama LLM instance."""
    try:
        return Ollama(
            base_url=OLLAMA_BASE_URL,
            model="llama2",  # or codellama, mistral, etc.
            temperature=0.1,
        )
    except Exception as e:
        logger.warning(f"Could not connect to Ollama: {e}")
        return None


# SQL generation prompt
SQL_PROMPT = PromptTemplate(
    input_variables=["question", "schema"],
    template="""You are a PostgreSQL expert. Generate a simple, correct SQL query.

Schema:
{schema}

Rules:
1. Use ONLY the columns listed in the schema - do not invent columns
2. For most questions, query staging.raw_orders directly - it has all the data
3. Cast VARCHAR numbers: total_amount::numeric, quantity::integer
4. Keep queries simple - avoid unnecessary JOINs
5. Use PostgreSQL syntax ONLY (never MySQL syntax)
6. For date filters use: CURRENT_DATE - INTERVAL '30 days'
7. NEVER use DATE_SUB, DATE_ADD, STR_TO_DATE, CURDATE(), or NOW()
8. Do not use GROUP BY when selecting only aggregate values (e.g., SUM/COUNT without dimensions)
9. Return ONLY the SQL query, no explanation

Question: {question}

SQL:"""
)

# Database schema for LLM context
DB_SCHEMA = """
Main table - use this for most queries:
staging.raw_orders:
  - order_id (VARCHAR)
  - user_id (VARCHAR)
  - first_name, last_name, email, phone (VARCHAR)
  - order_date (VARCHAR - cast to DATE with ::date)
  - product_name (VARCHAR)
  - category (VARCHAR) 
  - unit_price (VARCHAR - cast with ::numeric)
  - quantity (VARCHAR - cast with ::integer)
  - discount_percent (VARCHAR)
  - total_amount (VARCHAR - cast with ::numeric)
  - payment_method (VARCHAR)
  - shipping_city, shipping_state (VARCHAR)
  - order_status (VARCHAR)

Example queries:
- Top products: SELECT product_name, SUM(total_amount::numeric) as revenue FROM staging.raw_orders GROUP BY product_name ORDER BY revenue DESC LIMIT 10
- Orders by category: SELECT category, COUNT(*) FROM staging.raw_orders GROUP BY category
- Daily revenue: SELECT order_date::date, SUM(total_amount::numeric) FROM staging.raw_orders GROUP BY order_date::date
- Last 30 days revenue: SELECT SUM(total_amount::numeric) FROM staging.raw_orders WHERE order_date::date >= CURRENT_DATE - INTERVAL '30 days'
"""


def normalize_sql_for_postgres(sql_query: str) -> str:
    """Normalize common non-PostgreSQL patterns produced by LLMs."""
    normalized = sql_query

    # DATE_SUB(CURRENT_DATE, INTERVAL 30 DAY) -> CURRENT_DATE - INTERVAL '30 days'
    normalized = re.sub(
        r"DATE_SUB\(\s*CURRENT_DATE\s*,\s*INTERVAL\s+(\d+)\s+DAY\s*\)",
        r"CURRENT_DATE - INTERVAL '\\1 days'",
        normalized,
        flags=re.IGNORECASE,
    )

    # DATE_ADD(CURRENT_DATE, INTERVAL 7 DAY) -> CURRENT_DATE + INTERVAL '7 days'
    normalized = re.sub(
        r"DATE_ADD\(\s*CURRENT_DATE\s*,\s*INTERVAL\s+(\d+)\s+DAY\s*\)",
        r"CURRENT_DATE + INTERVAL '\\1 days'",
        normalized,
        flags=re.IGNORECASE,
    )

    # CURDATE() -> CURRENT_DATE
    normalized = re.sub(r"CURDATE\s*\(\s*\)", "CURRENT_DATE", normalized, flags=re.IGNORECASE)

    # NOW() -> CURRENT_TIMESTAMP
    normalized = re.sub(r"NOW\s*\(\s*\)", "CURRENT_TIMESTAMP", normalized, flags=re.IGNORECASE)

    return normalized


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan events."""
    logger.info("Starting Agentic BI Backend...")
    yield
    logger.info("Shutting down Agentic BI Backend...")


# FastAPI app
app = FastAPI(
    title="Agentic BI Pipeline API",
    description="REST API for e-commerce analytics with LLM-powered natural language queries",
    version="1.0.0",
    lifespan=lifespan,
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://frontend:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health", response_model=HealthResponse)
async def health_check(db: Session = Depends(get_db)):
    """Health check endpoint."""
    # Check database
    db_status = "healthy"
    try:
        db.execute(text("SELECT 1"))
    except Exception:
        db_status = "unhealthy"
    
    # Check LLM
    llm_status = "healthy" if get_llm() else "unavailable"
    
    return HealthResponse(
        status="healthy" if db_status == "healthy" else "degraded",
        timestamp=datetime.now(),
        database=db_status,
        llm=llm_status,
    )


@app.get("/api/summary", response_model=SalesSummary)
async def get_sales_summary(db: Session = Depends(get_db)):
    """Get overall sales summary."""
    try:
        result = db.execute(text("""
            SELECT 
                COUNT(DISTINCT order_id) as total_orders,
                COALESCE(SUM(total_amount::numeric), 0) as total_revenue,
                COALESCE(AVG(total_amount::numeric), 0) as avg_order_value,
                COUNT(DISTINCT user_id) as unique_customers
            FROM staging.raw_orders
            WHERE COALESCE(order_status, '') != 'Cancelled'
        """)).fetchone()
        
        top_category_result = db.execute(text("""
            SELECT category, COUNT(*) as cnt
            FROM staging.raw_orders
            WHERE category IS NOT NULL
            GROUP BY category
            ORDER BY cnt DESC
            LIMIT 1
        """)).fetchone()
        
        return SalesSummary(
            total_orders=result[0] or 0,
            total_revenue=float(result[1] or 0),
            avg_order_value=float(result[2] or 0),
            unique_customers=result[3] or 0,
            top_category=top_category_result[0] if top_category_result else None,
        )
    except Exception as e:
        logger.error(f"Error fetching summary: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/daily-sales", response_model=List[DailySales])
async def get_daily_sales(
    days: int = Query(30, ge=1, le=365),
    db: Session = Depends(get_db)
):
    """Get daily sales for the specified number of days."""
    try:
        results = db.execute(text("""
            SELECT 
                order_date::date as date,
                COUNT(DISTINCT order_id) as orders,
                COALESCE(SUM(total_amount::numeric), 0) as revenue
            FROM staging.raw_orders
            WHERE order_date IS NOT NULL
            GROUP BY order_date::date
            ORDER BY date DESC
            LIMIT :days
        """), {"days": days}).fetchall()
        
        return [
            DailySales(
                date=str(row[0]),
                orders=row[1],
                revenue=float(row[2])
            )
            for row in results
        ]
    except Exception as e:
        logger.error(f"Error fetching daily sales: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/products", response_model=List[ProductPerformance])
async def get_product_performance(
    limit: int = Query(10, ge=1, le=100),
    db: Session = Depends(get_db)
):
    """Get top performing products."""
    try:
        results = db.execute(text("""
            SELECT 
                product_name,
                category,
                COALESCE(SUM(quantity::integer), 0) as total_sold,
                COALESCE(SUM(total_amount::numeric), 0) as revenue
            FROM staging.raw_orders
            WHERE product_name IS NOT NULL
            GROUP BY product_name, category
            ORDER BY revenue DESC
            LIMIT :limit
        """), {"limit": limit}).fetchall()
        
        return [
            ProductPerformance(
                product_name=row[0],
                category=row[1] or "Unknown",
                total_sold=row[2],
                revenue=float(row[3])
            )
            for row in results
        ]
    except Exception as e:
        logger.error(f"Error fetching products: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/query", response_model=QueryResponse)
async def natural_language_query(
    request: QueryRequest,
    db: Session = Depends(get_db)
):
    """Execute a natural language query using LLM with full audit logging."""
    import time
    start_time = time.time()
    sql_query = ""
    
    llm = get_llm()
    if not llm:
        raise HTTPException(
            status_code=503,
            detail="LLM service unavailable. Please try again later."
        )
    
    try:
        # Generate SQL from natural language
        chain = LLMChain(llm=llm, prompt=SQL_PROMPT)
        sql_query = chain.run(question=request.question, schema=DB_SCHEMA)
        
        # Clean up the generated SQL
        sql_query = sql_query.strip()
        if sql_query.startswith("```"):
            sql_query = sql_query.split("```")[1]
            if sql_query.startswith("sql"):
                sql_query = sql_query[3:]
        sql_query = sql_query.strip()

        # Normalize common dialect mismatches (e.g., MySQL-style date functions)
        sql_query = normalize_sql_for_postgres(sql_query)
        
        # Safety check - only allow SELECT queries
        if not sql_query.upper().startswith("SELECT"):
            execution_time = (time.time() - start_time) * 1000
            # Audit log: blocked query
            log_llm_query(
                question=request.question,
                generated_sql=sql_query,
                status="blocked",
                execution_time_ms=execution_time,
                error_message="Non-SELECT query blocked"
            )
            raise HTTPException(
                status_code=400,
                detail="Only SELECT queries are allowed"
            )
        
        # Execute query
        results = db.execute(text(sql_query)).fetchall()
        
        # Convert to list of dicts
        result_dicts = [dict(row._mapping) for row in results[:100]]  # Limit to 100 rows
        
        execution_time = (time.time() - start_time) * 1000
        
        # Audit log: successful query
        log_llm_query(
            question=request.question,
            generated_sql=sql_query,
            status="success",
            execution_time_ms=execution_time,
            row_count=len(result_dicts)
        )
        
        return QueryResponse(
            question=request.question,
            sql_query=sql_query,
            results=result_dicts,
            execution_time_ms=execution_time,
        )
        
    except HTTPException:
        raise
    except Exception as e:
        execution_time = (time.time() - start_time) * 1000
        # Audit log: failed query
        log_llm_query(
            question=request.question,
            generated_sql=sql_query,
            status="error",
            execution_time_ms=execution_time,
            error_message=str(e)
        )
        logger.error(f"Query error: {e}")
        raise HTTPException(status_code=500, detail=f"Query failed: {str(e)}")


@app.get("/api/categories")
async def get_categories(db: Session = Depends(get_db)):
    """Get all product categories with counts."""
    try:
        results = db.execute(text("""
            SELECT 
                category,
                COUNT(*) as order_count,
                COALESCE(SUM(total_amount::numeric), 0) as total_revenue
            FROM staging.raw_orders
            WHERE category IS NOT NULL
            GROUP BY category
            ORDER BY total_revenue DESC
        """)).fetchall()
        
        return [
            {
                "category": row[0],
                "order_count": row[1],
                "total_revenue": float(row[2])
            }
            for row in results
        ]
    except Exception as e:
        logger.error(f"Error fetching categories: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/status-distribution")
async def get_status_distribution(db: Session = Depends(get_db)):
    """Get order status distribution."""
    try:
        results = db.execute(text("""
            SELECT 
                order_status,
                COUNT(*) as count
            FROM staging.raw_orders
            WHERE order_status IS NOT NULL
            GROUP BY order_status
            ORDER BY count DESC
        """)).fetchall()
        
        return [
            {"status": row[0], "count": row[1]}
            for row in results
        ]
    except Exception as e:
        logger.error(f"Error fetching status distribution: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/audit-logs", response_model=QueryAuditListResponse)
async def get_audit_logs(
    limit: int = 50,
    status: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """Retrieve LLM query audit logs for observability."""
    try:
        query = """
            SELECT 
                audit_id, timestamp, question, generated_sql,
                execution_status, execution_time_ms, row_count,
                error_message, model_name
            FROM analytics.llm_query_audit
            WHERE 1=1
        """
        params = {"limit": limit}
        
        if status:
            query += " AND execution_status = :status"
            params["status"] = status
        
        query += " ORDER BY timestamp DESC LIMIT :limit"
        
        results = db.execute(text(query), params).fetchall()
        
        logs = [
            QueryAuditLog(
                audit_id=row[0],
                timestamp=row[1],
                question=row[2],
                generated_sql=row[3],
                execution_status=row[4],
                execution_time_ms=row[5],
                row_count=row[6],
                error_message=row[7],
                model_name=row[8]
            )
            for row in results
        ]
        
        return QueryAuditListResponse(logs=logs, total=len(logs))
        
    except Exception as e:
        logger.error(f"Error fetching audit logs: {e}")
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, reload=True)
