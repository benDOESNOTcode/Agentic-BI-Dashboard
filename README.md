# 🤖 Agentic Business Intelligence Pipeline

A complete, containerized data pipeline for e-commerce analytics with AI-powered natural language queries.

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           Docker Network                                     │
│                                                                             │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐                  │
│  │   React      │    │   FastAPI    │    │   Ollama     │                  │
│  │   Frontend   │───▶│   Backend    │───▶│   LLM        │                  │
│  │   :3000      │    │   :8000      │    │   :11434     │                  │
│  └──────────────┘    └──────┬───────┘    └──────────────┘                  │
│                             │                                               │
│                             ▼                                               │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │                        PostgreSQL :5432                               │  │
│  │   ┌─────────────┐    ┌─────────────┐    ┌─────────────┐              │  │
│  │   │   staging   │    │    clean    │    │  analytics  │              │  │
│  │   │   schema    │    │   schema    │    │   schema    │              │  │
│  │   └─────────────┘    └─────────────┘    └─────────────┘              │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                             ▲                                               │
│                             │                                               │
│  ┌──────────────────────────┴───────────────────────────────────────────┐  │
│  │                     Apache Spark Cluster                              │  │
│  │   ┌─────────────┐         ┌─────────────┐                            │  │
│  │   │   Master    │────────▶│   Worker    │                            │  │
│  │   │   :7077     │         │             │                            │  │
│  │   └─────────────┘         └─────────────┘                            │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                             ▲                                               │
│                             │                                               │
│  ┌──────────────────────────┴───────────────────────────────────────────┐  │
│  │                     Apache Airflow                                    │  │
│  │   ┌─────────────┐         ┌─────────────┐                            │  │
│  │   │  Webserver  │         │  Scheduler  │                            │  │
│  │   │   :8080     │         │             │                            │  │
│  │   └─────────────┘         └─────────────┘                            │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- 8GB+ RAM recommended
- Python 3.10+ (for local development)

### 1. Start the Stack

```bash
# Clone and navigate to directory
cd pipes

# Start all services
docker-compose up -d

# Watch logs
docker-compose logs -f
```

### 2. Generate Sample Data

```bash
# Run data generation script
docker-compose exec backend python /app/data/../scripts/generate_data.py

# Or locally
python scripts/generate_data.py
```

### 3. Run the ETL Pipeline

Option A: Via Airflow UI
1. Open http://localhost:8080 (admin/admin)
2. Enable `generate_sample_data` DAG and trigger
3. Enable `daily_ecommerce_etl` DAG and trigger

Option B: Direct Spark Submit
```bash
docker-compose exec spark-master spark-submit \
  --packages org.postgresql:postgresql:42.6.0 \
  /opt/spark/scripts/etl_job.py
```

### 4. Access the Dashboard

- **React Dashboard**: http://localhost:3000
- **Airflow UI**: http://localhost:8080 (admin/admin)
- **FastAPI Docs**: http://localhost:8000/docs
- **Spark UI**: http://localhost:8081

## 📁 Project Structure

```
pipes/
├── docker-compose.yml      # Container orchestration
├── init.sql                # PostgreSQL schema
├── init-airflow-db.sh      # Airflow DB setup
├── .env                    # Environment variables
│
├── backend/                # FastAPI + LangChain
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py
│
├── frontend/               # React Dashboard
│   ├── Dockerfile
│   ├── package.json
│   ├── public/
│   └── src/
│       ├── App.js
│       └── index.css
│
├── dags/                   # Airflow DAGs
│   └── daily_etl.py
│
├── scripts/                # ETL Scripts
│   ├── generate_data.py    # Sample data generator
│   └── etl_job.py          # PySpark ETL job
│
├── data/                   # Data files (generated)
├── logs/                   # Airflow logs
└── plugins/                # Airflow plugins
```

## 🔧 Services

| Service | Port | Description |
|---------|------|-------------|
| PostgreSQL | 5432 | Data warehouse |
| Airflow Webserver | 8080 | DAG orchestration UI |
| FastAPI Backend | 8000 | REST API + LLM |
| React Frontend | 3000 | Analytics dashboard |
| Spark Master | 7077/8081 | ETL processing |
| Ollama | 11434 | Local LLM inference |

## 📊 Database Schema

### Staging Schema
- `raw_orders` - Landing table for raw CSV data

### Clean Schema (Star Schema)
- `dim_users` - Customer dimension
- `dim_products` - Product dimension
- `dim_locations` - Location dimension
- `dim_date` - Date dimension
- `fact_orders` - Orders fact table

### Analytics Schema
- `daily_sales_summary` - Aggregated daily metrics
- `product_performance` - Product analytics
- `customer_segments` - Customer segmentation
- `etl_job_log` - Pipeline audit log

## 🤖 AI Features

The FastAPI backend integrates with Ollama for natural language to SQL:

```bash
# Pull a model first
docker-compose exec ollama ollama pull llama2

# Or use codellama for better SQL
docker-compose exec ollama ollama pull codellama
```

Then ask questions in the dashboard like:
- "What are the top 5 products by revenue?"
- "Show me daily sales for last week"
- "Which customers have spent the most?"

## 🔄 Pipeline Schedule

The ETL pipeline runs daily at 2 AM via Airflow:

1. **check_source_file** - Validates CSV exists
2. **run_spark_etl** - Executes PySpark job
3. **validate_data** - Verifies data in PostgreSQL
4. **update_analytics** - Refreshes summary tables
5. **log_metrics** - Records execution metrics

## 🛠️ Development

### Local Python Setup

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # or venv\Scripts\activate on Windows

# Install dependencies
pip install -r backend/requirements.txt
pip install pyspark pandas

# Run data generator
python scripts/generate_data.py

# Run ETL locally (requires local Spark)
python scripts/etl_job.py
```

### Rebuild Containers

```bash
# Rebuild specific service
docker-compose build backend
docker-compose up -d backend

# Rebuild all
docker-compose build
docker-compose up -d --force-recreate
```

## 📝 Configuration

Key environment variables in `.env`:

```env
POSTGRES_PASSWORD=postgres    # Database password
OLLAMA_BASE_URL=http://ollama:11434
REACT_APP_API_URL=http://localhost:8000
```

## 🧹 Cleanup

```bash
# Stop all services
docker-compose down

# Remove volumes (⚠️ deletes data)
docker-compose down -v

# Remove everything
docker-compose down -v --rmi all
```

## 📚 Next Steps

1. **Add more DAGs** - Data quality checks, ML pipelines
2. **Enhance LLM** - Use RAG with schema documentation
3. **Add monitoring** - Prometheus + Grafana
4. **Scale Spark** - Add more workers for larger data
5. **Add tests** - pytest for backend, Jest for frontend

## 📄 License

MIT License - Feel free to use for learning and projects.
