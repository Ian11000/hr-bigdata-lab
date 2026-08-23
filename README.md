## hr-bigdata-lab

**Big Data Processing Lab** using Docker, PySpark, and Hadoop ecosystem — applied to HR analytics.

### Overview
This is a learning + demonstration project focused on big data technologies. It uses a Docker-based environment to simulate realistic data volumes and processing patterns commonly found in HR analytics (employee data, attrition, compensation, performance, recruitment).

### Key Features
- Docker Compose setup for a local Spark cluster
- Synthetic HR dataset generator (`generate_data.py`)
- PySpark pipeline for cleaning + attrition/salary analytics
- Pandas vs PySpark benchmark script
- Hive tables and SQL-on-Hadoop (planned)
- HR-specific analytics use cases at scale (planned)

### Tech Stack
- Docker & Docker Compose
- PySpark
- Hadoop (HDFS + YARN)
- Hive
- Python

### Project Structure
```
hr-bigdata-lab/
├── README.md
├── docker-compose.yml
├── requirements.txt
├── pyproject.toml
├── .gitignore
├── src/
│   └── pyspark_jobs/
│       ├── spark_session.py     # shared SparkSession factory
│       ├── generate_data.py     # synthetic HR employee dataset
│       ├── attrition_analysis.py  # clean + attrition/salary analytics
│       └── benchmark.py         # Pandas vs PySpark timing comparison
├── tests/
├── data/
├── notebooks/
└── docs/
```

### Getting Started
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install -e .

# (optional) start a local Spark cluster
docker compose up -d

# generate a synthetic dataset, then run the analytics job
python -m pyspark_jobs.generate_data --rows 50000
python -m pyspark_jobs.attrition_analysis
python -m pyspark_jobs.benchmark

# run tests
pytest
```

### Roadmap
- Phase 1: Docker environment setup (Hadoop + Spark) — done
- Phase 2: Basic PySpark data processing — done
- Phase 3: Hive integration + larger datasets
- Phase 4: End-to-end HR analytics use case at scale

See [docs/ROADMAP.md](docs/ROADMAP.md) for details.

### Domain Focus
**Human Resources (HR)** — Employee lifecycle, compensation, attrition, recruitment analytics

---

*Part of a 4-project Data Engineering portfolio.*