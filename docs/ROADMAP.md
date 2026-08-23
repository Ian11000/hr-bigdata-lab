# Roadmap - hr-bigdata-lab

## Phase 1: Environment — done
- [x] Set up Docker Compose with Spark
- [x] Test basic PySpark connectivity (`notebooks/01_spark_setup.ipynb`)

## Phase 2: Core Processing — done
- [x] Synthetic HR dataset generator (`src/pyspark_jobs/generate_data.py`)
- [x] Load and transform HR datasets using PySpark (`src/pyspark_jobs/attrition_analysis.py`)
- [x] Performance benchmarking vs Pandas (`src/pyspark_jobs/benchmark.py`)
- [x] Unit tests for data generation and transformations (`tests/`)

## Phase 3: Scale & Hive
- [x] Introduce larger datasets (millions of rows, partitioned Parquet) — vectorized `generate_data.py`, `--format parquet --partition-by`
- [ ] Use Hive for SQL-on-Hadoop
- [ ] Add a Hive metastore + HDFS services to `docker-compose.yml`

## Phase 4: HR Analytics Use Case
- [ ] Build end-to-end attrition or compensation analytics pipeline
- [ ] Document learnings and architecture decisions
