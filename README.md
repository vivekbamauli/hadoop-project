# 🏅 Medallion Data Pipeline

A production-grade data engineering pipeline built on the **Medallion Architecture** (Bronze → Silver → Gold), orchestrated with Apache Airflow and powered by Apache Spark. Ingests data from MongoDB Atlas into an HDFS data lake with full incremental loading, SCD support, and analytics-ready gold tables.

---

## 📐 Architecture Overview

```
MongoDB Atlas
      │
      ▼
┌─────────────────────────────────────────────────────┐
│                  Apache Airflow 2.9                  │
│            (Daily DAG @ 02:00 UTC)                   │
└──────────┬──────────────────────────────────────────┘
           │  spark-submit
           ▼
┌──────────────────────────────────────────────────────┐
│                  HDFS Data Lake                       │
│                                                      │
│  🟤 Bronze          ⚪ Silver          🟡 Gold        │
│  Raw Parquet   →  Cleansed SCD   →  Aggregated       │
│  Daily partitioned  Type 1 & 2      Analytics        │
└──────────────────────────────────────────────────────┘
           │
           ▼
    Apache Hive (External Tables)
           │
           ▼
    BI / Dashboards
```

---

## 📦 Tech Stack

| Component | Technology |
|-----------|-----------|
| Orchestration | Apache Airflow 2.9 |
| Processing | Apache Spark 3.5.1 (PySpark) |
| Storage | HDFS (Hadoop 3.x) |
| Source Database | MongoDB Atlas (sample_training) |
| Metadata Store | PostgreSQL 15 |
| Query Layer | Apache Hive |
| Format | Parquet (Snappy compressed) |
| Containerization | Docker Compose |

---

## 📁 Project Structure

```
medallion_pipeline/
├── airflow/
│   └── dags/
│       └── medallion_pipeline_dag.py    # Airflow DAG definition
├── config/
│   └── pipeline_config.yaml            # Central configuration
├── docker/
│   ├── docker-compose.yml              # All services
│   ├── Dockerfile.airflow              # Custom Airflow image
│   └── hadoop.env                      # Hadoop environment vars
├── spark/
│   ├── jobs/
│   │   ├── bronze_ingestion.py         # Bronze layer job
│   │   ├── silver_processing.py        # Silver layer job
│   │   └── gold_aggregations.py        # Gold layer job
│   └── utils/
│       ├── common.py                   # Shared utilities
│       └── spark_session.py            # SparkSession factory
├── sql/
│   ├── metadata/
│   │   └── 01_create_metadata_tables.sql
│   └── hive/
│       └── create_external_tables.sql
├── scripts/
│   ├── setup_hdfs.sh
│   └── onboard_collection.py
├── tests/
│   └── test_silver_scd.py
├── run_pipeline.sh                     # Main entry point
└── requirements.txt
```

---

## 🗄️ Collections & Data

| Collection | Records | SCD Type | Description |
|------------|---------|----------|-------------|
| posts | 500 | SCD1 | Blog posts |
| companies | 9,500 | SCD2 | Company profiles (full history) |
| grades | 100,000 | SCD1 | Student grades |
| routes | 66,985 | SCD1 | Flight routes |
| inspections | 80,047 | SCD1 | Business inspections |
| trips | 10,000 | SCD1 | Bike trips |
| zips | 29,470 | SCD1 | US zip codes |

**Total: ~296,502 records**

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- 8GB+ RAM
- MongoDB Atlas account (free tier works)

### 1. Clone the repository
```bash
git clone https://github.com/vivekbamauli/hadoop-project.git
cd hadoop-project
```

### 2. Configure MongoDB connection
Edit `config/pipeline_config.yaml`:
```yaml
mongodb:
  uri: "mongodb+srv://username:password@cluster.mongodb.net/"
  database: "sample_training"
```

### 3. Run the pipeline
```bash
bash run_pipeline.sh
```

This will:
- Start all Docker containers (Airflow, Spark, Hadoop, PostgreSQL, MongoDB)
- Create HDFS folder structure
- Initialize PostgreSQL metadata tables
- Run Bronze → Silver → Gold for all 7 collections

### 4. Access UIs
| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow | http://localhost:8080 | admin / admin123 |
| Spark Master | http://localhost:8090 | - |
| HDFS NameNode | http://localhost:9870 | - |

---

## 🔄 Pipeline Layers

### 🟤 Bronze Layer
- Connects to MongoDB Atlas via Spark MongoDB Connector
- Watermark-based incremental loading (full load on first run)
- Adds audit columns: `load_date`, `pipeline_load_ts`, `source_collection`
- Serializes complex/nested fields to JSON string
- Writes Parquet partitioned by `load_date=YYYY-MM-DD`
- Advances watermark in PostgreSQL after successful load

### ⚪ Silver Layer
- Reads Bronze Parquet for the given `load_date`
- Applies collection-specific cleansing rules (nulls, type casting, drops)
- **SCD Type 1**: Upsert — new records overwrite existing
- **SCD Type 2**: Full history with `effective_date`, `expiry_date`, `is_current`, `version_number`
- Schema alignment handles type mismatches between runs
- Writes to HDFS silver path (overwrite mode)

### 🟡 Gold Layer
- Reads Silver data across all collections
- Produces 5 aggregated analytics tables:
  - `company_analytics` — companies grouped by category
  - `grade_analytics` — grades grouped by class
  - `route_analytics` — routes grouped by airport
  - `trip_analytics` — trips grouped by user type
  - `zip_analytics` — zip codes grouped by state

---

## ⚙️ Configuration

Key settings in `config/pipeline_config.yaml`:

```yaml
mongodb:
  uri: "mongodb+srv://..."
  database: "sample_training"

hdfs:
  base_path: "hdfs://namenode:9000/data-lake"
  bronze_path: "/data-lake/bronze"
  silver_path: "/data-lake/silver"
  gold_path: "/data-lake/gold"

spark:
  driver_memory: "2g"
  executor_memory: "2g"

airflow:
  schedule: "0 2 * * *"   # Daily at 02:00 UTC
```

---

## 🗃️ Metadata & Audit

All pipeline runs are tracked in PostgreSQL:

```sql
-- Check collection watermarks
SELECT collection_name, scd_type, last_loaded_timestamp
FROM collections_metadata;

-- View audit log
SELECT collection_name, layer, status, records_loaded, secs, started
FROM pipeline_audit
ORDER BY started DESC;
```

---

## 🔁 Incremental Loading

The pipeline uses watermark-based incremental loading:
- On **first run** (watermark = `1970-01-01`): full load of all documents
- On **subsequent runs**: only loads documents updated since last watermark
- Watermark is stored per-collection in PostgreSQL
- To force a full reload:

```bash
# Reset all watermarks
docker exec medallion-postgres psql -U pipeline_user -d pipeline_metadata -c "
UPDATE collections_metadata SET last_loaded_timestamp = '1970-01-01 00:00:00';"

# Clear HDFS
docker exec medallion-namenode bash -c "
hdfs dfs -rm -r -f /data-lake/bronze/*
hdfs dfs -rm -r -f /data-lake/silver/*
hdfs dfs -rm -r -f /data-lake/gold/*"

# Re-run
bash run_pipeline.sh
```

---

## 🧪 Testing

```bash
# Run unit tests
python -m pytest tests/

# Test a single collection manually
docker exec medallion-airflow-scheduler \
  spark-submit \
  --master local[2] \
  --py-files /opt/medallion_pipeline/spark/utils.zip \
  /opt/medallion_pipeline/spark/jobs/bronze_ingestion.py \
  --collection posts
```

---

## 📊 Expected Output

After a successful run:
```
Bronze:  7 files  (~296,502 records)
Silver:  7 files  (~296,502 records)
Gold:    5 files  (aggregated analytics)

Audit Log:
 collection   | layer  | status  | records  | secs
 -------------|--------|---------|----------|------
 posts        | bronze | SUCCESS | 500      | 25s
 companies    | bronze | SUCCESS | 9500     | 44s
 grades       | bronze | SUCCESS | 100000   | 35s
 ...
 gold_layer   | gold   | SUCCESS | -        | 19s
```

---

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/my-feature`
3. Commit changes: `git commit -m "Add my feature"`
4. Push: `git push origin feature/my-feature`
5. Open a Pull Request

---

## 📄 License

MIT License — free to use and modify.

---

## 👤 Author

**Vivek Bamauli**  
GitHub: [@vivekbamauli](https://github.com/vivekbamauli)
# hadoop-project
# hadoop-project
