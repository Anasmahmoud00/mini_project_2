# NYC Taxi Data - Spark Performance Case Study

## Overview
This project contains a comprehensive performance evaluation of Apache Spark using the **New York City Yellow Taxi Trip Records (2015)**. The codebase is organized strictly by API type (SQL, DataFrame, RDD) to facilitate a direct comparison of execution times and the impact of the Catalyst Optimizer.

---

## 📂 Project Structure

The repository is built to be modular and is cleanly organized by API type:

```text
spark_case_study/
├── common/             # Shared schema, data pipeline, and config logic
├── dataframe/          # DataFrame API: Query specifications and runner script
├── rdd/                # RDD API: Query specifications and runner script
├── sql/                # SQL API: Query specifications and runner script
├── report_assets/      # Auto-generated outputs (Explain plans, metrics, graphs)
├── docker-compose.yml  # Cluster configuration (Hadoop HDFS + Spark Ecosystem)
└── README.md           # Instructions for execution (This file)
```

---

## 🛠️ Cluster Configuration
To simulate a real-world Big Data environment, this project runs on a distributed, multi-container Docker cluster locally. The configuration is defined in the `docker-compose.yml` file.

The deployed cluster includes:
- **HDFS Layer:** 1 NameNode, 2 DataNodes, 2 NodeManagers, 1 ResourceManager.
- **Spark Layer:** 1 Master Node, 2 Worker Nodes.

### Scalability Tests
The cluster is dynamically scalable. If you are conducting scalability tests to observe performance improvements with more computing power, you can increase the number of Spark workers via Docker compose:
```bash
# Example: Scale Spark up to 4 parallel worker instances
docker compose up -d --scale spark-worker=4
```

---

## 🚀 Instructions to Run

### Step 1: Start the Distributed Cluster
Navigate your terminal (CMD) to the directory containing `docker-compose.yml` and start the Hadoop/Spark ecosystem:
```cmd
docker compose up -d
```
*(Wait a few moments for the NameNode and Spark Master to initialize fully).*

### Step 2: Prepare the Dataset
The raw CSV must be cleaned, filtered, and converted into an optimized, partitioned **Parquet** format on the HDFS node before running the benchmark queries.
```cmd
docker exec -it -e PYSPARK_PYTHON=python3 spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /tmp/project/spark_case_study/prepare_dataset.py
```

### Step 3: Execute the Benchmarking Suites
You must run the three API benchmarking suites individually. Each script will automatically run all 10 analytical queries and export the execution times, memory usage, and physical plans strictly to the `report_assets/` directory.

**1. Run SQL Queries:**
```cmd
docker exec -it -e PYSPARK_PYTHON=python3 spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /tmp/project/spark_case_study/sql/run_sql_queries.py
```

**2. Run DataFrame Queries:**
```cmd
docker exec -it -e PYSPARK_PYTHON=python3 spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /tmp/project/spark_case_study/dataframe/run_dataframe_queries.py
```

**3. Run RDD Queries:**
```cmd
docker exec -it -e PYSPARK_PYTHON=python3 spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /tmp/project/spark_case_study/rdd/run_rdd_queries.py
```

### Step 4: Cleanup
To shut down the cluster safely and remove the computing containers once execution is complete, run:
```cmd
docker compose down
```
