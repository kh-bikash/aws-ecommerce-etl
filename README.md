# ☁️ AWS Glue PySpark ETL (Windows + LocalStack)

![Spark](https://img.shields.io/badge/Apache_Spark-3.5-orange?style=for-the-badge&logo=apachespark) ![AWS](https://img.shields.io/badge/AWS-Glue-232F3E?style=for-the-badge&logo=amazonwebservices) ![Python](https://img.shields.io/badge/Python-3.x-blue?style=for-the-badge&logo=python) ![Windows](https://img.shields.io/badge/Windows-Compatible-0078D6?style=for-the-badge&logo=windows)

A production-grade, **OS-agnostic** PySpark ETL pipeline designed to run seamlessly on **Windows local development environments** and **AWS Glue**. This project solves the notorious classic Hadoop `NativeIO` crashes on Windows without requiring complex `winutils.exe` hacks.

## 🚀 Features

-   **Cross-Platform Stability**: Runs on Windows, Linux, Docker, and AWS Glue without code changes.
-   **Smart Write Strategy**: Automatically detects Windows and switches to a **Pandas/PyArrow** based safe-write mechanism to bypass Hadoop `NativeIO` & `UnsatisfiedLinkError` crashes.
-   **Safe Partitioning**: Implements iterative partitioning to avoid PyArrow's "too many open files" limits on high-cardinality datasets.
-   **Local Mocking**: Simulates S3 (via `moto`) and Lambda execution locally for full end-to-end testing.
-   **Data Quality Checks**: Automatically quarantines bad records (missing IDs) to a separate S3 prefix/folder.

## 🛠️ Tech Stack

-   **ETL Engine**: PySpark (Apache Spark 3.x)
-   **Cloud SDK**: `boto3` (AWS SDK for Python)
-   **Testing**: `moto` (Mock AWS Services), `pytest` (implied structure)
-   **Format**: Parquet (Processed), JSON (Bad Records)

## 🏗️ Architecture

1.  **Ingest**: Reads raw CSV transaction data.
2.  **Validate**: Filters records with missing `transaction_id`.
3.  **Quarantine**: Writes invalid records to `s3://.../bad_records/` (JSON).
4.  **Transform**:
    -   Casts timestamps.
    -   Fills nulls (`0.0` for amounts, `Unknown` for categories).
    -   Derives partition columns (`event_date`).
5.  **Load**: Writes clean data to `s3://.../processed/` (Parquet, partitioned by date/category).
6.  **Trigger**: Simulates a Lambda function triggered by bad record files.

## ⚡ Quick Start

### Prerequisites
- Python 3.8+
- Java 8 or 11 (JAVA_HOME configured)
- Virtual Environment recommended

### Installation

```bash
# 1. Clone
git clone https://github.com/YOUR_USERNAME/aws-ecommerce-etl.git
cd aws-ecommerce-etl

# 2. Setup Venv
python -m venv venv
# Windows
.\venv\Scripts\activate
# Linux/Mac
source venv/bin/activate

# 3. Install Requirements
pip install -r requirements.txt
```

### Run Locally (Windows Safe Mode)

This runner simulates the entire AWS pipeline locally.

```bash
python tests/local_runner.py
```

*Expected Output:*
```text
🚀 STARTING LOCAL PIPELINE SIMULATION
...
🪟 Windows Detected: Bypassing Hadoop NativeIO using Pandas/PyArrow...
✅ Safe write (Pandas/Loop) complete...
🎉 PIPELINE SIMULATION COMPLETE
```

## 🐳 Docker Support

Don't want to install Java locally? Use Docker.

```bash
docker-compose up --build
```

## 🔧 The Windows Fix Explained

Spark on Windows often fails with `java.lang.UnsatisfiedLinkError: org.apache.hadoop.io.nativeio.NativeIO$Windows.access0`.

This project implements a **Hybrid Write Strategy**:
1.  **Driver Collection**: Data is collected to the driver (safe for ETL batch sizes).
2.  **Pandas/PyArrow**: We use Python's native file handling instead of Hadoop's connection layer.
3.  **Iterative Partitioning**: We manually iterate through partitions to prevent file handle limits.

This ensures your logic works locally on Windows but deploys to Glue using standard Spark Scalability.

## 📂 Project Structure

```
.
├── data/                   # Local data (gitignored)
├── etl/
│   └── glue_job.py         # Main Spark ETL script (Polyglot: Windows/Linux)
├── lambdas/
│   └── validation/         # Data quality Lambda
├── tests/
│   ├── local_runner.py     # Local integration test runner
│   └── generate_data.py    # Data generator script
└── docker-compose.yml      # Docker fallback
```

---
*Built with ❤️ for Data Engineers dealing with Windows.*
