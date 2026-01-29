# Local Spark Cluster to process Parquet files from S3 using Python

A Podman Compose setup for running a local Apache Spark 4.1.1 cluster with built-in S3 support via MinIO.

## Components

| Service | Port | Description |
|---------|------|-------------|
| MinIO | 9000, 9001 | S3-compatible object storage |
| Spark Master | 8080, 7077 | Spark cluster manager |
| Spark Worker 1 | 8081 | Spark executor node (2 cores, 2GB RAM) |
| Spark Worker 2 | 8082 | Spark executor node (2 cores, 2GB RAM) |

## Quick Start

### 0. Init environment

```bash
uv sync
```

### 1. Start the cluster

```bash
cd containers
podman compose up -d --build
```

### 2. Verify services are running

```bash
podman compose ps
```

### 3. Generate sample data

From your local machine (requires Python with pandas, numpy, boto3 - should be installed with uv above):

```bash
python scripts/parquet_creator.py
```

### 4. Upload data

From your local machine (requires Python with pandas, numpy, boto3 - should be installed with uv above):

```bash
python scripts/parquet_uploader.py
```

### 5. Access the UIs

- **Spark Master UI**: http://localhost:8080
- **MinIO Console**: http://localhost:9001 (login: minioadmin / minioadmin)

## Included Scripts

| Script | Description                                                     |
|--------|-----------------------------------------------------------------|
| `scripts/parquet_creator.py` | Creates sample Parquet files and uploads to MinIO (run locally) |
| `scripts/parquet_uploader.py` | Uploads parquet files to MinIO/S3                               |
| `scripts/parquet_processor.py` | Complete analysis pipeline with joins and aggregations          |

## Using the Cluster

Run all PySpark code inside the container using `spark-submit`.

### Interactive PySpark shell

```bash
podman exec -it spark-master /opt/spark/bin/pyspark --master spark://spark-master:7077
```

### Run a script to process

```bash
podman exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /scripts/parquet_processor.py
```

## S3 Configuration

S3 settings are configured in your application code (see example scripts). For MinIO, use:

| Setting | Value |
|---------|-------|
| Endpoint | http://minio:9000 |
| Access Key | minioadmin |
| Secret Key | minioadmin |
| Path Style | true |
| SSL | false |

Example configuration in Python:

```python
from pyspark.sql import SparkSession

S3_ENDPOINT = "http://minio:9000"
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadmin"

spark = SparkSession.builder \
    .appName("MyApp") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

df = spark.read.parquet("s3a://datalake/raw/users/")
df.show(5)
```

## Resource Configuration

Modify worker resources in `containers/docker-compose.yml`:

```yaml
command: >
  /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker
  --webui-port 8081
  --cores 4        # Number of cores per worker
  --memory 4g      # Memory per worker
  spark://spark-master:7077
```

## Stopping the Cluster

```bash
cd containers
podman compose down
podman compose down -v  # Also removes volumes (deletes MinIO data)
```

## Troubleshooting

### "No FileSystem for scheme: s3a"

The S3A JARs aren't loaded. Ensure the image was built with `--build`:

```bash
cd containers
podman compose down
podman compose up -d --build
```

### Connection refused to MinIO

Wait for MinIO to be healthy before running Spark jobs:

```bash
podman compose ps  # Check minio status is "healthy"
```

### Spark job hangs

Check if workers are connected in the Spark Master UI at http://localhost:8080

### View logs

```bash
cd containers
podman compose logs -f spark-master
podman compose logs -f spark-worker-1
```

## Image Details

- **Base Image**: `apache/spark:4.1.1`
- **Spark Version**: 4.1.1
- **Added JARs**: hadoop-aws-3.4.2, AWS SDK V2 bundle-2.41.15
