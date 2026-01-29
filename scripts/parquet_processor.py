"""
Process Sales Data from S3
Run with: podman exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 parquet_processor.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as spark_funcs

# S3/MinIO Configuration
S3_ENDPOINT = "http://minio:9000"
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadmin"

# Initialize Spark with S3 configuration
spark = SparkSession.builder \
    .appName("ProcessSales") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

try:
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("Sales Data Processing Pipeline")
    print("=" * 60)

    # Load sales data from S3
    print("\n[1/5] Loading sales data from S3...")
    sales = spark.read.parquet("s3a://datalake/raw/sales/")
    print(f"      Loaded {sales.count():,} sales records")

    # Load product data for enrichment
    print("\n[2/5] Loading product data...")
    products = spark.read.parquet("s3a://datalake/raw/products/")
    print(f"      Loaded {products.count():,} products")

    # Filter completed sales only
    print("\n[3/5] Filtering completed sales...")
    completed_sales = sales.filter(spark_funcs.col("status") == "completed")
    print(f"      {completed_sales.count():,} completed sales")

    # Join with products to get category info
    print("\n[4/5] Enriching sales with product categories...")
    enriched_sales = completed_sales.join(
        products.select("product_id", "category", "brand", "price"),
        on="product_id",
        how="left"
    )

    # Calculate summary statistics
    print("\n[5/5] Calculating summary statistics...")

    # Revenue by category
    print("\nRevenue by Category:")
    revenue_by_category = enriched_sales \
        .groupBy("category") \
        .agg(
            spark_funcs.sum("amount").alias("total_revenue"),
            spark_funcs.count("order_id").alias("order_count"),
            spark_funcs.avg("amount").alias("avg_order_value")
        ) \
        .orderBy(spark_funcs.desc("total_revenue"))

    revenue_by_category.show(truncate=False)

    # Daily sales trend
    print("Daily Sales (Last 7 Days):")
    daily_sales = enriched_sales \
        .groupBy(spark_funcs.to_date("order_date").alias("date")) \
        .agg(
            spark_funcs.sum("amount").alias("daily_revenue"),
            spark_funcs.count("order_id").alias("orders")
        ) \
        .orderBy(spark_funcs.desc("date")) \
        .limit(7)

    daily_sales.show(truncate=False)

    # Top-selling products
    print("Top 10 Products by Revenue:")
    top_products = enriched_sales \
        .groupBy("product_id", "category", "brand") \
        .agg(
            spark_funcs.sum("amount").alias("revenue"),
            spark_funcs.sum("quantity").alias("units_sold")
        ) \
        .orderBy(spark_funcs.desc("revenue")) \
        .limit(10)

    top_products.show(truncate=False)

    # Write processed results to S3
    print("\nWriting results to S3...")

    revenue_by_category.write \
        .mode("overwrite") \
        .parquet("s3a://datalake/processed/revenue_by_category/")

    daily_sales.write \
        .mode("overwrite") \
        .parquet("s3a://datalake/processed/daily_sales/")

    top_products.write \
        .mode("overwrite") \
        .parquet("s3a://datalake/processed/top_products/")

    print("Pipeline complete!")

finally:
    spark.stop()