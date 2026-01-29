import boto3
from botocore.client import Config
import os

# Configuration for MinIO (local S3)
S3_ENDPOINT = "http://localhost:9000"
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadmin"
BUCKET_NAME = "datalake"

# For AWS S3, use:
# S3_ENDPOINT = None  # Uses default AWS endpoint
# S3_ACCESS_KEY = os.environ["AWS_ACCESS_KEY_ID"]
# S3_SECRET_KEY = os.environ["AWS_SECRET_ACCESS_KEY"]

# Create S3 client
s3_client = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY,
    aws_secret_access_key=S3_SECRET_KEY,
    config=Config(signature_version="s3v4")
)

# Create bucket if it doesn't exist
try:
    s3_client.create_bucket(Bucket=BUCKET_NAME)
    print(f"Created bucket: {BUCKET_NAME}")
except s3_client.exceptions.BucketAlreadyOwnedByYou:
    print(f"Bucket already exists: {BUCKET_NAME}")


# Upload all Parquet files
def upload_directory(local_dir, s3_prefix):
    for root, dirs, files in os.walk(local_dir):
        for file in files:
            if file.endswith(".parquet"):
                local_path = os.path.join(root, file)
                # Preserve directory structure in S3 (use forward slashes)
                relative_path = os.path.relpath(local_path, local_dir)
                s3_key = s3_prefix + "/" + relative_path.replace(os.sep, "/")

                s3_client.upload_file(local_path, BUCKET_NAME, s3_key)
                print(f"Uploaded: s3://{BUCKET_NAME}/{s3_key}")


upload_directory("./sample_data", "raw")