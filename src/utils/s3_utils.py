import os
from io import BytesIO
import polars as pl
import boto3
from dotenv import load_dotenv
from src.logger import get_logger

logger = get_logger()
load_dotenv()


def get_s3_client():
    """
    Create and return an S3 client configured for MinIO.

    Returns:
        boto3 S3 client
    """
    minio_url = os.getenv("MINIO_URL", "localhost:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY")
    secret_key = os.getenv("MINIO_SECRET_KEY")

    return boto3.client(
        "s3",
        endpoint_url=minio_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )


def ensure_bucket_exists(s3_client, bucket_name: str):
    """
    Ensure a bucket exists, creating it if necessary.

    Args:
        s3_client: boto3 S3 client
        bucket_name: Name of the bucket to check/create
    """
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        logger.info(f"Bucket '{bucket_name}' already exists")
    except:
        s3_client.create_bucket(Bucket=bucket_name)
        logger.info(f"Created bucket '{bucket_name}'")


def read_csv_from_s3(s3_client, bucket: str, key: str) -> pl.DataFrame:
    """
    Read a CSV file from S3 into a Polars DataFrame.
    Use this for smaller files that fit in memory.

    Args:
        s3_client: boto3 S3 client
        bucket: S3 bucket name
        key: Object key (file path)

    Returns:
        Polars DataFrame with the CSV data
    """
    import tempfile

    # Download to temp file to avoid streaming issues
    with tempfile.NamedTemporaryFile(mode='wb', suffix='.csv', delete=False) as tmp_file:
        tmp_path = tmp_file.name
        s3_client.download_fileobj(
            Bucket=bucket,
            Key=key,
            Fileobj=tmp_file
        )

    try:
        # Read CSV from temp file
        return pl.read_csv(
            tmp_path,
            infer_schema_length=10000,
            ignore_errors=True
        )
    finally:
        # Clean up temp file
        import os as _os
        _os.unlink(tmp_path)


def scan_csv_from_s3(s3_client, bucket: str, key: str) -> pl.LazyFrame:
    """
    Scan a CSV file from S3 using Polars lazy evaluation.
    Use this for large files that require streaming/lazy processing.

    Args:
        s3_client: boto3 S3 client
        bucket: S3 bucket name
        key: Object key (file path)

    Returns:
        Polars LazyFrame that can be processed with streaming
    """
    import tempfile

    # Create a temporary file
    with tempfile.NamedTemporaryFile(mode='wb', suffix='.csv', delete=False) as tmp_file:
        tmp_path = tmp_file.name
        logger.info(f"Downloading {key} to temporary file...")

        # Download file in chunks to avoid memory issues
        s3_client.download_fileobj(
            Bucket=bucket,
            Key=key,
            Fileobj=tmp_file
        )

    # Use scan_csv for lazy evaluation - doesn't load into memory
    logger.info(f"Scanning CSV with lazy evaluation...")
    return pl.scan_csv(
        tmp_path,
        infer_schema_length=10000,
        ignore_errors=True
    )


def write_csv_to_s3(s3_client, df: pl.DataFrame, bucket: str, key: str):
    """
    Write a Polars DataFrame to S3 as a CSV file.

    Args:
        s3_client: boto3 S3 client
        df: Polars DataFrame to write
        bucket: Target S3 bucket name
        key: Target object key (file path)
    """
    csv_buffer = BytesIO()
    df.write_csv(csv_buffer)
    s3_client.put_object(Bucket=bucket, Key=key, Body=csv_buffer.getvalue())


def download_file_from_s3(s3_client, bucket: str, key: str) -> str:
    """
    Download a file from S3 to a temporary file and return the path.
    Caller is responsible for cleaning up the temp file.

    Args:
        s3_client: boto3 S3 client
        bucket: S3 bucket name
        key: Object key (file path)

    Returns:
        Path to the temporary file
    """
    import tempfile

    # Create a temporary file
    with tempfile.NamedTemporaryFile(mode='wb', suffix='.csv', delete=False) as tmp_file:
        tmp_path = tmp_file.name
        logger.info(f"Downloading {key} to temporary file: {tmp_path}")

        s3_client.download_fileobj(
            Bucket=bucket,
            Key=key,
            Fileobj=tmp_file
        )

    return tmp_path


def list_files_in_bucket(s3_client, bucket: str) -> list:
    """
    List all files in an S3 bucket.

    Args:
        s3_client: boto3 S3 client
        bucket: S3 bucket name

    Returns:
        List of file keys, or empty list if no files
    """
    response = s3_client.list_objects_v2(Bucket=bucket)

    if "Contents" not in response:
        return []

    return [obj["Key"] for obj in response["Contents"]]
