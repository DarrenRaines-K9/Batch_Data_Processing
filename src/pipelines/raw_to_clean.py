import os
from src.logger import get_logger
from src.utils.s3_utils import (
    get_s3_client,
    ensure_bucket_exists,
    scan_csv_from_s3,
    write_csv_to_s3,
)
from src.utils.transformations import clean_data_lazy

logger = get_logger()


def process_file(s3_client, raw_bucket: str, clean_bucket: str, file_key: str):
    """
    Process a single file from raw bucket to clean bucket using lazy evaluation.

    Args:
        s3_client: boto3 S3 client
        raw_bucket: Source bucket name
        clean_bucket: Destination bucket name
        file_key: Key of the file to process
    """
    logger.info(f"Processing: {file_key}")

    # Scan raw data (lazy - doesn't load into memory)
    raw_data_lazy = scan_csv_from_s3(s3_client, raw_bucket, file_key)

    # Transform data (still lazy)
    cleaned_data_lazy = clean_data_lazy(raw_data_lazy)

    # Collect in streaming mode and write to S3
    # sink_csv would write directly without collecting, but we need to write to S3
    logger.info("Collecting and processing data with streaming...")
    cleaned_data = cleaned_data_lazy.collect(streaming=True)

    # Write cleaned data
    clean_file_name = "sample_clean.csv"
    write_csv_to_s3(s3_client, cleaned_data, clean_bucket, clean_file_name)

    logger.info(f"Uploaded: {clean_file_name}")


def transfer_raw_to_clean():
    """
    Read CSV files from MinIO raw bucket, capitalize column names,
    and upload to clean bucket.
    """
    # Get bucket names from environment
    raw_bucket = os.getenv("BUCKET_NAME", "raw")
    clean_bucket = "clean"

    # Create S3 client
    s3 = get_s3_client()

    # Ensure buckets exist
    ensure_bucket_exists(s3, raw_bucket)
    ensure_bucket_exists(s3, clean_bucket)

    # List all files in raw bucket
    response = s3.list_objects_v2(Bucket=raw_bucket)

    if "Contents" not in response:
        logger.info("No files found in raw bucket")
        return

    # Process each file
    for obj in response["Contents"]:
        process_file(s3, raw_bucket, clean_bucket, obj["Key"])

    logger.info("Transfer completed!🚚")
