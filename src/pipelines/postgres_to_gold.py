import os
import tempfile
from src.logger import get_logger
from src.utils.s3_utils import get_s3_client, ensure_bucket_exists
from src.utils.db_utils import get_db_connection, read_table_to_csv_batched

logger = get_logger()


def transfer_postgres_to_gold():
    """
    Read data from PostgreSQL and write to MinIO gold bucket (final curated layer).
    Uses streaming to avoid loading entire table into memory.
    """
    # Get configuration from environment
    gold_bucket = os.getenv("GOLD_BUCKET_NAME", "gold")
    table_name = os.getenv("POSTGRES_TABLE", "sample_data")
    output_filename = os.getenv("GOLD_FILENAME", "sample_gold.csv")
    batch_size = int(os.getenv("POSTGRES_READ_BATCH_SIZE", "100000"))

    # Create S3 client
    s3_client = get_s3_client()

    # Ensure gold bucket exists
    ensure_bucket_exists(s3_client, gold_bucket)

    # Get database connection
    db_connection = get_db_connection()

    # Create temporary file for CSV
    tmp_file = tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.csv')
    tmp_path = tmp_file.name
    tmp_file.close()

    try:
        logger.info(f"Reading data from PostgreSQL table '{table_name}'")

        # Read from PostgreSQL and write to temp CSV in batches
        read_table_to_csv_batched(db_connection, table_name, tmp_path, batch_size)

        # Upload to S3/MinIO
        logger.info(f"Uploading to gold bucket: {output_filename}")
        s3_client.upload_file(tmp_path, gold_bucket, output_filename)

        logger.info(f"Uploaded to gold bucket: {output_filename}")
        logger.info("Transfer to gold bucket completed!")

    finally:
        # Clean up
        db_connection.close()
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
            logger.info(f"Cleaned up temporary file: {tmp_path}")
