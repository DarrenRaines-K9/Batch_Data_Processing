import os
from src.logger import get_logger
from src.utils.s3_utils import get_s3_client, download_file_from_s3, list_files_in_bucket
from src.utils.db_utils import (
    get_db_connection,
    write_csv_to_postgres_batched,
)

logger = get_logger()


def transfer_clean_to_postgres():
    """
    Read CSV files from MinIO clean bucket and load into PostgreSQL using batched processing.
    Uses streaming to avoid loading entire files into memory.
    """
    # Get bucket name from environment
    clean_bucket = os.getenv("CLEAN_BUCKET_NAME", "clean")
    table_name = os.getenv("POSTGRES_TABLE", "sample_data")
    batch_size = int(os.getenv("POSTGRES_BATCH_SIZE", "50000"))

    # Create S3 client
    s3_client = get_s3_client()

    # Get database connection
    db_connection = get_db_connection()

    try:
        # List all files in clean bucket
        file_keys = list_files_in_bucket(s3_client, clean_bucket)

        if not file_keys:
            logger.info("No files found in clean bucket")
            return

        # Process each file
        for file_key in file_keys:
            logger.info(f"Processing: {file_key}")

            # Download file to temp location
            tmp_path = download_file_from_s3(s3_client, clean_bucket, file_key)

            try:
                # Write to PostgreSQL in batches
                write_csv_to_postgres_batched(db_connection, table_name, tmp_path, batch_size)

                logger.info(f"Loaded {file_key} into PostgreSQL table '{table_name}'")

            finally:
                # Clean up temporary file
                import os as _os
                _os.unlink(tmp_path)
                logger.info(f"Cleaned up temporary file: {tmp_path}")

        logger.info("Transfer to PostgreSQL completed!")

    finally:
        db_connection.close()
