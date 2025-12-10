import os
import polars as pl
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from src.logger import get_logger

logger = get_logger()
load_dotenv()


def get_db_connection():
    """
    Create and return a PostgreSQL database connection.

    Returns:
        psycopg2 connection object
    """
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )


def create_table_from_dataframe(connection, table_name: str, data: pl.DataFrame):
    """
    Create a PostgreSQL table based on DataFrame schema.

    Args:
        connection: psycopg2 connection
        table_name: Name of the table to create
        data: Polars DataFrame to infer schema from
    """
    # Map Polars dtypes to PostgreSQL types
    dtype_mapping = {
        pl.Int64: "BIGINT",
        pl.Int32: "INTEGER",
        pl.Float64: "DOUBLE PRECISION",
        pl.Float32: "REAL",
        pl.Utf8: "TEXT",
        pl.Boolean: "BOOLEAN",
        pl.Date: "DATE",
        pl.Datetime: "TIMESTAMP"
    }

    columns = []
    for col_name, dtype in zip(data.columns, data.dtypes):
        pg_type = dtype_mapping.get(dtype, "TEXT")
        columns.append(f'"{col_name}" {pg_type}')

    create_query = f'CREATE TABLE IF NOT EXISTS {table_name} ({", ".join(columns)})'

    with connection.cursor() as cursor:
        cursor.execute(create_query)
        connection.commit()

    logger.info(f"Table '{table_name}' created successfully")


def write_dataframe_to_postgres(connection, table_name: str, data: pl.DataFrame):
    """
    Write a Polars DataFrame to a PostgreSQL table.

    Args:
        connection: psycopg2 connection
        table_name: Target table name
        data: Polars DataFrame to write
    """
    records = data.to_numpy().tolist()
    columns = data.columns

    column_list = ", ".join([f'"{col}"' for col in columns])
    insert_query = f'INSERT INTO {table_name} ({column_list}) VALUES %s'

    with connection.cursor() as cursor:
        execute_values(cursor, insert_query, records)
        connection.commit()

    logger.info(f"Inserted {len(records)} rows into '{table_name}'")


def write_csv_to_postgres_batched(connection, table_name: str, csv_path: str, batch_size: int = 50000):
    """
    Write a CSV file to PostgreSQL in batches to avoid memory issues.
    Reads and processes the CSV in chunks using Polars streaming.

    All columns are read as strings (TEXT) to avoid type inference issues
    with mixed-type data (e.g., columns containing both "123" and "123A").

    Args:
        connection: psycopg2 connection
        table_name: Target table name
        csv_path: Path to the CSV file (can be local temp file)
        batch_size: Number of rows per batch (default 50,000)
    """
    # Check if table exists and has data
    with connection.cursor() as cursor:
        cursor.execute(f"""
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_name = '{table_name}'
            )
        """)
        table_exists = cursor.fetchone()[0]

        if table_exists:
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            row_count = cursor.fetchone()[0]
            if row_count > 0:
                logger.info(f"Table '{table_name}' already exists with {row_count} rows. Skipping insert.")
                return

    # First, scan the CSV to get column names only (don't infer types)
    # Read all columns as strings to avoid type inference issues
    lazy_df = pl.scan_csv(
        csv_path,
        infer_schema_length=0,  # Don't infer types, read as strings
        ignore_errors=True
    )

    # Collect a small sample to create table schema
    sample = lazy_df.head(1).collect()
    create_table_from_dataframe(connection, table_name, sample)

    # Get column names for insert query
    columns = sample.columns
    column_list = ", ".join([f'"{col}"' for col in columns])
    insert_query = f'INSERT INTO {table_name} ({column_list}) VALUES %s'

    # Process in batches using streaming
    total_rows = 0
    batch_count = 0

    logger.info(f"Starting batched insert with batch_size={batch_size}")

    # Read CSV in batches, all columns as strings
    reader = pl.read_csv_batched(
        csv_path,
        batch_size=batch_size,
        infer_schema_length=0,  # Don't infer types, read as strings
        ignore_errors=True
    )

    while True:
        batch = reader.next_batches(1)
        if not batch:
            break

        batch_df = batch[0]
        records = batch_df.to_numpy().tolist()

        with connection.cursor() as cursor:
            execute_values(cursor, insert_query, records)
            connection.commit()

        batch_count += 1
        total_rows += len(records)
        logger.info(f"Batch {batch_count}: Inserted {len(records)} rows (Total: {total_rows})")

        # Explicitly delete to free memory
        del batch_df
        del records

    logger.info(f"Completed: Inserted {total_rows} total rows into '{table_name}'")


def read_table_to_dataframe(connection, table_name: str) -> pl.DataFrame:
    """
    Read a PostgreSQL table into a Polars DataFrame.

    Args:
        connection: psycopg2 connection
        table_name: Table name to read from

    Returns:
        Polars DataFrame with table data
    """
    query = f"SELECT * FROM {table_name}"
    return pl.read_database(query, connection=connection, infer_schema_length=None)


def read_table_to_csv_batched(connection, table_name: str, output_path: str, batch_size: int = 100000):
    """
    Read a PostgreSQL table and write directly to CSV in batches to avoid memory issues.
    Uses server-side cursor for efficient streaming from PostgreSQL.

    Args:
        connection: psycopg2 connection
        table_name: Table name to read from
        output_path: Path to write the CSV file
        batch_size: Number of rows per batch (default 100,000)
    """
    import csv
    import psycopg2.extras

    # Use RealDictCursor or create a new connection with server-side cursor support
    # We'll use COPY command instead for better performance
    logger.info(f"Starting streaming read from '{table_name}' with batch_size={batch_size}")

    with connection.cursor() as cursor:
        # Use COPY command to export directly to CSV - most efficient for large tables
        query = f"COPY {table_name} TO STDOUT WITH CSV HEADER"

        with open(output_path, 'w', encoding='utf-8') as f:
            cursor.copy_expert(query, f)

        # Get row count for logging
        cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
        total_rows = cursor.fetchone()[0]

    logger.info(f"Completed: Wrote {total_rows} total rows to '{output_path}'")
