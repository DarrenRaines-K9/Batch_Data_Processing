"""
Main ETL Pipeline Orchestrator

This script orchestrates the complete data pipeline:
1. Raw to Clean: Reads from MinIO raw bucket, cleans data, writes to clean bucket
2. Clean to Postgres: Reads from clean bucket, loads into PostgreSQL
3. Postgres to Gold: Reads from PostgreSQL, writes to gold bucket
"""
from src.logger import get_logger
from src.pipelines.raw_to_clean import transfer_raw_to_clean
from src.pipelines.clean_to_postgres import transfer_clean_to_postgres
from src.pipelines.postgres_to_gold import transfer_postgres_to_gold

logger = get_logger()


def run_pipeline():
    """
    Execute the complete ETL pipeline.
    """
    logger.info("=" * 60)
    logger.info("Starting ETL Pipeline")
    logger.info("=" * 60)

    try:
        # Stage 1: Raw to Clean
        logger.info("\n[Stage 1/3] Raw to Clean")
        logger.info("-" * 60)
        transfer_raw_to_clean()
        logger.info("[Stage 1/3] Completed\n")

        # Stage 2: Clean to Postgres
        logger.info("[Stage 2/3] Clean to Postgres")
        logger.info("-" * 60)
        transfer_clean_to_postgres()
        logger.info("[Stage 2/3] Completed\n")

        # Stage 3: Postgres to Gold
        logger.info("[Stage 3/3] Postgres to Gold")
        logger.info("-" * 60)
        transfer_postgres_to_gold()
        logger.info("[Stage 3/3] Completed\n")

        logger.info("=" * 60)
        logger.info("Pipeline completed successfully!")
        logger.info("=" * 60)

    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        raise


if __name__ == "__main__":
    run_pipeline()
