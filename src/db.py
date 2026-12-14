"""
Database connection and schema initialization utilities for local DuckDB execution.
"""

from pathlib import Path
import duckdb

from src.logger import get_logger

logger = get_logger(__name__)

DB_PATH = Path("skypoints.duckdb")
DDL_PATH = Path("sql/duckdb/01_ddl.sql")


def get_connection(db_path: Path | str = DB_PATH) -> duckdb.DuckDBPyConnection:
    """
    Open a connection to the local DuckDB database (or ':memory:' for tests).
    """
    logger.info("Connecting to DuckDB database: %s", db_path)
    return duckdb.connect(str(db_path))


def init_db(conn: duckdb.DuckDBPyConnection, ddl_path: Path = DDL_PATH) -> None:
    """
    Execute the DDL script to ensure raw, staging, quarantine, and target tables exist.
    """
    logger.info("Initializing database schemas and tables from %s", ddl_path)
    sql = ddl_path.read_text(encoding="utf-8")
    conn.execute(sql)
    logger.info("Database initialization complete.")