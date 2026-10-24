"""PostgreSQL/PostGIS connection management (psycopg 3 + connection pool)."""

from __future__ import annotations

import logging
import threading
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row

from src import config

log = logging.getLogger("geopulse.db")
_pool = None
_lock = threading.Lock()


class DatabaseUnavailable(RuntimeError):
    pass


def _configure(conn: psycopg.Connection) -> None:
    conn.execute(f"SET statement_timeout = {int(config.POSTGRES_STATEMENT_TIMEOUT_MS)}")
    conn.execute("SET TIME ZONE 'UTC'")
    conn.commit()


def pool():
    """Lazily created pool shared by the API process."""
    global _pool
    with _lock:
        if _pool is None:
            from psycopg_pool import ConnectionPool

            _pool = ConnectionPool(config.postgres_dsn(), min_size=1, max_size=10, timeout=10,
                                   kwargs={"row_factory": dict_row}, configure=_configure, open=True)
    return _pool


@contextmanager
def get_conn():
    """Pooled connection (dict rows, statement timeout). Raises DatabaseUnavailable on connect failure."""
    try:
        with pool().connection() as conn:
            yield conn
    except psycopg.OperationalError as exc:
        raise DatabaseUnavailable(f"PostGIS not reachable at {config.POSTGRES_HOST}:{config.POSTGRES_PORT}: {exc}") from exc


@contextmanager
def direct_conn(autocommit: bool = False):
    """Non-pooled connection for batch jobs (loader, migrations)."""
    try:
        conn = psycopg.connect(config.postgres_dsn(), row_factory=dict_row, autocommit=autocommit)
    except psycopg.OperationalError as exc:
        raise DatabaseUnavailable(f"PostGIS not reachable at {config.POSTGRES_HOST}:{config.POSTGRES_PORT}: {exc}") from exc
    try:
        yield conn
    finally:
        conn.close()


def fetch_all(sql: str, params: dict | tuple | None = None) -> list[dict]:
    with get_conn() as conn:
        return conn.execute(sql, params).fetchall()


def fetch_one(sql: str, params: dict | tuple | None = None) -> dict | None:
    with get_conn() as conn:
        return conn.execute(sql, params).fetchone()


def ping() -> dict:
    with direct_conn() as conn:
        row = conn.execute("SELECT version() AS pg, postgis_lib_version() AS postgis").fetchone()
    return row
