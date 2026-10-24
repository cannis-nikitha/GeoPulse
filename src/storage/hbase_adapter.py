"""
GeoPulse HBase adapter (happybase over the HBase Thrift 1 server).

Compatibility: happybase 1.2+/thriftpy2 against HBase 1.x/2.x started with
`hbase thrift start` (binary protocol, buffered transport) - the
harisekhon/hbase:2.1 image used in docker-compose.yml does this on port 9090.

Configuration: HBASE_HOST, HBASE_THRIFT_PORT (see .env.example).
This adapter never pretends to be connected: `connected` is True only after a
successful Thrift call.
"""

from __future__ import annotations

from typing import Iterable

from src import config
from src.storage.hbase_schema import (
    OBS_TABLE, TABLES, WINDOW_TABLE, cells_to_record, entity_prefix, event_to_cells,
    parse_row_key, row_key, window_to_cells,
)


class HBaseUnavailable(RuntimeError):
    pass


class HBaseAdapter:
    def __init__(self, host: str | None = None, port: int | None = None, timeout_ms: int = 10000):
        self.host = host or config.HBASE_HOST
        self.port = port or config.HBASE_THRIFT_PORT
        self.timeout_ms = timeout_ms
        self.conn = None
        self.connected = False
        self.error: str | None = None

    # -------------------------------------------------------------- connection
    def connect(self) -> "HBaseAdapter":
        try:
            import happybase

            self.conn = happybase.Connection(self.host, self.port, timeout=self.timeout_ms, autoconnect=False)
            self.conn.open()
            self.conn.tables()          # real round-trip
            self.connected = True
            self.error = None
        except Exception as exc:
            self.connected = False
            self.error = f"{type(exc).__name__}: {exc}"
            raise HBaseUnavailable(f"HBase Thrift not reachable at {self.host}:{self.port} - {self.error}") from exc
        return self

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
        self.connected = False

    def __enter__(self):
        return self.connect()

    def __exit__(self, *exc):
        self.close()
        return False

    @property
    def status(self) -> str:
        if self.connected:
            return f"CONNECTED to HBase Thrift at {self.host}:{self.port}"
        return f"NOT CONNECTED ({self.error or 'connect() not called'})"

    # -------------------------------------------------------------- DDL
    def list_tables(self) -> list[str]:
        return [t.decode() for t in self.conn.tables()]

    def ensure_tables(self) -> list[str]:
        """Create GeoPulse tables if absent. Returns the names created."""
        existing = set(self.list_tables())
        created = []
        for name, families in TABLES.items():
            if name not in existing:
                self.conn.create_table(name, families)
                created.append(name)
        return created

    def reset_tables(self) -> list[str]:
        """Drop and re-create GeoPulse tables (explicit streaming reset only)."""
        existing = set(self.list_tables())
        for name in TABLES:
            if name in existing:
                self.conn.delete_table(name, disable=True)
        return self.ensure_tables()

    # -------------------------------------------------------------- writes
    def put_events(self, events: Iterable[dict], batch_size: int = 500) -> int:
        table = self.conn.table(OBS_TABLE)
        n = 0
        with table.batch(batch_size=batch_size) as b:
            for e in events:
                key = row_key(e["source_type"], e["entity_id"], e["observed_at"])
                b.put(key.encode(), {k.encode(): v.encode() for k, v in event_to_cells(e).items()})
                n += 1
        return n

    def put_windows(self, rows: Iterable[dict], batch_size: int = 500) -> int:
        table = self.conn.table(WINDOW_TABLE)
        n = 0
        with table.batch(batch_size=batch_size) as b:
            for r in rows:
                key = row_key(r["source_type"], r["entity_id"], r["window_start"])
                b.put(key.encode(), {k.encode(): v.encode() for k, v in window_to_cells(r).items()})
                n += 1
        return n

    # -------------------------------------------------------------- reads
    def get(self, table: str, key: str) -> dict | None:
        cells = self.conn.table(table).row(key.encode())
        return cells_to_record(cells) if cells else None

    def scan_latest(self, table: str, source_type: str, entity: str, limit: int = 10) -> list[dict]:
        """Newest-first rows for one entity (prefix scan exploits the reverse timestamp)."""
        prefix = entity_prefix(source_type, entity).encode()
        rows = []
        for key, cells in self.conn.table(table).scan(row_prefix=prefix, limit=limit):
            k = key.decode()
            rows.append({"row_key": k, **parse_row_key(k), **cells_to_record(cells)})
        return rows

    def count_rows(self, table: str, limit: int = 1_000_000) -> int:
        """Key-only scan count (FirstKeyOnlyFilter); fine for demo-sized tables."""
        n = 0
        for _ in self.conn.table(table).scan(filter=b"FirstKeyOnlyFilter()", limit=limit):
            n += 1
        return n


__all__ = ["HBaseAdapter", "HBaseUnavailable", "OBS_TABLE", "WINDOW_TABLE"]
