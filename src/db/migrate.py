"""
Apply SQL migrations in db/migrations/ in filename order (idempotent).

    python -m src.db.migrate
"""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.db.conn import direct_conn

MIGRATIONS_DIR = PROJECT_ROOT / "db" / "migrations"


def migrate() -> list[str]:
    applied = []
    # autocommit=True so that conn.transaction() opens a real (committed) transaction per migration
    with direct_conn(autocommit=True) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations "
                     "(name text PRIMARY KEY, sha256 text, applied_at timestamptz DEFAULT now())")
        done = {r["name"]: r["sha256"] for r in conn.execute("SELECT name, sha256 FROM schema_migrations")}
        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            sql = path.read_text(encoding="utf-8")
            digest = hashlib.sha256(sql.encode()).hexdigest()
            if done.get(path.name) == digest:
                continue
            with conn.transaction():
                conn.execute(sql)
                conn.execute("INSERT INTO schema_migrations (name, sha256) VALUES (%s, %s) "
                             "ON CONFLICT (name) DO UPDATE SET sha256 = EXCLUDED.sha256, applied_at = now()",
                             (path.name, digest))
            applied.append(path.name)
    return applied


if __name__ == "__main__":
    names = migrate()
    print("applied:", names or "nothing (up to date)")
