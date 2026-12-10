import logging
import pathlib

import psycopg

from . import config

log = logging.getLogger("tracker.migrate")
MIGRATIONS = pathlib.Path(__file__).resolve().parent.parent / "migrations"
LOCK_ID = 727275


def run() -> None:
    """Apply every *.up.sql file that has not run yet, in name order."""
    with psycopg.connect(config.DATABASE_URL) as conn:
        # A lock held by this connection: a second copy starting at the same time waits here.
        conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_ID,))
        conn.execute(
            """CREATE TABLE IF NOT EXISTS schema_migrations (
                   version    TEXT PRIMARY KEY,
                   applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"""
        )
        conn.commit()
        for path in sorted(MIGRATIONS.glob("*.up.sql")):
            version = path.name.removesuffix(".up.sql")
            if conn.execute("SELECT 1 FROM schema_migrations WHERE version = %s", (version,)).fetchone():
                continue
            conn.execute(path.read_text(encoding="utf-8"))  # one transaction per file
            conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (version,))
            conn.commit()
            log.info("applied migration %s", version)