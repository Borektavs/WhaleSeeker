"""
db.py
=====
Sdílená databázová vrstva pro všechny backend moduly WhaleSeeker.

Poskytuje:
 • get_pool()   – connection pool (psycopg2 thread-safe pool)
 • get_conn()   – jednorázové připojení (zpětná kompatibilita s ingestion)
 • DB_* konstanty čtené z ENV
"""

import os
import logging
from contextlib import contextmanager
from typing import Generator

import psycopg2
import psycopg2.pool
import psycopg2.extensions

log = logging.getLogger("whale.db")

# ──────────────────────────────────────────────────────────────────────────────
# Konfigurace
# ──────────────────────────────────────────────────────────────────────────────
DB_HOST     = os.getenv("DB_HOST",     "localhost")
DB_PORT     = int(os.getenv("DB_PORT", "5433"))
DB_NAME     = os.getenv("DB_NAME",     "whale_db")
DB_USER     = os.getenv("DB_USER",     "whale_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "whale_password")

DB_MIN_CONN = int(os.getenv("DB_MIN_CONN", "2"))
DB_MAX_CONN = int(os.getenv("DB_MAX_CONN", "10"))

# ──────────────────────────────────────────────────────────────────────────────
# Singleton pool
# ──────────────────────────────────────────────────────────────────────────────
_pool: psycopg2.pool.ThreadedConnectionPool | None = None


def get_pool() -> psycopg2.pool.ThreadedConnectionPool:
    """Vrátí sdílený thread-safe connection pool (lazy init)."""
    global _pool
    if _pool is None or _pool.closed:
        _pool = psycopg2.pool.ThreadedConnectionPool(
            minconn=DB_MIN_CONN,
            maxconn=DB_MAX_CONN,
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            connect_timeout=10,
        )
        log.info("DB pool vytvořen (%s:%d/%s, %d–%d konexí)",
                 DB_HOST, DB_PORT, DB_NAME, DB_MIN_CONN, DB_MAX_CONN)
    return _pool


@contextmanager
def get_conn(autocommit: bool = False) -> Generator[psycopg2.extensions.connection, None, None]:
    """
    Context manager – vezme spojení z poolu, po ukončení vrátí zpět.

    Příklad:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
    """
    pool = get_pool()
    conn = pool.getconn()
    try:
        conn.autocommit = autocommit
        yield conn
        if not autocommit:
            conn.commit()
    except Exception:
        if not autocommit:
            conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def close_pool() -> None:
    """Uzavře pool – volat při shutdownu aplikace."""
    global _pool
    if _pool and not _pool.closed:
        _pool.closeall()
        _pool = None
        log.info("DB pool uzavřen.")
