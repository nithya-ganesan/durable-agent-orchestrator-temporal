"""Where the activities keep app state: the mock platform's clusters and idempotency ledger,
fault markers and per-step execution counts.

Temporal is not a key-value store, so this stays an application database (step 6 of the design).
The LangGraph Store interface is reused so mock_platform and the fault hooks run unchanged:
SQLite when a path is given (survives worker restarts), in-memory otherwise (tests).
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

from langgraph.store.base import BaseStore
from langgraph.store.memory import InMemoryStore


def open_store(path: str | None) -> BaseStore:
    if not path:
        return InMemoryStore()
    from langgraph.store.sqlite import SqliteStore

    Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    store = SqliteStore(conn)
    store.setup()
    return store
