"""Persistent storage: user accounts, message history and delivery state (SQLite).

The store knows nothing about sockets or wire formats. The server passes it plain
values, so it works the same under either application-layer protocol.
"""
import hashlib
import hmac
import os
import sqlite3
import threading

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    user_id       TEXT PRIMARY KEY,
    salt          BLOB NOT NULL,
    password_hash BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,  -- server arrival order
    message_id   TEXT NOT NULL UNIQUE,               -- chosen by the client
    sender_id    TEXT NOT NULL,
    recipient_id TEXT NOT NULL,
    body         TEXT NOT NULL,
    timestamp    REAL NOT NULL
);
-- One row per user who must receive a message (several for a broadcast).
CREATE TABLE IF NOT EXISTS deliveries (
    message_id TEXT NOT NULL,
    user_id    TEXT NOT NULL,
    delivered  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (message_id, user_id)
);
"""


def _hash(password: str, salt: bytes) -> bytes:
    """scrypt is a deliberately slow hash, which makes guessing passwords expensive."""
    return hashlib.scrypt(password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1)


class SyncStore:
    def __init__(self, path: str = "chat.db"):
        """Pass ':memory:' to keep everything in RAM (used for the benchmark comparison)."""
        # The server hashes passwords in worker threads, so access is guarded by a lock.
        self._lock = threading.Lock()
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")  # a commit is on disk when it returns
        self._db.executescript(SCHEMA)

    def close(self):
        self._db.close()
