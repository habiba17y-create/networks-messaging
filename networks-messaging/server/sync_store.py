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

    # ---------- accounts ----------

    def register_user(self, user_id: str, password: str) -> bool:
        """Creates an account. Returns False if the name is already taken."""
        salt = os.urandom(16)  # unique per user, so equal passwords hash differently
        digest = _hash(password, salt)
        try:
            with self._lock, self._db:
                self._db.execute("INSERT INTO users VALUES (?, ?, ?)", (user_id, salt, digest))
        except sqlite3.IntegrityError:
            return False
        return True

    def verify_user(self, user_id: str, password: str) -> bool:
        with self._lock:
            row = self._db.execute(
                "SELECT salt, password_hash FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
        if row is None:
            return False
        return hmac.compare_digest(_hash(password, row["salt"]), row["password_hash"])

    def list_users(self) -> list[str]:
        with self._lock:
            rows = self._db.execute("SELECT user_id FROM users ORDER BY user_id").fetchall()
        return [r["user_id"] for r in rows]

    # ---------- messages ----------

    def save_message(self, message_id, sender_id, recipient_id, body, timestamp, targets) -> bool:
        """Saves a message and its pending deliveries in one transaction.

        Returns False if this message_id is already stored (a resend).
        """
        try:
            with self._lock, self._db:
                self._db.execute(
                    "INSERT INTO messages (message_id, sender_id, recipient_id, body, timestamp)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (message_id, sender_id, recipient_id, body, timestamp),
                )
                self._db.executemany(
                    "INSERT INTO deliveries (message_id, user_id) VALUES (?, ?)",
                    [(message_id, user) for user in targets],
                )
        except sqlite3.IntegrityError:
            return False
        return True

    def sender_of(self, message_id: str) -> str | None:
        with self._lock:
            row = self._db.execute(
                "SELECT sender_id FROM messages WHERE message_id = ?", (message_id,)
            ).fetchone()
        return row["sender_id"] if row else None

    def mark_delivered(self, message_id: str, user_id: str):
        with self._lock, self._db:
            self._db.execute(
                "UPDATE deliveries SET delivered = 1 WHERE message_id = ? AND user_id = ?",
                (message_id, user_id),
            )

    def history(self, user_id: str) -> list[dict]:
        """Every message the user sent or was meant to receive, oldest first."""
        with self._lock:
            rows = self._db.execute(
                "SELECT message_id, sender_id, recipient_id, body, timestamp FROM messages"
                " WHERE sender_id = ? OR message_id IN"
                "   (SELECT message_id FROM deliveries WHERE user_id = ?)"
                " ORDER BY seq",
                (user_id, user_id),
            ).fetchall()
        return [dict(r) for r in rows]

    def pending_count(self) -> int:
        with self._lock:
            return self._db.execute(
                "SELECT COUNT(*) FROM deliveries WHERE delivered = 0"
            ).fetchone()[0]
