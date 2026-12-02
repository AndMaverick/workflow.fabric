"""SQLite access: single connection, serialised writers, WAL, explicit transactions."""

from __future__ import annotations

import fcntl
import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Iterator

from ..errors import FabricError
from .migrations import LATEST, MIGRATIONS


class DatabaseLocked(FabricError):
    code = "database_locked"
    status = 503


class Database:
    """One connection guarded by an RLock.

    All access goes through `tx()` (read-write, `BEGIN IMMEDIATE`) or `read()`.
    SQLite already serialises writers; the lock serialises the connection
    object. Durability: WAL with `synchronous=FULL` fsyncs every commit, so an
    acknowledged commit survives process death and power loss on a correctly
    behaving filesystem.
    """

    def __init__(self, path: str, *, synchronous: str = "FULL", exclusive: bool = True):
        if synchronous.upper() not in ("FULL", "NORMAL", "OFF", "EXTRA"):
            raise ValueError("invalid synchronous mode")
        self.path = path
        self._lockfile = None
        if exclusive and path != ":memory:":
            self._lockfile = open(path + ".lock", "a+")
            try:
                fcntl.flock(self._lockfile, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                self._lockfile.close()
                self._lockfile = None
                raise DatabaseLocked(f"{path} is in use by another process") from None
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=10)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        self._depth = 0
        self._sp = 0
        c = self.conn
        if path != ":memory:":
            c.execute("PRAGMA journal_mode=WAL")
        c.execute(f"PRAGMA synchronous={synchronous.upper()}")
        c.execute("PRAGMA foreign_keys=ON")
        c.execute("PRAGMA busy_timeout=5000")
        self.migrate()

    # -- schema
    def schema_version(self) -> int:
        with self.lock:
            self.conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations(version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at REAL NOT NULL)")
            row = self.conn.execute("SELECT MAX(version) AS v FROM schema_migrations").fetchone()
            return row["v"] or 0

    def migrate(self, upto: int | None = None) -> list[int]:
        import time
        applied: list[int] = []
        with self.lock:
            current = self.schema_version()
            for version, name, sql in MIGRATIONS:
                if version <= current or (upto is not None and version > upto):
                    continue
                self.conn.execute("BEGIN IMMEDIATE")
                try:
                    for stmt in _split(sql):
                        self.conn.execute(stmt)
                    self.conn.execute("INSERT INTO schema_migrations(version, name, applied_at) VALUES (?,?,?)",
                                      (version, name, time.time()))
                    self.conn.execute("COMMIT")
                except BaseException:
                    self.conn.execute("ROLLBACK")
                    raise
                applied.append(version)
            if current > LATEST:
                raise FabricError(f"database schema v{current} is newer than this build (v{LATEST})")
        return applied

    # -- access
    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """Read-write transaction; re-entrant.

        The outermost call is `BEGIN IMMEDIATE ... COMMIT`. A nested call is a SAVEPOINT inside it: if the nested
        block raises, only its own writes are undone and the exception propagates; code that handles the exception
        carries on, and the outer transaction still commits what it did itself. (Earlier builds marked the whole
        transaction "poisoned" instead, so a handled inner failure turned the outer COMMIT into a silent ROLLBACK.)
        """
        with self.lock:
            if self._depth:
                yield from self._nested()
                return
            if self.conn.in_transaction:  # abandoned by earlier code (for example after a failed COMMIT): never reuse it
                self._rollback()
            self.conn.execute("BEGIN IMMEDIATE")
            self._depth = 1
            try:
                yield self.conn
            except BaseException:
                self._depth = 0
                self._rollback()
                raise
            self._depth = 0
            try:
                self.conn.execute("COMMIT")
            except BaseException:
                self._rollback()  # a failed COMMIT can leave the transaction open; it must not outlive this call
                raise

    def _nested(self) -> Iterator[sqlite3.Connection]:
        self._sp += 1
        name = f"tx{self._sp}"
        self.conn.execute(f"SAVEPOINT {name}")
        self._depth += 1
        try:
            yield self.conn
        except BaseException:
            self._depth -= 1
            self._rollback_to(name)
            raise
        self._depth -= 1
        self.conn.execute(f"RELEASE {name}")

    def _rollback(self) -> None:
        """Abandon the open transaction. Never raises: the caller is already unwinding from a more useful error."""
        try:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass

    def _rollback_to(self, name: str) -> None:
        try:
            self.conn.execute(f"ROLLBACK TO {name}")
            self.conn.execute(f"RELEASE {name}")
        except sqlite3.Error:
            # the savepoint cannot be unwound, so the transaction around it is in an unknown state: abandon all of it
            self._rollback()

    @contextmanager
    def savepoint(self) -> Iterator[None]:
        """Rollback scope: a nested `tx()` inside a transaction, a complete transaction outside one."""
        with self.tx():
            yield

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        with self.lock:
            yield self.conn

    def query(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self.lock:
            return self.conn.execute(sql, params).fetchall()

    def one(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
        with self.lock:
            return self.conn.execute(sql, params).fetchone()

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Cursor:
        with self.lock:
            return self.conn.execute(sql, params)

    # -- operations
    def backup(self, dest: str) -> None:
        """Consistent online backup using the SQLite backup API."""
        with self.lock:
            if self._depth:
                raise FabricError("a backup cannot run inside a transaction")
            out = sqlite3.connect(dest)
            try:
                self.conn.backup(out)
            finally:
                out.close()

    def checkpoint(self) -> None:
        with self.lock:
            if self.path != ":memory:":
                self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def integrity_check(self) -> list[str]:
        with self.lock:
            rows = self.conn.execute("PRAGMA integrity_check").fetchall()
            out = [r[0] for r in rows if r[0] != "ok"]
            out += [f"foreign key violation in {r[0]}" for r in self.conn.execute("PRAGMA foreign_key_check").fetchall()]
            return out

    def close(self) -> None:
        with self.lock:
            try:
                self.checkpoint()
            finally:
                self.conn.close()
                if self._lockfile is not None:
                    try:
                        fcntl.flock(self._lockfile, fcntl.LOCK_UN)
                    finally:
                        self._lockfile.close()
                        self._lockfile = None


def _split(script: str) -> list[str]:
    return [s.strip() for s in script.split(";") if s.strip()]


def file_size(path: str) -> int:
    return os.path.getsize(path) if os.path.exists(path) else 0
