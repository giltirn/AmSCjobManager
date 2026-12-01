"""Serialize SQLite access and share fatal storage failures across manager threads."""

import sqlite3
from threading import RLock


class DatabaseClosed(sqlite3.ProgrammingError):
    """The owning manager closed storage before a stopped supervisor finished running."""


class DatabaseFailed(sqlite3.DatabaseError):
    """Shared SQLite storage failed; create a new manager after fixing the cause.

    The original SQLite exception is retained as __cause__ and on
    LockedConnection.failure. This is infrastructure failure, not action failure.
    """


_NONFATAL_SQLITE_ERRORS = (sqlite3.IntegrityError, sqlite3.ProgrammingError, sqlite3.NotSupportedError)
"""Constraint, API-usage and unsupported-feature exceptions do not establish shared storage failure."""


class LockedConnection:
    """Lock and yield one persistent SQLite connection for each context block.

    All statements and result fetching must finish inside ``with wrapper as
    conn``. The yielded conn is an ordinary sqlite3.Connection; no SQL methods
    are exposed on the wrapper. Keep API calls and user waits outside blocks.
    Unexpected SQLite database errors escaping a block, or commit/rollback,
    permanently fail this wrapper. Other threads observe the same first failure.
    """

    def __init__(self, connection: sqlite3.Connection):
        """Take ownership of connection and initialize shared access/failure state.

        connection (sqlite3.Connection) must allow cross-thread use when shared
        by workers. Return None; keep it open until close(). No recovery/reset
        of a failed wrapper is supported; reopen storage through a new manager.
        """
        self._connection = connection
        self._lock = RLock()
        self._closed = False
        self._failure: sqlite3.DatabaseError | None = None

    @property
    def failure(self) -> sqlite3.DatabaseError | None:
        """Return the first fatal SQLite exception, or None while no failure is recorded.

        Take no arguments. This read-only health query uses only the access lock,
        performs no database operations, and remains available after close().
        """
        with self._lock:
            return self._failure

    def __enter__(self) -> sqlite3.Connection:
        """Acquire exclusive access and yield the underlying SQLite connection.

        Take no arguments; return sqlite3.Connection for use inside this block.
        Raise DatabaseClosed after close(), or DatabaseFailed after any fatal
        storage error, chained from the first original SQLite exception.
        """
        self._lock.acquire()
        try:
            if self._closed:
                raise DatabaseClosed('Workflow database is closed')
            if self._failure is not None:
                raise DatabaseFailed(f'Workflow database failed: {self._failure}') from self._failure
            return self._connection.__enter__()
        except BaseException as error:
            if (self._failure is None and isinstance(error, sqlite3.DatabaseError)
                    and not isinstance(error, _NONFATAL_SQLITE_ERRORS)
                    and (getattr(error, 'sqlite_errorcode', 0) & 0xff) != sqlite3.SQLITE_ERROR):
                self._failure = error
            self._lock.release()
            if self._failure is not None and not isinstance(error, DatabaseClosed):
                raise DatabaseFailed(f'Workflow database failed: {self._failure}') from self._failure
            raise

    def __exit__(self, exc_type, exc_value, traceback):
        """Finish the SQLite transaction and publish fatal failures before unlocking.

        exc_type (type | None), exc_value (BaseException | None) and traceback
        describe the block's outcome; all None means success. Return SQLite's
        context result without suppressing errors. Fatal body/commit/rollback
        errors raise DatabaseFailed with the first observed SQLite error as its
        cause. Constraint/programming/unsupported-feature errors propagate
        normally. A failure caught inside an enclosing context still forces its
        rollback. The connection stays open for orderly close(), but failed
        wrappers cannot be used again.
        """
        try:
            # A nested block may already have failed this wrapper even if its
            # caller caught DatabaseFailed. Never commit that outer transaction.
            if self._failure is not None and exc_type is None:
                exc_type = DatabaseFailed
                exc_value = DatabaseFailed(f'Workflow database failed: {self._failure}')
            transaction_error = None
            result = None
            try:
                result = self._connection.__exit__(exc_type, exc_value, traceback)
            except sqlite3.Error as error:
                transaction_error = error

            # Inspect the body first to preserve its original failure when
            # SQLite also reports an error while rolling back the transaction.
            # SQLITE_ERROR is statement/schema validation (for example writing
            # a read-only view), rather than an unwritable database file.
            for error in (exc_value, transaction_error):
                if (self._failure is None and isinstance(error, sqlite3.DatabaseError)
                        and not isinstance(error, _NONFATAL_SQLITE_ERRORS)
                        and (getattr(error, 'sqlite_errorcode', 0) & 0xff) != sqlite3.SQLITE_ERROR):
                    self._failure = error
            if self._failure is not None:
                raise DatabaseFailed(f'Workflow database failed: {self._failure}') from self._failure
            if transaction_error is not None:
                raise transaction_error
            return result
        finally:
            self._lock.release()

    def close(self) -> None:
        """Close storage after any current context block finishes.

        Take no arguments; return None. Repeated calls are harmless. Failed
        connections can still be closed, and failure remains available for
        diagnostics. Later context entries raise DatabaseClosed.
        """
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True
