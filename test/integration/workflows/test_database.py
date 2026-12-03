"""Thread serialization, transaction outcomes and lifetime of shared SQLite storage."""

from concurrent.futures import ThreadPoolExecutor
import sqlite3
from threading import Event
import unittest

from amscjobmanager.database import DatabaseClosed, DatabaseFailed, LockedConnection
from amscjobmanager.action_manager import ActionStatus, ActionStatusGroup, initializeActionStatusViews


class FaultingConnection(sqlite3.Connection):
    """SQLite test connection injecting entry/transaction errors after real rollback.

    entry_error and exit_error are sqlite3.Error | None, set by each test.
    Normal SQLite statements and transactions run unless an error is supplied.
    """

    entry_error = None
    exit_error = None

    def __enter__(self):
        """Return the SQLite connection or raise entry_error; take no explicit arguments."""
        if self.entry_error is not None:
            raise self.entry_error
        return super().__enter__()

    def __exit__(self, exc_type, exc_value, traceback):
        """Finish the real transaction or roll back and inject exit_error.

        exc_type (type | None), exc_value (BaseException | None) and traceback
        describe the block outcome, or are all None for success. Return SQLite's
        context result or raise the supplied
        SQLite error to model commit/rollback storage failure.
        """
        if self.exit_error is not None:
            self.rollback()
            raise self.exit_error
        return super().__exit__(exc_type, exc_value, traceback)


class DatabaseTests(unittest.TestCase):
    def setUp(self):
        """Create a shared in-memory database and its test table; return None."""
        self.database = LockedConnection(sqlite3.connect(':memory:', check_same_thread=False))
        self.addCleanup(self.database.close)
        with self.database as conn:
            conn.execute('CREATE TABLE effects (value TEXT)')

    def test_raw_connection_persists_and_transaction_outcomes_are_preserved(self):
        """Yield a normal connection, commit success and roll back a failed block.

        Re-entering the context must retain the same in-memory database, while
        an exception must leave no partially written row behind.
        """
        with self.database as conn:
            self.assertIs(type(conn), sqlite3.Connection)
            original = conn
            conn.execute("INSERT INTO effects VALUES ('committed')")
        with self.assertRaisesRegex(RuntimeError, 'abort'):
            with self.database as conn:
                conn.execute("INSERT INTO effects VALUES ('rolled back')")
                raise RuntimeError('abort')
        with self.database as conn:
            self.assertIs(conn, original)
            self.assertEqual(conn.execute('SELECT value FROM effects').fetchall(), [('committed',)])

    def test_status_views_define_shared_groups_and_workflow_mapping(self):
        """Query both views and verify the SQL rules match the action lifecycle.

        Every enum state must have a workflow mapping. LIVE excludes submission
        and terminal states; EXECUTING adds submission. A completed head maps to
        ACTIVE until WorkflowData explicitly advances beyond the workflow's last stage.
        """
        initializeActionStatusViews(self.database)
        with self.database as conn:
            mapping = dict(conn.execute('SELECT action_status, workflow_status FROM action_status_mapping'))
            groups = conn.execute('SELECT group_name, action_status FROM action_status_groups').fetchall()
        self.assertEqual(mapping, {
            'PENDING': 'PENDING', 'WAITING': 'PENDING', 'SCHEDULING': 'ACTIVE', 'ACTIVE': 'ACTIVE',
            'PROVIDER_HELD': 'ACTIVE', 'COMPLETED': 'ACTIVE', 'FAILED': 'FAILED',
            'CANCELING': 'CANCELING', 'CANCELED': 'CANCELED',
        })
        self.assertEqual(set(mapping), {status.name for status in ActionStatus})
        self.assertEqual(set(groups), {
            ('LIVE', 'ACTIVE'), ('LIVE', 'PROVIDER_HELD'),
            ('EXECUTING', 'SCHEDULING'), ('EXECUTING', 'ACTIVE'), ('EXECUTING', 'PROVIDER_HELD'),
        })
        self.assertEqual(set(groups), {(group.name, status.name)
                                       for group in ActionStatusGroup for status in group.value})

    def test_status_views_are_read_only_and_initialization_preserves_records(self):
        """Reject view mutations and safely initialize the shared rules repeatedly.

        Action managers and WorkflowData can share a connection; none may overwrite
        existing records or turn library status rules into editable table data.
        """
        initializeActionStatusViews(self.database)
        with self.database as conn:
            conn.execute("INSERT INTO effects VALUES ('retained')")
        initializeActionStatusViews(self.database)
        for statement in (
            "INSERT INTO action_status_groups VALUES ('LIVE', 'FAILED')",
            "UPDATE action_status_mapping SET workflow_status = 'FAILED' WHERE action_status = 'ACTIVE'",
        ):
            with self.subTest(statement=statement), self.assertRaises(sqlite3.OperationalError):
                with self.database as conn:
                    conn.execute(statement)
        with self.database as conn:
            self.assertEqual(conn.execute('SELECT value FROM effects').fetchall(), [('retained',)])
            self.assertEqual(conn.execute("SELECT workflow_status FROM action_status_mapping WHERE action_status = 'ACTIVE'").fetchone(),
                             ('ACTIVE',))

    def test_concurrent_transaction_cannot_commit_another_threads_write(self):
        """Keep a failed transaction isolated from another thread's successful write.

        Pause one writer after insertion. A second writer must wait outside its
        context until the first rolls back, then commit only its own row.
        """
        first_inside, second_ready, second_inside, release = Event(), Event(), Event(), Event()

        def first_writer():
            """Insert a row, wait for the test, then roll it back; return None."""
            with self.database as conn:
                conn.execute("INSERT INTO effects VALUES ('first')")
                first_inside.set()
                if not release.wait(2):
                    raise TimeoutError('Test did not release the first writer')
                raise RuntimeError('abort first')

        def second_writer():
            """Wait for exclusive access and commit a separate row; return None."""
            second_ready.set()
            with self.database as conn:
                second_inside.set()
                conn.execute("INSERT INTO effects VALUES ('second')")

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(first_writer)
            try:
                self.assertTrue(first_inside.wait(1))
                second = pool.submit(second_writer)
                self.assertTrue(second_ready.wait(1))
                self.assertFalse(second_inside.wait(.05), 'Transactions overlapped')
            finally:
                release.set()
            with self.assertRaisesRegex(RuntimeError, 'abort first'):
                first.result(timeout=2)
            second.result(timeout=2)
        with self.database as conn:
            self.assertEqual(conn.execute('SELECT value FROM effects').fetchall(), [('second',)])

    def test_readonly_write_failure_is_shared_and_rejects_other_threads(self):
        """A real read-only SQLite write fails the wrapper and all later accesses.

        Retain the first SQLite cause, verify reads are rejected too, and check
        another thread cannot deadlock or use failed storage. Close still works.
        """
        with self.database as raw:
            raw.execute('PRAGMA query_only = ON')
        with self.assertRaises(DatabaseFailed) as caught:
            with self.database as conn:
                conn.execute("INSERT INTO effects VALUES ('cannot write')")
        failure = self.database.failure
        self.assertIs(caught.exception.__cause__, failure)
        self.assertEqual(failure.sqlite_errorcode, sqlite3.SQLITE_READONLY)

        def try_read():
            """Attempt a read from the failed wrapper; return no value, raise DatabaseFailed."""
            with self.database as conn:
                conn.execute('SELECT * FROM effects')

        with ThreadPoolExecutor(max_workers=1) as pool:
            with self.assertRaises(DatabaseFailed) as later:
                pool.submit(try_read).result(timeout=2)
        self.assertIs(later.exception.__cause__, failure)
        self.assertEqual(raw.execute('SELECT * FROM effects').fetchall(), [])
        self.database.close()
        self.assertIs(self.database.failure, failure)

    def test_constraint_and_binding_errors_do_not_fail_shared_storage(self):
        """Expected input/SQL-usage errors roll back normally without marking storage unhealthy."""
        with self.database as conn:
            conn.execute('CREATE TABLE unique_values (value INTEGER UNIQUE)')
            conn.execute('INSERT INTO unique_values VALUES (1)')
        with self.assertRaises(sqlite3.IntegrityError):
            with self.database as conn:
                conn.execute('INSERT INTO unique_values VALUES (1)')
        with self.assertRaises(sqlite3.ProgrammingError):
            with self.database as conn:
                conn.execute('INSERT INTO unique_values VALUES (?)')
        self.assertIsNone(self.database.failure)
        with self.database as conn:
            conn.execute('INSERT INTO unique_values VALUES (2)')
            self.assertEqual(conn.execute('SELECT value FROM unique_values ORDER BY value').fetchall(), [(1,), (2,)])

    def test_commit_failure_records_first_cause_and_rolls_back_effects(self):
        """A storage exception from context commit is shared even though the body succeeded."""
        raw = sqlite3.connect(':memory:', factory=FaultingConnection, check_same_thread=False)
        database = LockedConnection(raw)
        self.addCleanup(database.close)
        with database as conn:
            conn.execute('CREATE TABLE effects (value INTEGER)')
        error = sqlite3.OperationalError('disk I/O error during commit')
        raw.exit_error = error
        with self.assertRaises(DatabaseFailed) as caught:
            with database as conn:
                conn.execute('INSERT INTO effects VALUES (1)')
        self.assertIs(database.failure, error)
        self.assertIs(caught.exception.__cause__, error)
        self.assertEqual(raw.execute('SELECT * FROM effects').fetchall(), [])
        with self.assertRaises(DatabaseFailed):
            with database:
                self.fail('Failed commit storage was reused')

    def test_rollback_failure_preserves_the_original_body_storage_error(self):
        """When both work and rollback fail, retain the first failure as the shared cause."""
        raw = sqlite3.connect(':memory:', factory=FaultingConnection, check_same_thread=False)
        database = LockedConnection(raw)
        self.addCleanup(database.close)
        original = sqlite3.OperationalError('database disk is full')
        raw.exit_error = sqlite3.OperationalError('rollback I/O failure')
        with self.assertRaises(DatabaseFailed) as caught:
            with database:
                raise original
        self.assertIs(database.failure, original)
        self.assertIs(caught.exception.__cause__, original)

    def test_connection_entry_storage_failure_is_shared(self):
        """Record context-entry failure and release the lock so future accesses reject promptly."""
        raw = sqlite3.connect(':memory:', factory=FaultingConnection, check_same_thread=False)
        database = LockedConnection(raw)
        self.addCleanup(database.close)
        original = sqlite3.OperationalError('cannot open database file')
        raw.entry_error = original
        with self.assertRaises(DatabaseFailed) as caught:
            with database:
                self.fail('Failed storage was yielded')
        self.assertIs(caught.exception.__cause__, original)
        self.assertIs(database.failure, original)
        with self.assertRaises(DatabaseFailed):
            with database:
                self.fail('Failed storage was yielded again')

    def test_nested_failure_cannot_be_caught_to_commit_outer_writes(self):
        """Catching a nested failure must still roll back writes made through the outer raw handle."""
        with self.assertRaises(DatabaseFailed):
            with self.database as raw:
                try:
                    with self.database:
                        raise sqlite3.OperationalError('disk failure')
                except DatabaseFailed:
                    pass
                raw.execute("INSERT INTO effects VALUES ('must roll back')")
        self.assertEqual(raw.execute('SELECT * FROM effects').fetchall(), [])

    def test_deferred_constraint_commit_failure_remains_recoverable(self):
        """A deferred foreign-key error at commit is validation failure, not failed storage."""
        with self.database as conn:
            conn.execute('PRAGMA foreign_keys = ON')
            conn.execute('CREATE TABLE parents (id INTEGER PRIMARY KEY)')
            conn.execute('CREATE TABLE children (parent_id INTEGER REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED)')
        with self.assertRaises(sqlite3.IntegrityError):
            with self.database as conn:
                conn.execute('INSERT INTO children VALUES (99)')
        self.assertIsNone(self.database.failure)
        with self.database as conn:
            conn.execute('INSERT INTO parents VALUES (1)')
            conn.execute('INSERT INTO children VALUES (1)')
            self.assertEqual(conn.execute('SELECT * FROM children').fetchall(), [(1,)])

    def test_close_waits_for_access_and_rejects_late_workers(self):
        """Serialize shutdown with an active block and reject subsequent access.

        Hold a context while another thread closes storage. Closure must wait,
        and later worker entry must raise DatabaseClosed rather than use SQLite.
        """
        attempted, closed = Event(), Event()

        def close_database():
            """Request database closure, then signal completion; return None."""
            attempted.set()
            self.database.close()
            closed.set()

        with ThreadPoolExecutor(max_workers=1) as pool:
            with self.database as conn:
                closing = pool.submit(close_database)
                self.assertTrue(attempted.wait(1))
                self.assertFalse(closed.wait(.05), 'Storage closed inside an active block')
                conn.execute("INSERT INTO effects VALUES ('before close')")
            closing.result(timeout=2)
        with self.assertRaises(DatabaseClosed):
            with self.database:
                self.fail('Closed storage was yielded')
        self.database.close()


if __name__ == '__main__':
    unittest.main()
