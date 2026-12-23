#Implement local versions of API functions
from .globals import checkSafePath
from .job_state import JobState, TERMINAL_JOB_STATES
from .utils import buildJobScript
from .mpi import prependBashPreamble
import subprocess
import os
import shlex
from .logging import wfapiLog, wfapiUserQuery
import io
from pathlib import Path
import sqlite3
import threading
import signal
import time

_mpi_launcher: str | None = None
_mpi_preamble: str | None = None


def configureMPILauncher(launcher: str | None, *, preamble: str | None = None) -> None:
    """Set the local MPI launcher executable, or disable MPI with None.

    launcher is a command name or path, without embedded command-line options.
    preamble is optional Bash source run before the job hooks.
    Reject blank names and '~'. Availability is checked by the execution shell
    after pre-launch, allowing hooks to configure PATH. Return None; configuring
    another agent replaces the setting for subsequent submissions.
    """
    if launcher is not None:
        if not isinstance(launcher, str) or not launcher.strip():
            raise ValueError("Local MPI launcher must be a nonempty executable name or None")
        if "~" in launcher:
            raise ValueError("Paths containing '~' are not supported; use an explicit path")
        launcher = launcher.strip()
    global _mpi_launcher, _mpi_preamble
    _mpi_launcher = launcher
    _mpi_preamble = preamble


def getMPILauncher() -> str | None:
    """Return the configured local launcher command or None when MPI is unavailable."""
    return _mpi_launcher


def getMPIPreamble() -> str | None:
    """Return optional Bash source for setting up the local MPI job environment."""
    return _mpi_preamble


def localUsername() -> str:
    """Return the local operating-system username by executing whoami.

    Command execution failures propagate as subprocess exceptions.
    """
    result = subprocess.run(["whoami"], text=True, capture_output=True, check=True)
    return result.stdout.strip()


def localMkdir(path: str, create_parents=True, allow_unsafe=False, *, machine: str = "local") -> int | None:
    """Create path (str) on the manager host under the named machine's sandbox.

    create_parents and allow_unsafe are booleans controlling parent creation
    and sandbox bypass. machine (str) selects the sandbox. Return 1 if the
    directory already exists or None after creating it.
    """
    path = getAbsoluteLocalPath(path)
    if not allow_unsafe and not checkSafePath(machine, path, allow_tmp=machine.lower() == "local"):
        raise Exception("Path is not a subdirectory of the sandbox path")

    if os.path.isdir(path):
        return 1        

    args = [
        "mkdir"        
    ]
    if create_parents:
        args.append("-p")
    args.append(path)

    result = subprocess.run(
        args,
        text=True,
        capture_output=True,        
        check=False,
    )
    
    if result.returncode != 0:
        raise Exception(f"Directory creation failed: {result.stderr}")        


def localLs(path: str) -> list[str]:
    """List a local directory, returning sorted absolute child paths.

    path may be absolute or relative. Include hidden entries, without recursing
    into subdirectories. Reads are not sandbox-restricted; filesystem errors
    propagate to the caller.
    """
    directory = Path(getAbsoluteLocalPath(path))
    return sorted(str(child) for child in directory.iterdir())


def localChmod(path: str, mode: str, allow_unsafe=False, *, machine: str = "local") -> None:
    """Change a local path's permissions, returning None on success.

    path may be absolute or relative and symlinks are followed. mode is a chmod
    permission string, such as '700' or 'u+x'. Unless allow_unsafe is True, the
    resolved target must be inside the named machine's sandbox. machine (str)
    defaults to 'local', which also permits /tmp. Invalid
    modes and filesystem failures raise subprocess exceptions.
    """
    path = getAbsoluteLocalPath(path)
    if not allow_unsafe and not checkSafePath(machine, path, allow_tmp=machine.lower() == "local"):
        raise ValueError("Path is not a subdirectory of the sandbox path")
    subprocess.run(["chmod", "--", mode, path], text=True, capture_output=True, check=True)


def localPathStat(path: str, dereference=True) -> str:
    """Return the local stat command's metadata as a string for path.

    path may be absolute or relative. dereference selects whether to inspect a
    symbolic link's target (True) or the link itself (False). Reads are not
    sandbox-restricted. Command failures raise subprocess exceptions.
    """
    # Preserve the final symlink so stat can honor dereference=False.
    if "~" in str(path):
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    args = ["stat"]
    if dereference:
        args.append("-L")
    result = subprocess.run(args + ["--", str(path)], text=True, capture_output=True, check=True)
    return result.stdout.strip()


def readFileBinary(path: str) -> bytes:
    """Read all contents of a local file at path and return raw bytes.

    Accept absolute or relative paths and follow symlinks. Reads are not
    sandbox-restricted. Path validation and filesystem errors propagate.
    """
    return Path(getAbsoluteLocalPath(path)).read_bytes()


def localPathType(path: str):
    if "~" in str(path):
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    args = [ "file", path]

    result = subprocess.run(
        args,
        text=True,
        capture_output=True,        
        check=False,
    )
    
    if result.returncode != 0:
        raise Exception(f"Failed to run 'file' on {path}: {result.stderr}")      
        
    return result.stdout.strip()

def writeBytes(path: str, content: io.BytesIO, allow_unsafe = False, *, machine: str = "local"):
    """
    Write contents as bytes
    Args:
       path - The path to write to
       content - The file contents as binary
       allow_unsafe - Allow writing to directories outside the sandbox
       machine - Machine name (str) whose sandbox governs this local write
    Return None after writing the bytes.
    """
    
    path = getAbsoluteLocalPath(path)
    if not allow_unsafe and not checkSafePath(machine, path, allow_tmp=machine.lower() == "local"):
        raise Exception("Path is not a subdirectory of the sandbox path")

    try:
        with open(path, "wb") as f:
            f.write(content.getbuffer())
    except Exception as e:
         raise Exception(f"File write to path {path} failed: {e}")

def localCopyFile(path_to: str, path_from: str, allow_unsafe = False, *, machine: str = "local"):
    """Copy a local source file into a checked destination file or directory.

    Resolve directory destinations and symlinks before checking the final file.
    Check the sandbox of machine (str). The default 'local' also allows /tmp.
    allow_unsafe (bool) bypasses the destination check. The source is not
    sandbox-restricted. Return None on success.
    """
    from .api_general import isDirectory

    if "~" in str(path_from) or "~" in str(path_to):
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    source = Path(path_from)
    destination = Path(path_to)
    if isDirectory("local", str(destination), check_exists=True, api_impl="exec"):
        destination /= source.name
    source = source.resolve()
    destination = destination.resolve()
    if not allow_unsafe and not checkSafePath(machine, destination, allow_tmp=machine.lower() == "local"):
        raise Exception("Path is not a subdirectory of the sandbox path")

    if destination == source:
        return

    result = subprocess.run(
        ["cp", str(source), str(destination)],
        text=True,
        capture_output=True,        
        check=False,
    )
    
    if result.returncode != 0:
        raise Exception(f"File copy failed: {result.stderr}")      

def getAbsoluteLocalPath(path: str | Path) -> str:
    """Return a resolved local path, rejecting '~' rather than guessing a user.

    Accept a string or Path, resolve relative paths and symlinks on the manager
    host, and return an absolute string. No filesystem mutation is performed.
    """
    if "~" in str(path):
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    return str(Path(path).resolve())

def resolveFilesystemPath(machine: str, path: str) -> str:
    """Return the absolute path for path (str), resolving host symlinks.

    machine is the configured target name. Local execution, MPI and local
    Slurm targets share the manager's filesystem. The path need not exist.
    """
    return getAbsoluteLocalPath(path)


class LocalJobStatus:
    """The primary component of the workflow manager. It provides submission, tracking and updating of workflows backed by a database. State is updated upon calls to its functions."""

    def __init__(self, filename: str | None = None):
        if filename is not None and "~" in str(filename):
            raise ValueError("Database paths containing '~' are not supported")
        db_path = ":memory:" if filename is None else str(Path(filename))
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row

        with self.conn as conn:
            conn.execute("""
            CREATE TABLE IF NOT EXISTS localjobs (
            job_id TEXT PRIMARY KEY,
            status TEXT,
            name TEXT,
            exit_code INTEGER,
            exit_timestamp REAL
            )
            """)

            # Earlier local status databases can retain their existing jobs.
            columns = {row['name'] for row in conn.execute('PRAGMA table_info(localjobs)')}
            for column, sql_type in (('exit_code', 'INTEGER'), ('exit_timestamp', 'REAL')):
                if column not in columns:
                    conn.execute(f'ALTER TABLE localjobs ADD COLUMN {column} {sql_type}')

    def enqueueJob(self, job_id: str, name: str | None = None):
        with self.conn as conn:        
            conn.execute(
                "INSERT INTO localjobs(job_id, status, name) VALUES (?,?,?)",
                (job_id, "queued", name),
            )

    def startJob(self, job_id : str):
        with self.conn as conn:
            conn.execute("UPDATE localjobs SET status = ? where job_id = ?", ("active", job_id) )        

    def finishJob(self, job_id: str, status: str, *, exit_code: int | None = None) -> None:
        """Record terminal status for job_id (str) and any observed process exit.

        exit_code is the subprocess return code, or None if no exit was observed.
        Store its observation time in Unix seconds with the status. Return None.
        """
        exit_timestamp = time.time() if exit_code is not None else None
        with self.conn as conn:
            conn.execute('UPDATE localjobs SET status = ?, exit_code = ?, exit_timestamp = ? WHERE job_id = ?',
                         (status, exit_code, exit_timestamp, job_id))

    def jobStatus(self, job_id: str) -> JobState:
        """Return recorded state and available exit details for local job_id (str)."""
        with self.conn as conn:
            row = conn.execute('SELECT status, exit_code, exit_timestamp FROM localjobs WHERE job_id = ?', (job_id,)).fetchone()
            if row is None:
                raise Exception(f"Unknown job {job_id}")
            result: JobState = {'state': row['status']}
            if result['state'] in ('completed', 'failed'):
                if row['exit_code'] is not None:
                    result['exit_code'] = row['exit_code']
                if row['exit_timestamp'] is not None:
                    result['exit_timestamp'] = row['exit_timestamp']
            return result

class LocalJobStatusWrapper:
    """Enwrap the status manager in a mutex"""
    def __init__(self, filename: str | None = None):
        self._status_man = LocalJobStatus(filename)
        self._lock = threading.Lock()

    def __enter__(self):        
        self._lock.acquire()
        return self._status_man
            
    def __exit__(self,exc_type, exc_val, exc_tb):
        self._lock.release() #unlock before exception!
        if exc_type:
            raise Exception("Caught exception",exc_type,exc_val,exc_tb)

status_man = None
status_man_db_path = "localjobs.sqlite"

# Runtime handles are deliberately not persisted: local execution is for testing.
_local_jobs = {}
_local_jobs_lock = threading.Lock()
_LOCAL_CANCEL_GRACE_SECONDS = 1.0
_LOCAL_JOB_POLL_SECONDS = 0.1

def setStatusManagerDatabasePath(path: str | None):
    """Override the database path for the status manager. Must be called before the status manager is initialized. Setting it to None will use an in-memory database."""
    if status_man is not None:
        raise Exception("Can only call prior to initialization")
    global status_man_db_path
    if path is not None and "~" in str(path):
        raise ValueError("Database paths containing '~' are not supported")
    status_man_db_path = path

def statusMan():
    global status_man
    if status_man == None:
        status_man = LocalJobStatusWrapper(status_man_db_path)
    return status_man

def getJobState(jobid: str) -> JobState:
    """Return the recorded JobState for local jobid (str), including available exit details."""
    with statusMan() as m:
        return m.jobStatus(jobid)

def findJobByName(name: str) -> str | None:
    with statusMan() as m:
        row = m.conn.execute(
            "SELECT job_id FROM localjobs WHERE name = ? ORDER BY rowid DESC LIMIT 1",
            (name,),
        ).fetchone()
        return None if row is None else row["job_id"]


def cancelJob(jobid: str) -> None:
    """Cancel a queued or running local job and return None after termination.

    jobid is the ID returned by executeJob or executeJobScript. Signal the
    worker to prevent launch or terminate the process group, then wait for its
    acknowledgment. The worker owns signaling, terminal status, and cleanup.
    Already terminal jobs are unchanged. Unknown IDs, missing
    runtime handles, and signaling failures raise exceptions for the caller.
    Jobs cannot be recovered after restarting the application, and descendants
    that deliberately detach into another session are outside this contract.
    """
    with _local_jobs_lock:
        with statusMan() as m:
            status = m.jobStatus(jobid)["state"]
        if status in TERMINAL_JOB_STATES:
            return
        job = _local_jobs.get(jobid)
        if job is None:
            raise ValueError(f"No runtime handle for local job {jobid}")

    # Serialize repeated cancellations without blocking worker progress.
    with job["cancel_lock"]:
        with _local_jobs_lock:
            with statusMan() as m:
                if m.jobStatus(jobid)["state"] in TERMINAL_JOB_STATES:
                    return
            job["cancel_error"] = None
            job["cancel_complete"].clear()
            job["cancel_requested"].set()

        # Wait without holding the registry/database lock needed by the worker.
        job["cancel_complete"].wait()
        if job["cancel_error"] is not None:
            raise job["cancel_error"]


def executeJob(
    executable: str,
    arguments: list[str],
    job_run_dir: str,
    allow_unsafe=False,
    name: str | None = None,
    *,
    ranks: int = 1,
    pre_launch: str | None = None,
    post_launch: str | None = None,
    machine: str = "local",
) -> str:
    """Start a local executable with optional Bash hooks; return its job ID.

    executable is a command name or path; arguments is its literal argument
    list, without shell expansion. job_run_dir is the initial working directory
    and location of the generated wrapper and combined output log. name is
    optional metadata for job discovery. machine (str) selects the sandbox for
    generated output unless allow_unsafe is True. The default 'local' permits /tmp.

    pre_launch runs before the executable in the same shell, preserving exports
    and directory changes. A nonzero final pre-launch status stops the job.
    post_launch runs in a subshell only if pre-launch and the executable both
    succeed. A nonzero status from any stage stops execution and marks the job
    failed. ranks must be a positive integer. With a configured launcher,
    execute launcher -n ranks executable arguments, even for one rank. Without
    a launcher, only ranks=1 is supported and execution is direct. The launcher
    and literal argument list are fixed at submission; executable lookup uses
    the environment after pre-launch. Execution is asynchronous and supports
    cancelJob for the launcher and its local process group.
    """
    if "~" in executable:
        raise ValueError("Paths containing '~' are not supported; use an explicit path")
    if type(ranks) is not int or ranks < 1:
        raise ValueError("Local ranks must be a positive integer")
    command = [executable, *arguments]
    launcher = getMPILauncher()
    if launcher is not None:
        command = [launcher, "-n", str(ranks), *command]
        pre_launch = prependBashPreamble(pre_launch or "", getMPIPreamble()) or None
    elif ranks != 1:
        raise ValueError("Direct local execution requires exactly one rank")
    return executeCommand(command, job_run_dir, allow_unsafe=allow_unsafe, name=name,
                          pre_launch=pre_launch, post_launch=post_launch, machine=machine)


def executeCommand(command: list[str], job_run_dir: str, *, allow_unsafe=False,
                   name: str | None = None, pre_launch: str | None = None,
                   post_launch: str | None = None, machine: str = "local") -> str:
    """Run a prepared argument vector with Bash hooks and return the local job ID.

    command is the executable and its literal arguments. job_run_dir (str)
    is the working directory and holds the wrapper and log. machine (str)
    selects the sandbox, and allow_unsafe (bool) bypasses the output checks.
    name labels the job. pre_launch and post_launch are optional shell
    commands. The wrapper stops after a failed pre-launch or command.
    """
    script_body = "#!/bin/bash\n" + buildJobScript(command, pre_launch, post_launch)
    return _startLocalJob(script_body, job_run_dir, allow_unsafe=allow_unsafe, name=name, machine=machine)


def executeJobScript(
    script_body: str,
    job_run_dir: str,
    allow_unsafe=False,
    name: str | None = None,
    *,
    machine: str = "local",
) -> str:
    """
    Start a local job asynchronously and return its job ID as a string.
    script_body: The content of the batch script. If you are executing an existing script, use "source /path/to/script"    
    job_run_dir: Existing directory containing the generated wrapper and log.
    name: Optional job name recorded with the local job metadata.
    allow_unsafe: Bypass local output path checks.
    machine: Sandbox name (str) for the run directory, wrapper and log.
        The default 'local' also permits /tmp.

    A worker thread waits for a Bash subprocess in its own process group.
    Runtime handles are kept in memory for cancelJob; they do not survive a
    restart. Execution errors mark the job failed and release its handles.
    """
    return _startLocalJob(script_body, job_run_dir, allow_unsafe=allow_unsafe, name=name, machine=machine)


def _startLocalJob(
    script_body: str,
    job_run_dir: str,
    allow_unsafe=False,
    name: str | None = None,
    *,
    machine: str = "local",
) -> str:
    """Check outputs and start a cancelable local Bash job; return its ID.

    script_body is the complete wrapper source. job_run_dir receives
    exec_wrap.sh and run.<jobid>.log. allow_unsafe bypasses output sandbox
    membership checks, machine (str) selects the sandbox, and name is recorded
    for discovery. Shared by executable
    and arbitrary-script submissions: creates the job record, registers the
    worker and subprocess, records completion/failure, and releases handles.
    The worker owns completion, failure, and cancellation, waking immediately
    for cancellation requests and polling normal completion every 0.1 seconds.
    Cancellation errors are returned to the waiting caller and retain the
    worker for retries. Validation and thread-start errors propagate; other
    worker errors are logged and mark failure.
    """

    job_run_dir = getAbsoluteLocalPath(job_run_dir)
    wrapper_path = Path(job_run_dir) / "exec_wrap.sh"
    allow_tmp = machine.lower() == "local"
    # Reject unsafe outputs before recording a job or starting its worker.
    if not allow_unsafe and (
        not checkSafePath(machine, job_run_dir, allow_tmp=allow_tmp)
        or not checkSafePath(machine, wrapper_path, allow_tmp=allow_tmp)
    ):
        raise ValueError("Local job output is not below a sandbox directory or /tmp")
    jobid = subprocess.run(["cat", "/proc/sys/kernel/random/uuid"], capture_output=True, text=True).stdout.strip()
    logfile = Path(job_run_dir) / f"run.{jobid}.log"
    if not allow_unsafe and not checkSafePath(machine, logfile, allow_tmp=allow_tmp):
        raise ValueError("Local job log is not below a sandbox directory or /tmp")
    with statusMan() as m:
        m.enqueueJob(jobid, name=name)

    job = {
        "cancel_requested": threading.Event(),
        "cancel_complete": threading.Event(),
        "cancel_error": None,
        "cancel_lock": threading.Lock(),
        "process": None,
        "thread": None,
    }

    def _run():
        process = None
        cancellation_pending = False
        try:
            wfapiLog(f"Executing local job {jobid}")
            # Launch and handle publication are atomic with cancellation.
            with _local_jobs_lock:
                if not job["cancel_requested"].is_set():
                    with open(wrapper_path, "w") as f:
                        f.write(script_body)
                    cmd = f"cd {shlex.quote(job_run_dir)} && chmod u+x exec_wrap.sh && ./exec_wrap.sh"
                    with open(logfile, "w") as f:
                        with statusMan() as m:
                            m.startJob(jobid)
                        process = subprocess.Popen(
                            cmd, shell=True, text=True, stdout=f,
                            stderr=subprocess.STDOUT, executable="/bin/bash",
                            start_new_session=True,
                        )
                        job["process"] = process

            while True:
                # Event.wait wakes immediately on cancellation without busy polling.
                if job["cancel_requested"].wait(timeout=_LOCAL_JOB_POLL_SECONDS):
                    cancellation_pending = True
                    try:
                        if process is not None:
                            # Stop descendants too, even if the original shell exited.
                            try:
                                os.killpg(process.pid, signal.SIGTERM)
                            except ProcessLookupError:
                                pass
                            deadline = time.monotonic() + _LOCAL_CANCEL_GRACE_SECONDS
                            while True:
                                process.poll()  # Reap the shell when possible.
                                try:
                                    os.killpg(process.pid, 0)
                                except ProcessLookupError:
                                    break
                                if time.monotonic() >= deadline:
                                    try:
                                        os.killpg(process.pid, signal.SIGKILL)
                                    except ProcessLookupError:
                                        pass
                                    break
                                time.sleep(0.02)
                            process.wait()
                        with _local_jobs_lock:
                            with statusMan() as m:
                                m.finishJob(jobid, "canceled")
                        return
                    except Exception as exc:
                        wfapiLog(f"Could not cancel local job {jobid}: {exc}")
                        with _local_jobs_lock:
                            # Acknowledge this failure; remain alive for a new request.
                            job["cancel_error"] = exc
                            job["cancel_requested"].clear()
                            job["cancel_complete"].set()
                        continue

                with _local_jobs_lock:
                    # A request arriving after the timeout takes precedence over exit.
                    if job["cancel_requested"].is_set():
                        continue
                    returncode = process.poll() if process is not None else None
                    if returncode is not None and not cancellation_pending:
                        with statusMan() as m:
                            m.finishJob(jobid, "completed" if returncode == 0 else "failed", exit_code=returncode)
                        return
        except Exception as exc:
            wfapiLog(f"Local job {jobid} failed: {exc}")
            with _local_jobs_lock:
                job["cancel_error"] = exc
                with statusMan() as m:
                    m.finishJob(jobid, "failed")
        finally:
            with _local_jobs_lock:
                _local_jobs.pop(jobid, None)
                job["cancel_complete"].set()

    worker = threading.Thread(target=_run)
    job["thread"] = worker
    with _local_jobs_lock:
        _local_jobs[jobid] = job
    try:
        worker.start()
    except Exception as exc:
        with _local_jobs_lock:
            with statusMan() as m:
                m.finishJob(jobid, "failed")
            _local_jobs.pop(jobid, None)
            job["cancel_error"] = exc
            job["cancel_complete"].set()
        raise

    return jobid
