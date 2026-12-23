"""Stand-ins for a shape's runner, its futures and results: what a server test dispatches to instead of Globus Compute.
(Moved out of tests/test_server.py, consolidation Stage 7.)"""
import concurrent.futures

from globus_compute_sdk.errors import TaskExecutionFailed

from hpc_bridge.runner import CanaryResult


class _Res:
    def __init__(self, rc, out, err):
        self.returncode = rc
        self.stdout = out
        self.stderr = err


class _DoneFuture:
    """An already-resolved future — the fast-task path: _run_shell gets the result within the
    sync-wait and returns 'complete'."""

    def __init__(self, res=None, exc=None):
        self._res, self._exc = res, exc

    def done(self):
        return True

    def add_done_callback(self, fn):
        fn(self)

    def cancelled(self):
        return False

    def exception(self, timeout=None):
        return self._exc

    def result(self, timeout=None):
        if self._exc is not None:
            raise self._exc
        return self._res


class _PendingFuture(concurrent.futures.Future):
    """A controllable future: starts not-done so result(timeout) raises TimeoutError (so _run_shell
    hands back a poll handle once its runner's sync-wait is over). finish()/fail()/cancel() resolve it for a later
    poll. A concurrent.futures.Future, as the SDK's is: the server waits on it with asyncio.wrap_future."""

    def __init__(self):
        super().__init__()
        self._res = None
        self._exc = None
        self._done = False
        self._cancelled = False
        self._callbacks = []

    def done(self):
        return self._done or self._cancelled

    def add_done_callback(self, fn):
        if self.done():
            fn(self)
        else:
            self._callbacks.append(fn)

    def _resolved(self):
        for fn in self._callbacks:
            fn(self)
        self._callbacks = []

    def cancelled(self):
        return self._cancelled

    def exception(self, timeout=None):
        if not self.done():
            raise TimeoutError()
        return None if self._cancelled else self._exc

    def result(self, timeout=None):
        if self._cancelled:
            from concurrent.futures import CancelledError

            raise CancelledError()
        if not self._done:
            raise TimeoutError()
        if self._exc is not None:
            raise self._exc
        return self._res

    def finish(self, res):
        self._res, self._done = res, True
        self._resolved()

    def fail(self, exc):
        self._exc, self._done = exc, True
        self._resolved()

    def cancel(self):
        self._cancelled = True
        self._resolved()


class _FakeRunner:
    check_prefix = "check"  # its checks' task ids: check-1, check-2, … (a test with several runners may set its own)

    def __init__(
        self, endpoint_id, res, *, canary_result=None, walltime=1780.0, timeout=0.05, pending=False
    ):
        self.endpoint_id = endpoint_id
        self._res = res
        self.walltime = walltime  # the per-task ceiling _run_shell records on a poll handle
        # the client sync-wait _run_shell blocks for before handing a handle (a real wait: short, for a pending task)
        self.timeout = timeout
        self.pending = pending  # True -> submit() returns a not-done future (long task -> poll handle)
        # default: a live worker (so existing warm-path tests stay warm); pass a not-ok
        # canary_result to simulate the cold-start gap (manager up, no worker yet).
        self._canary = canary_result or CanaryResult(
            ok=True, worker_host="a070", worker_python="3.11.7", worker_dill="0.3.9"
        )
        self.closed = False
        self.commands = []
        self.futures = []
        self.canaries = 0
        # the checks this runner "sent" (as GlobusRunner.sent_checks): a canary that timed out stays queued on the
        # endpoint (one at a time, reused while pending, as the real runner does); an answer resolves it, a failure
        # fails it. `lookup` (task id -> {"pending", "status"}) stands in for the SDK client's get_task; None: unset.
        self.checks = []
        self.lookup = None

    def submit(self, command):
        self.commands.append(command)
        fut = _PendingFuture() if self.pending else _DoneFuture(self._res)
        self.futures.append(fut)
        return fut

    async def run(self, command):
        self.commands.append(command)
        return self._res

    def pending_check(self):
        """The check still out (as GlobusRunner.pending_check): the last one sent, not resolved."""
        return self.checks[-1] if self.checks and not self.checks[-1].done() else None

    def holds_check(self, check):
        """`check` is the last one sent and its answer unread (as GlobusRunner.holds_check)."""
        return bool(self.checks) and self.checks[-1] is check and id(check) not in self.__dict__.get("read", set())

    def read_check(self, check):
        """A wait's look (as GlobusRunner.read_check): the landed `check`'s answer, read once — None when it has not
        landed, is not the last one sent, or another call read it already (`canary` hands a landed check back once)."""
        read = self.__dict__.setdefault("read", set())
        if not (self.checks and self.checks[-1] is check and check.done()) or id(check) in read:
            return None
        read.add(id(check))
        self.reads = getattr(self, "reads", 0) + 1
        return self._canary

    async def canary(self, timeout=8.0):
        self.canaries += 1
        c = self._canary
        live = self.checks[-1] if self.checks and not self.checks[-1].done() else None
        if live is None and self.checks and self.checks[-1].done():
            self.__dict__.setdefault("read", set()).add(id(self.checks[-1]))   # a landed check, handed back once
        if not c.ok and live is None:  # a check that does not answer is a task sent: queued (timeout), or failed
            live = _PendingFuture()
            live.task_id = f"{self.check_prefix}-{len(self.checks) + 1}"
            self.checks.append(live)
        if live is not None and c.ok:
            live.finish(_Res(0, "HPCB_CANARY", ""))  # a worker answered the check still queued
        elif live is not None and c.error != "timeout":
            live.fail(TaskExecutionFailed(c.error or "failed", "0"))  # the endpoint's verdict, as the SDK delivers it
        return c

    def _service(self, tid):
        """The web service's view of one of this runner's tasks, as SDK 4.18's `Client.get_task` returns it: pending
        while its future is (or failed on the client's side alone), RAISING TaskExecutionFailed once the endpoint failed
        it, a success once it ran."""
        fut = next((f for f in [*self.checks, *self.futures] if getattr(f, "task_id", None) == tid), None)
        if fut is None or not fut.done() or fut.cancelled():
            return {"pending": True, "status": "waiting-for-nodes"}
        exc = fut.exception()
        if isinstance(exc, TaskExecutionFailed):
            raise exc
        if exc is not None:
            return {"pending": True, "status": "running"}
        return {"pending": False, "status": "success", "task_id": tid, "result": fut.result()}

    def task_client(self):
        """The SDK Client stand-in: `get_task` late-bound (a test may change what the service answers after a retire, as
        with the real client) — `lookup` when a test sets one, else `_service`."""
        from types import SimpleNamespace

        return SimpleNamespace(get_task=lambda tid: (self.lookup or self._service)(tid))

    def sent_checks(self):
        client = self.task_client()
        return [(f, client, 0.0) for f in self.checks
                if not (f.done() and not f.cancelled() and f.exception() is None)]

    def close(self):
        self.closed = True


def _sdk_get_task(failed_ids=(), ok_ids=(), always_failed=False):
    def get_task(tid):
        if always_failed or tid in failed_ids:
            raise TaskExecutionFailed("parsl.executors.errors.BadStateException: Executor is in bad state", "1")
        if tid in ok_ids:
            return {"pending": False, "status": "success", "task_id": tid, "result": object()}
        return {"pending": True, "status": "waiting-for-nodes"}
    return get_task
