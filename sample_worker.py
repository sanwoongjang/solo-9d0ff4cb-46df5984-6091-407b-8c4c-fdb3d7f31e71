"""Sample log-compression worker used by the ops page.

The worker is deliberately small but has real threads doing compression work so
that a stack dump shows meaningful Python stacks.  Its /ping endpoint can be
switched into an unresponsive mode from the web UI; the admin endpoint remains
on a separate thread so the process can always be told to recover.

When started with ``--data-root`` it also runs the preset archive jobs found on
disk: every input file is gzipped into the job's ``out/`` directory through a
temporary ``.part`` file and an atomic rename, so a file is downloadable only
once it is complete.  The job state is reported to ``state.json`` after each
file; a finished artifact is reused without recompressing even when the report
never happened (simulated by the page's ``after_complete`` hang point).
"""

from __future__ import annotations

import argparse
import ctypes
import gzip
import json
import os
import sys
import threading
import time
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from archive_jobs import ArchiveStore, gzip_looks_complete


def _allow_ptrace() -> None:
    """Allow same-uid tools such as py-spy to attach (yama ptrace_scope=1)."""
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        pr_set_ptracer = 0x59616D61
        pr_set_ptracer_any = ctypes.c_ulong(-1).value
        libc.prctl(pr_set_ptracer, pr_set_ptracer_any, 0, 0, 0)
    except Exception:
        pass


def _exit_when_stdin_closes() -> None:
    """Exit if the supervisor goes away.

    PR_SET_PDEATHSIG is not usable here: the parent is multi-threaded, and the
    kernel ties the death signal to the *thread* that forked, so a request
    thread finishing would kill a healthy worker.  Instead the parent keeps our
    stdin pipe open; EOF (parent exit, even SIGKILL) means shut down.
    """

    def watch() -> None:
        try:
            while sys.stdin.buffer.read(4096):
                pass
        except Exception:
            pass
        os._exit(0)

    threading.Thread(target=watch, name="parent-watchdog", daemon=True).start()


class WorkerState:
    def __init__(self) -> None:
        self.responsive = threading.Event()
        self.responsive.set()
        self.stopping = threading.Event()
        self.lock = threading.Lock()
        self.started_at = time.time()
        self.compressions = [0, 0, 0]

    def set_responsive(self, value: bool) -> None:
        if value:
            self.responsive.set()
        else:
            self.responsive.clear()


class CompressionThread(threading.Thread):
    def __init__(self, index: int, state: WorkerState) -> None:
        super().__init__(name=f"compress-{index}", daemon=True)
        self.index = index
        self.state = state

    def run(self) -> None:
        payload = (b"2026-11-29 INFO compression sample line\n" * 256)
        while not self.state.stopping.is_set():
            _ = zlib.compress(payload, level=6)
            with self.state.lock:
                self.state.compressions[self.index] += 1
            self.state.stopping.wait(0.12)


class ArchiveRunner(threading.Thread):
    """Compress every pending preset batch job, one file at a time.

    Files are written to ``.<name>.part`` and renamed into place only after the
    gzip stream is closed and flushed.  A final artifact whose name already
    exists and looks like a closed gzip stream is reused without reading it.

    The runner reports progress *after* a file lands.  Simulated disconnections
    let the test show the two interesting failures:

    * ``mid_compress``: park the thread in the middle of a file.  ``/ping``
      blocks too while the runner is parked, so the supervisor's probe times
      out and its existing restart logic replaces the process;
    * ``after_complete``: park after the rename but before the report.  The
      artifact is already downloadable and the next worker skips it.
    """

    def __init__(
        self,
        store: ArchiveStore,
        *,
        generation: int = 1,
        throttle: float = 0.0,
        poll_interval: float = 0.5,
    ) -> None:
        super().__init__(name="archive-runner", daemon=True)
        self.store = store
        self.generation = generation
        self.throttle = max(0.0, throttle)
        self.poll_interval = max(0.05, poll_interval)
        self.stopping = threading.Event()
        self.responsive = threading.Event()
        self.responsive.set()
        self.lock = threading.Lock()
        self.status = "idle"
        self.job_id: str | None = None
        self.current_file: str | None = None
        self.current_bytes = 0
        self.current_size = 0
        self.hung_at: str | None = None
        self.error: str | None = None
        self.completed: list[str] = []
        self.reported: list[str] = []
        self.reused: list[str] = []
        self.adopted: set[str] = set()
        self.started_at = time.time()

    # ------------------------------------------------------------- reporting
    def _report(self, *, force_status: str | None = None) -> None:
        if not self.job_id:
            return
        with self.lock:
            payload = {
                "job_id": self.job_id,
                "worker_pid": os.getpid(),
                "generation": self.generation,
                "status": force_status or self.status,
                "current": self.current_file,
                "current_bytes": self.current_bytes,
                "current_size": self.current_size,
                "completed": list(self.completed),
                # Files this child itself finished and reported.  On adoption
                # (all artifacts already on disk) the previous child's reports
                # are kept distinct from files this child merely reused.
                "reported_completed": list(self.reported),
                "reused": list(self.reused),
                "hung_at": self.hung_at,
                "error": self.error,
                "updated_at": time.time(),
            }
        try:
            self.store.write_state(self.job_id, payload)
        except OSError:
            pass

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "status": self.status,
                "job_id": self.job_id,
                "current_file": self.current_file,
                "current_bytes": self.current_bytes,
                "current_size": self.current_size,
                "hung_at": self.hung_at,
                "completed": len(self.completed),
                "reused": len(self.reused),
            }

    # ------------------------------------------------------------- hang points
    def _park(self, kind: str) -> None:
        with self.lock:
            self.status = "hung"
            self.hung_at = kind
        self._report(force_status="hung")
        # The archive thread marks itself unresponsive for the duration of the
        # simulated disconnection.  The /ping handler waits on this event, so
        # the supervisor's probe times out exactly as it would for a hung
        # process.  Clearing the flag is what "recovers" the sample (recovery
        # is not needed when the supervisor replaces the process first).
        self.responsive.clear()
        self.responsive.wait()
        with self.lock:
            self.status = "running"
            self.hung_at = None
        self._report(force_status="running")

    def _maybe_hang(self, kind: str) -> None:
        # The ops page arms the on-disk flag; whichever process reaches the
        # matching archive point first consumes it.  If the worker is replaced
        # before reaching it, the replacement finds it instead.
        try:
            hit = self.store.take_hang(kind)
        except OSError:
            hit = False
        if hit:
            self._park(kind)

    # ------------------------------------------------------------- compression
    def _compress_one(self, source: str, artifact: str, part: str) -> None:
        os.makedirs(os.path.dirname(part), exist_ok=True)
        try:
            os.unlink(part)
        except FileNotFoundError:
            pass
        size = os.path.getsize(source)
        with self.lock:
            self.current_size = size
            self.current_bytes = 0
        last_report = time.monotonic()
        hunk = 0
        with open(source, "rb") as src, open(part, "wb") as raw:
            with gzip.GzipFile(
                filename=os.path.basename(artifact),
                mode="wb",
                fileobj=raw,
                compresslevel=6,
                mtime=0,
            ) as gz:
                while True:
                    if self.stopping.is_set():
                        raise RuntimeError("worker 正在退出")
                    block = src.read(256 * 1024)
                    if not block:
                        break
                    gz.write(block)
                    hunk += 1
                    with self.lock:
                        self.current_bytes += len(block)
                    if self.throttle > 0:
                        time.sleep(self.throttle)
                    now = time.monotonic()
                    if now - last_report >= 0.5:
                        self._report()
                        last_report = now
                    if hunk == 1:
                        # Flush what exists so a mid-file hang leaves a real
                        # (still non-downloadable) .part on disk, then park.
                        gz.flush()
                        raw.flush()
                        self._report()
                        self._maybe_hang("mid_compress")
            raw.flush()
            os.fsync(raw.fileno())
        # The gzip stream is closed and on disk; only now may it be visible.
        os.replace(part, artifact)
        self._maybe_hang("after_complete")

    # ------------------------------------------------------------- one job
    def _process_job(self, manifest: dict) -> None:
        job_id = manifest["job_id"]
        with self.lock:
            self.job_id = job_id
            self.status = "running"
            self.completed = []
            self.reported = []
            self.reused = []
            self.error = None
            self.current_file = None
            self.current_bytes = 0
            self.current_size = 0
        self._report()
        for entry in manifest.get("files", []):
            name = entry["name"]
            artifact = self.store.artifact_path(manifest, name)
            part = self.store.part_path(manifest, name)
            if gzip_looks_complete(artifact):
                # Complete on disk — reuse it even if no report ever recorded it
                # as finished (e.g. the previous child died after the rename,
                # or this child was replaced after the last rename).
                with self.lock:
                    self.reused.append(name)
                    self.current_file = None
                self._report()
                continue
            with self.lock:
                self.current_file = name
                self.hung_at = None
            self._report()
            self._compress_one(self.store.input_path(manifest, name), artifact, part)
            with self.lock:
                self.completed.append(name)
                self.reported.append(name)
                self.current_file = None
                self.current_bytes = 0
                self.current_size = 0
            self._report()
        with self.lock:
            self.status = "done"
        self._report()
        time.sleep(3.0)  # keep the report attributable to this PID briefly

    def _pending(self) -> list[dict]:
        pending = []
        for manifest in self.store.list_manifests():
            entries = manifest.get("files", [])
            if not entries:
                continue
            if all(
                gzip_looks_complete(self.store.artifact_path(manifest, entry["name"]))
                for entry in entries
            ):
                continue
            pending.append(manifest)
        pending.sort(key=lambda item: item.get("created_at", 0))
        return pending

    def _adopt_completed(self) -> None:
        """Report batches that are already complete on disk as reused.

        This covers a replacement child that finds every artifact finished but
        no progress report (e.g. the previous child was replaced after the last
        rename).  Without it the page would keep showing the old child's last
        report as stale even though nothing is left to do.
        """
        for manifest in self.store.list_manifests():
            job_id = manifest["job_id"]
            if job_id in self.adopted:
                continue
            entries = manifest.get("files", [])
            if not entries or not all(
                gzip_looks_complete(self.store.artifact_path(manifest, entry["name"]))
                for entry in entries
            ):
                continue
            state = self.store.read_state(job_id) or {}
            if state.get("worker_pid") == os.getpid():
                self.adopted.add(job_id)
                continue
            names = [entry["name"] for entry in entries]
            prior_reported = [n for n in (state.get("reported_completed") or []) if n in names]
            known = set(prior_reported) | set(state.get("reused") or [])
            with self.lock:
                self.job_id = job_id
                self.completed = names
                # Keep earlier reports as history; everything else was already
                # on disk when this child started and is credited as reused.
                self.reported = prior_reported
                self.reused = [name for name in names if name not in known]
                self.error = None
                self.current_file = None
                self.status = "done"
            self._report()
            self.adopted.add(job_id)

    def run(self) -> None:
        while not self.stopping.is_set():
            try:
                self._adopt_completed()
            except OSError:
                pass
            manifest = None
            for candidate in self._pending():
                manifest = candidate
                break
            if manifest is None:
                self.stopping.wait(self.poll_interval)
                continue
            try:
                self._process_job(manifest)
            except Exception as exc:  # noqa: BLE001 - report, keep worker alive
                with self.lock:
                    self.status = "error"
                    self.error = str(exc)
                    self.current_file = None
                self._report()
                self.stopping.wait(self.poll_interval)


class Handler(BaseHTTPRequestHandler):
    server_version = "CompressionSample/1.0"
    protocol_version = "HTTP/1.0"

    def log_message(self, fmt: str, *args) -> None:
        if os.environ.get("SAMPLE_WORKER_LOG") == "1":
            sys.stderr.write("[worker] " + (fmt % args) + "\n")
            sys.stderr.flush()

    def _json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        path, _, query = self.path.partition("?")
        state: WorkerState = self.server.state  # type: ignore[attr-defined]
        runner: ArchiveRunner | None = getattr(self.server, "runner", None)

        if path == "/ping":
            # In unresponsive mode, park the request thread until an operator
            # recovers the sample.  The timeout is only a safety valve for
            # abandoned clients.
            if not state.responsive.is_set():
                state.responsive.wait(timeout=60)
            if runner is not None:
                # An archive thread parked for a simulated disconnection makes
                # the whole sample look hung to the supervisor as well.
                runner.responsive.wait(timeout=60)
            self._json(
                200,
                {
                    "ok": True,
                    "pid": os.getpid(),
                    "responsive": state.responsive.is_set(),
                    "ts": time.time(),
                },
            )
            return

        if path == "/admin/mode":
            value = "ok"
            for part in query.split("&"):
                key, _, val = part.partition("=")
                if key == "value":
                    value = val
            state.set_responsive(value != "hang")
            if runner is not None:
                if value == "hang":
                    runner.responsive.clear()
                else:
                    runner.responsive.set()
            self._json(
                200,
                {
                    "ok": True,
                    "pid": os.getpid(),
                    "mode": "responsive" if state.responsive.is_set() else "unresponsive",
                },
            )
            return

        if path == "/admin/state":
            with state.lock:
                compressions = list(state.compressions)
            payload = {
                "ok": True,
                "pid": os.getpid(),
                "mode": "responsive" if state.responsive.is_set() else "unresponsive",
                "started_at": state.started_at,
                "compressions": compressions,
                "threads": [t.name for t in threading.enumerate()],
            }
            if runner is not None:
                payload["archive"] = runner.snapshot()
            self._json(200, payload)
            return

        self._json(404, {"ok": False, "error": "not found"})


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--data-root", default="")
    parser.add_argument("--generation", type=int, default=1)
    parser.add_argument("--archive-throttle", type=float, default=0.0)
    args = parser.parse_args()

    _allow_ptrace()
    _exit_when_stdin_closes()

    state = WorkerState()
    for idx in range(len(state.compressions)):
        CompressionThread(idx, state).start()

    runner: ArchiveRunner | None = None
    if args.data_root:
        store = ArchiveStore(args.data_root)
        store.ensure_dirs()
        runner = ArchiveRunner(
            store,
            generation=args.generation,
            throttle=args.archive_throttle,
        )
        runner.start()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    server.daemon_threads = True
    server.state = state  # type: ignore[attr-defined]
    server.runner = runner  # type: ignore[attr-defined]
    print(f"WORKER_READY {args.port} pid={os.getpid()}", flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        state.stopping.set()
        if runner is not None:
            runner.stopping.set()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
