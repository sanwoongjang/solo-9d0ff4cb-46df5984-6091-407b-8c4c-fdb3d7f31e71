"""Shared model for preset log-archive jobs.

A *job* archives one preset batch of rotated log files: every input is gzipped
by the sample child process into the job's ``out/`` directory.  The on-disk
layout is the source of truth, which is what makes the job survive a child
replacement:

    <data_root>/inputs/<batch>/<name>          deterministic preset input
    <data_root>/jobs/<job_id>/manifest.json    immutable job description
    <data_root>/jobs/<job_id>/state.json       last progress report (atomic)
    <data_root>/jobs/<job_id>/out/<name>.gz    finished artifact (atomic)
    <data_root>/jobs/<job_id>/out/.<name>.part unfinished temporary

Only ``<name>.gz`` is downloadable.  A temporary file is never served, and a
finished artifact is reusable even when ``state.json`` does not mention it
(the process may have died between the atomic rename and the progress report).

The module is imported by both the Flask controller (read/plan side) and the
sample worker (write side); it deliberately knows nothing about Flask or HTTP.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import time
from datetime import datetime
from typing import Any, Iterable, Optional

# Preset batches stand in for a directory of rotated logs.  Byte contents are
# generated deterministically from the seed, so a job is reproducible and the
# archive digest can be verified by a test.
PRESET_BATCHES: list[dict[str, Any]] = [
    {
        "id": "preset-rotated-a",
        "label": "2026-11-28 轮转批次（4 份）",
        "version": 1,
        "day": 28,
        "seed": 20261128,
        "files": [
            {"name": "gateway-access.log.1", "target_bytes": 1_600_000},
            {"name": "gateway-error.log.1", "target_bytes": 420_000},
            {"name": "app-worker.log.1", "target_bytes": 1_100_000},
            {"name": "slow-query.log.1", "target_bytes": 780_000},
        ],
    },
    {
        "id": "preset-rotated-b",
        "label": "2026-11-27 轮转批次（3 份）",
        "version": 1,
        "day": 27,
        "seed": 20261127,
        "files": [
            {"name": "gateway-access.log.2", "target_bytes": 1_350_000},
            {"name": "app-worker.log.2", "target_bytes": 950_000},
            {"name": "slow-query.log.2", "target_bytes": 640_000},
        ],
    },
    {
        "id": "preset-rotated-c",
        "label": "2026-11-26 轮转批次（2 份）",
        "version": 1,
        "day": 26,
        "seed": 20261126,
        "files": [
            {"name": "gateway-access.log.3", "target_bytes": 620_000},
            {"name": "app-worker.log.3", "target_bytes": 380_000},
        ],
    },
]

HANG_KINDS = ("mid_compress", "after_complete")


class ArchiveError(RuntimeError):
    """A job/artifact operation was rejected."""


def _iso(ts: Optional[float]) -> Optional[str]:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts).astimezone().isoformat(timespec="milliseconds")


def _write_json_atomic(path: str, payload: dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def _read_json(path: str) -> Optional[dict[str, Any]]:
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def _sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def gzip_looks_complete(path: str) -> bool:
    """Cheap check that a *final* artifact looks like a closed gzip stream.

    The writer only ever renames a fully flushed gzip file into place, so the
    rename itself is the completeness guarantee.  This check additionally
    rejects empty/truncated files that could have been left by an older bug or
    by hand.  It intentionally does not decompress (reuse must stay cheap).
    """
    try:
        size = os.path.getsize(path)
        if size < 20:
            return False
        with open(path, "rb") as handle:
            if handle.read(2) != b"\x1f\x8b":
                return False
            handle.seek(-8, os.SEEK_END)
            return len(handle.read(8)) == 8
    except OSError:
        return False


def _line(rnd: random.Random, day: int, index: int) -> bytes:
    level = rnd.choice(["INFO", "INFO", "INFO", "WARN", "DEBUG", "INFO", "ERROR"])
    path = rnd.choice(
        [
            "/api/v1/orders",
            "/api/v1/payments",
            "/api/v1/catalog/search",
            "/api/v1/users/me",
            "/healthz",
        ]
    )
    latency = rnd.randint(2, 950) if level != "ERROR" else rnd.randint(900, 5000)
    status = 500 if level == "ERROR" else rnd.choice([200, 200, 200, 201, 204, 304])
    request_id = f"{rnd.getrandbits(64):016x}"
    second = index % 60
    minute = (index // 60) % 60
    hour = (index // 3600) % 24
    text = (
        f"2026-11-{day:02d}T{hour:02d}:{minute:02d}:{second:02d}.{index % 1000:03d}Z "
        f"{level} request_id={request_id} path={path} status={status} "
        f"latency_ms={latency} upstream=orders-api shard={index % 16}\n"
    )
    return text.encode("utf-8")


def generate_preset_file(path: str, *, day: int, seed: int, target_bytes: int) -> None:
    """Create a deterministic rotated-log file if it is missing or short."""
    try:
        if os.path.getsize(path) >= target_bytes:
            return
    except OSError:
        pass
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    rnd = random.Random(seed)
    written = 0
    index = 0
    with open(tmp, "wb") as handle:
        while written < target_bytes:
            line = _line(rnd, day, index)
            handle.write(line)
            written += len(line)
            index += 1
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


class ArchiveStore:
    """Disk layout for preset archive jobs.

    ``specs`` is injectable so unit tests can use tiny batches without changing
    the production preset list.
    """

    def __init__(self, data_root: str, specs: Optional[Iterable[dict[str, Any]]] = None) -> None:
        self.data_root = os.path.abspath(data_root)
        self.jobs_root = os.path.join(self.data_root, "jobs")
        self.inputs_root = os.path.join(self.data_root, "inputs")
        self.hang_path = os.path.join(self.jobs_root, ".hang.json")
        self.specs = [dict(spec) for spec in (PRESET_BATCHES if specs is None else specs)]

    # ------------------------------------------------------------------ paths
    def ensure_dirs(self) -> None:
        os.makedirs(self.jobs_root, exist_ok=True)
        os.makedirs(self.inputs_root, exist_ok=True)

    def job_id_for(self, spec: dict[str, Any]) -> str:
        return f"{spec['id']}-v{spec.get('version', 1)}"

    def job_dir(self, job_id: str) -> str:
        # Job ids only come from our specs / listed manifests; still keep the
        # path pinned below jobs_root.
        candidate = os.path.abspath(os.path.join(self.jobs_root, job_id))
        if os.path.dirname(candidate) != os.path.abspath(self.jobs_root):
            raise ArchiveError("非法单据号")
        return candidate

    def manifest_path(self, job_id: str) -> str:
        return os.path.join(self.job_dir(job_id), "manifest.json")

    def state_path(self, job_id: str) -> str:
        return os.path.join(self.job_dir(job_id), "state.json")

    def out_dir(self, job_id: str) -> str:
        return os.path.join(self.job_dir(job_id), "out")

    def input_path(self, manifest: dict[str, Any], name: str) -> str:
        entry = self._entry(manifest, name)
        return os.path.join(self.data_root, entry["input"])

    def artifact_path(self, manifest: dict[str, Any], name: str) -> str:
        return os.path.join(self.out_dir(manifest["job_id"]), name + ".gz")

    def part_path(self, manifest: dict[str, Any], name: str) -> str:
        return os.path.join(self.out_dir(manifest["job_id"]), "." + name + ".part")

    @staticmethod
    def _entry(manifest: dict[str, Any], name: str) -> dict[str, Any]:
        for entry in manifest.get("files", []):
            if entry.get("name") == name:
                return entry
        raise ArchiveError(f"文件不在本批: {name}")

    # ------------------------------------------------------------------ batches
    def list_batches(self) -> list[dict[str, Any]]:
        result = []
        for spec in self.specs:
            result.append(
                {
                    "id": spec["id"],
                    "job_id": self.job_id_for(spec),
                    "label": spec.get("label") or spec["id"],
                    "version": spec.get("version", 1),
                    "file_count": len(spec.get("files", [])),
                    "total_bytes": sum(int(f.get("target_bytes", 0)) for f in spec.get("files", [])),
                }
            )
        return result

    def _spec(self, batch_id: str) -> dict[str, Any]:
        for spec in self.specs:
            if spec.get("id") == batch_id or self.job_id_for(spec) == batch_id:
                return spec
        raise ArchiveError(f"未知预置批次: {batch_id}")

    # ------------------------------------------------------------------ create
    def ensure_job(self, batch_id: str) -> dict[str, Any]:
        """Create the job for a preset batch, or return the existing one.

        Repeated submission of the same batch is therefore the same job: the
        manifest is never rewritten and no duplicate output directory appears.
        """
        spec = self._spec(batch_id)
        job_id = self.job_id_for(spec)
        self.ensure_dirs()
        job_dir = self.job_dir(job_id)
        os.makedirs(self.out_dir(job_id), exist_ok=True)

        day = int(spec.get("day", 1))
        inputs_dir = os.path.join(self.inputs_root, job_id)
        files: list[dict[str, Any]] = []
        for entry in spec.get("files", []):
            name = str(entry["name"])
            input_path = os.path.join(inputs_dir, name)
            generate_preset_file(
                input_path,
                day=day,
                seed=int(spec.get("seed", 1)),
                target_bytes=int(entry.get("target_bytes", 0)),
            )
            files.append(
                {
                    "name": name,
                    "input": os.path.relpath(input_path, self.data_root),
                    "size": os.path.getsize(input_path),
                    "sha256": _sha256(input_path),
                }
            )

        manifest_path = self.manifest_path(job_id)
        existing = _read_json(manifest_path)
        if existing is not None:
            return existing
        manifest = {
            "job_id": job_id,
            "batch_id": spec["id"],
            "label": spec.get("label") or spec["id"],
            "version": spec.get("version", 1),
            "created_at": time.time(),
            "created_at_iso": _iso(time.time()),
            "files": files,
        }
        _write_json_atomic(manifest_path, manifest)
        return manifest

    def load_manifest(self, job_id: str) -> dict[str, Any]:
        manifest = _read_json(self.manifest_path(job_id))
        if manifest is None:
            raise ArchiveError(f"单据不存在: {job_id}")
        return manifest

    def list_manifests(self) -> list[dict[str, Any]]:
        try:
            names = os.listdir(self.jobs_root)
        except OSError:
            return []
        manifests = []
        for name in names:
            if name.startswith("."):
                continue
            manifest = _read_json(self.manifest_path(name))
            if manifest is not None:
                manifests.append(manifest)
        manifests.sort(key=lambda item: item.get("created_at", 0), reverse=True)
        return manifests

    def read_state(self, job_id: str) -> Optional[dict[str, Any]]:
        return _read_json(self.state_path(job_id))

    def write_state(self, job_id: str, payload: dict[str, Any]) -> None:
        """Persist the worker's progress report (single writer: the worker)."""
        data = dict(payload)
        data.setdefault("updated_at", time.time())
        _write_json_atomic(self.state_path(job_id), data)

    # ------------------------------------------------------------------ hang
    def set_hang(self, kind: Optional[str]) -> Optional[dict[str, Any]]:
        """Arm (or clear) a simulated disconnection for an archive point.

        The file is on disk, so it survives a worker replacement: whichever
        child reaches the matching archive point first consumes it.
        """
        if kind in (None, "", "off"):
            try:
                os.unlink(self.hang_path)
            except FileNotFoundError:
                pass
            return None
        if kind not in HANG_KINDS:
            raise ArchiveError(f"失联模拟点只能是 {', '.join(HANG_KINDS)} 或 off")
        self.ensure_dirs()
        payload = {"at": kind, "armed_at": time.time(), "armed_at_iso": _iso(time.time())}
        _write_json_atomic(self.hang_path, payload)
        return payload

    def get_hang(self) -> Optional[dict[str, Any]]:
        return _read_json(self.hang_path)

    def take_hang(self, kind: str) -> bool:
        """Consume an armed hang if it matches *kind*.  Worker side only."""
        payload = self.get_hang()
        if not payload or payload.get("at") != kind:
            return False
        try:
            os.unlink(self.hang_path)
        except FileNotFoundError:
            pass
        return True

    # ------------------------------------------------------------------ views
    def artifact_for_download(self, job_id: str, name: str) -> tuple[str, str]:
        manifest = self.load_manifest(job_id)
        self._entry(manifest, name)  # exact-name allowlist, rejects traversal
        path = self.artifact_path(manifest, name)
        if not gzip_looks_complete(path):
            raise ArchiveError("成品尚未完整落盘，暂不可下载")
        return path, os.path.basename(path)

    def view(
        self,
        manifest: dict[str, Any],
        *,
        current_pid: Optional[int] = None,
        current_generation: Optional[int] = None,
        worker_alive: Optional[bool] = None,
    ) -> dict[str, Any]:
        job_id = manifest["job_id"]
        state = self.read_state(job_id) or {}
        # A report only counts for the process that wrote it.  The PID check
        # protects against PID reuse, the generation check against an identical
        # PID being reused by the controller, and worker_alive closes the small
        # window where the report was written just before the child died.
        live = (
            state.get("worker_pid") is not None
            and current_pid is not None
            and int(state.get("worker_pid")) == int(current_pid)
            and int(state.get("generation", -1))
            == int(current_generation if current_generation is not None else -1)
            and worker_alive is not False
        )
        reported = set(state.get("reported_completed") or [])
        reused = set(state.get("reused") or [])
        current = state.get("current") if live else None
        state_status = state.get("status") if live else None
        hung_at = state.get("hung_at") if live and state_status == "hung" else None

        files: list[dict[str, Any]] = []
        completed = 0
        reported_count = 0
        artifact_bytes = 0
        for entry in manifest.get("files", []):
            name = entry["name"]
            artifact = self.artifact_path(manifest, name)
            part = self.part_path(manifest, name)
            ready = gzip_looks_complete(artifact)
            part_size = 0
            try:
                part_size = os.path.getsize(part)
            except OSError:
                pass
            size = 0
            if ready:
                completed += 1
                try:
                    size = os.path.getsize(artifact)
                except OSError:
                    size = 0
                artifact_bytes += size
            was_reported = name in reported
            if was_reported:
                reported_count += 1
            if ready and was_reported:
                file_state = "reported"
            elif ready:
                file_state = "landed"
            elif current == name and state_status == "hung":
                file_state = "hung"
            elif current == name and state_status == "running":
                file_state = "compressing"
            elif part_size > 0:
                file_state = "partial"
            else:
                file_state = "pending"
            files.append(
                {
                    "name": name,
                    "input_size": entry.get("size"),
                    "input_sha256": entry.get("sha256"),
                    "artifact_size": size,
                    "download_ready": ready,
                    "reported_complete": was_reported,
                    "reused": name in reused,
                    "temporary_bytes": part_size,
                    "current_bytes": (
                        int(state.get("current_bytes") or 0) if current == name else None
                    ),
                    "state": file_state,
                }
            )

        total = len(files)
        if completed == total and total > 0:
            status = "done"
        elif state_status == "hung" and live:
            status = "hung"
        elif state_status == "running" and live:
            status = "running"
        elif state_status == "error" and live:
            status = "error"
        elif state:
            status = "interrupted"
        else:
            status = "pending"

        if hung_at == "mid_compress":
            note = "压缩子进程在压缩中途失联；探测超时后按原有流程重启，重启后补做未完成的文件。"
        elif hung_at == "after_complete":
            note = "成品已完整落盘但尚未回报进度；成品现在就可下载，换子进程后会直接复用，不再压缩。"
        elif status == "done":
            note = "本批成品全部完整落盘。"
        elif status == "running":
            note = "压缩子进程正在处理本批。成品一落盘即可下载，不等待进度回报。"
        elif status == "interrupted":
            note = "上次执行进程已不在；已落盘的成品会被复用，缺失的成品由新进程补做。"
        elif status == "error":
            note = f"压缩出错：{state.get('error') or '未知错误'}"
        elif status == "pending":
            note = "单据已建立，等待样例进程领取。"
        else:
            note = ""

        return {
            "job_id": job_id,
            "batch_id": manifest.get("batch_id"),
            "label": manifest.get("label"),
            "version": manifest.get("version"),
            "created_at": manifest.get("created_at"),
            "created_at_iso": manifest.get("created_at_iso"),
            "status": status,
            "note": note,
            "hung_at": hung_at,
            "completed_count": completed,
            "reported_count": reported_count,
            "reused_count": len(reused),
            "total": total,
            "input_bytes": sum(int(f.get("input_size") or 0) for f in files),
            "artifact_bytes": artifact_bytes,
            "current_file": current,
            "current_bytes": int(state.get("current_bytes") or 0) if current else None,
            "current_size": state.get("current_size") if current else None,
            "updated_at": state.get("updated_at"),
            "updated_at_iso": _iso(state.get("updated_at")),
            "worker_pid": state.get("worker_pid"),
            "worker_generation": state.get("generation"),
            "report_live": live,
            "report_stale": bool(state) and not live,
            "files": files,
        }

    def overview(
        self,
        *,
        current_pid: Optional[int] = None,
        current_generation: Optional[int] = None,
        worker_alive: Optional[bool] = None,
        worker_phase: Optional[str] = None,
    ) -> dict[str, Any]:
        return {
            "batches": self.list_batches(),
            "hang": self.get_hang(),
            "worker": {
                "pid": current_pid,
                "generation": current_generation,
                "alive": worker_alive,
                "phase": worker_phase,
            },
            "jobs": [
                self.view(
                    manifest,
                    current_pid=current_pid,
                    current_generation=current_generation,
                    worker_alive=worker_alive,
                )
                for manifest in self.list_manifests()
            ],
        }
