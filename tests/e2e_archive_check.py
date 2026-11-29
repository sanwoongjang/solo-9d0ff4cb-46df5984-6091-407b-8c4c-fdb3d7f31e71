"""End-to-end checks for preset archive jobs against a running ops page.

Start the app the same way as ``tests/e2e_check.py`` plus an archive data root:

    PY=/tmp/gsb-venv/bin/python
    PORT=8201 WORKER_PORT=18201 ARCHIVE_DATA_ROOT=/tmp/archive \
    ARCHIVE_THROTTLE_MS=120 COLLECTION_TIMEOUT_MS=3000 PROBE_TIMEOUT_MS=600 \
    PROBE_INTERVAL_MS=700 INCIDENT_PROBE_INTERVAL_MS=200 RESTART_COOLDOWN_MS=300 \
    PY_SPY_BIN=$PY_PATH/py-spy DUMP_CMD="$PY -I tests/slow_dump.py ..." $PY app.py

    $PY -I tests/e2e_archive_check.py --base http://127.0.0.1:8201 \
        --data-root /tmp/archive

The script only uses the page's HTTP API; it never touches the controller in
process.  Each scenario prints PASS/FAIL.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

BATCH = "preset-rotated-c"


class Client:
    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")
        self.failures: list[str] = []

    def _request(self, method: str, path: str, body: dict | None = None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(
            self.base + path,
            data=data,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()

    def json(self, method: str, path: str, body: dict | None = None) -> dict:
        code, raw = self._request(method, path, body)
        payload = json.loads(raw.decode() or "{}")
        payload["_status"] = code
        return payload

    def status(self) -> dict:
        return self.json("GET", "/api/status")

    def archive(self) -> dict:
        return self.json("GET", "/api/archive")

    def create(self, batch: str = BATCH) -> dict:
        return self.json("POST", "/api/archive/jobs", {"batch_id": batch})

    def hang(self, at: str) -> dict:
        return self.json("POST", "/api/archive/hang", {"at": at})

    def reset(self, job_id: str) -> dict:
        return self.json("POST", f"/api/archive/jobs/{job_id}/reset")

    def download(self, job_id: str, name: str) -> tuple[int, bytes, dict]:
        req = urllib.request.Request(self.base + f"/api/archive/jobs/{job_id}/files/{name}")
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return resp.status, resp.read(), dict(resp.headers)
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read(), dict(exc.headers)

    def job(self, job_id: str) -> dict | None:
        for job in self.archive()["jobs"]:
            if job["job_id"] == job_id:
                return job
        return None

    def wait_for(self, predicate, timeout: float, interval: float = 0.1):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(interval)
        return None

    def check(self, name: str, condition: bool, detail: str = "") -> None:
        print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
        if not condition:
            self.failures.append(name)

    def wait_worker(self, exclude_pid: int, timeout: float = 15.0) -> dict:
        def probe():
            worker = self.status().get("worker")
            if worker and worker["alive"] and worker["pid"] != exclude_pid:
                return worker
            return None

        worker = self.wait_for(probe, timeout)
        if not worker:
            raise TimeoutError("worker was not replaced in time")
        return worker


def fresh_job(client: Client) -> tuple[dict, int]:
    """Create (or reset) the job, then wait for a live worker.

    The controller starts lazily on the first request and spawns the sample in
    the background, so the very first status poll after startup can legitimately
    show no worker yet.
    """
    worker = client.wait_for(
        lambda: (lambda w: w if w and w["alive"] else None)(client.status().get("worker")),
        timeout=15,
    )
    if not worker:
        raise RuntimeError("worker did not become ready")
    created = client.create()
    job_id = created["job"]["job_id"]
    # Clear any previous run so the scenario starts from an empty out/.
    client.reset(job_id)
    return created["job"], worker["pid"]


def scenario_create_is_idempotent(client: Client, data_root: str) -> None:
    print("\n== 归档 A：预置批次建单，重复提交仍是同一单 ==")
    # The first request starts the supervisor lazily; wait for it before the
    # health check so a "starting" phase is not counted as a regression.
    client.wait_for(lambda: (client.status().get("worker") or {}).get("alive"), timeout=15)
    first = client.create()
    second = client.create()
    client.check("建单成功", first.get("ok") is True and second.get("ok") is True)
    client.check(
        "重复提交返回同一单据号",
        first["job"]["job_id"] == second["job"]["job_id"],
        first["job"]["job_id"],
    )
    status = client.status()
    client.check("归档不影响健康进程", status["phase"] in {"healthy", "monitoring"}, status["phase"])
    view = client.job(first["job"]["job_id"])
    client.check("单据出现在归档列表中", view is not None)
    client.check("单据包含预置文件清单", len(view["files"]) == 2,
                 ", ".join(f["name"] for f in view["files"]))


def scenario_full_archive(client: Client, data_root: str) -> None:
    print("\n== 归档 B：完整压缩落盘，成品可下载、内容可解压 ==")
    _, pid = fresh_job(client)
    job_id = client.create()["job"]["job_id"]
    view = client.wait_for(
        lambda: (lambda v: v if v and v["status"] == "done" else None)(client.job(job_id)),
        timeout=30,
    )
    client.check("全部成品完成", bool(view), view["status"] if view else "超时")
    if not view:
        return
    inputs = os.path.join(data_root, "inputs", job_id)
    for entry in view["files"]:
        code, body, headers = client.download(job_id, entry["name"])
        ok = code == 200 and len(body) > 0
        client.check(f"{entry['name']} 可下载", ok, f"HTTP {code} / {len(body)} B")
        if not ok:
            continue
        try:
            decoded = gzip.decompress(body)
            digest = hashlib.sha256(decoded).hexdigest()
            with open(os.path.join(inputs, entry["name"]), "rb") as handle:
                source = handle.read()
            client.check(
                f"{entry['name']} 内容与输入一致",
                decoded == source and digest == entry["input_sha256"],
            )
        except Exception as exc:  # noqa: BLE001 - surface as a failed check
            client.check(f"{entry['name']} 可解压为 gzip", False, repr(exc))
    client.check("进度报告来自当前子进程", view["report_live"] is True and view["worker_pid"] == pid,
                 f"PID {view['worker_pid']}")


def scenario_mid_compress_hang(client: Client, data_root: str) -> None:
    print("\n== 归档 C：压缩中途失联 → 原有探测超时自动重启 → 补做 ==")
    created, pid = fresh_job(client)
    job_id = created["job_id"]
    client.hang("mid_compress")
    # reset triggers the worker to pick the job up again
    client.reset(job_id)
    hung = client.wait_for(
        lambda: (lambda v: v if v and v["status"] == "hung" and v["hung_at"] == "mid_compress" else None)(client.job(job_id)),
        timeout=15,
    )
    client.check("页面显示压缩中途失联", bool(hung), hung["status"] if hung else "超时")
    if hung:
        client.check("失联时未完成文件不可下载",
                     all(not f["download_ready"] for f in hung["files"]))
        client.check("已留下不可下载的半成品 .part",
                     any(f["temporary_bytes"] > 0 for f in hung["files"]),
                     str([f["temporary_bytes"] for f in hung["files"]]))
        client.check("失联阶段的进度来自原 PID", hung["worker_pid"] == pid)
    worker = client.wait_worker(exclude_pid=pid)
    client.check("原有流程自动重启（PID 变化、代数递增）",
                 worker["generation"] > (hung["worker_generation"] if hung else 0),
                 f"{pid} → {worker['pid']}")
    done = client.wait_for(
        lambda: (lambda v: v if v and v["status"] == "done" else None)(client.job(job_id)),
        timeout=30,
    )
    client.check("重启后补做完成", bool(done), done["status"] if done else "超时")
    if done:
        client.check("成品全部可下载",
                     all(f["download_ready"] for f in done["files"]))
        client.check("进度报告来自新子进程",
                     done["worker_pid"] == worker["pid"] and done["report_live"])


def scenario_after_complete_hang(client: Client, data_root: str) -> None:
    print("\n== 归档 D：成品落盘后尚未回报时失联 → 成品可下载、复用它 ==")
    created, pid = fresh_job(client)
    job_id = created["job_id"]
    client.hang("after_complete")
    client.reset(job_id)
    hung = client.wait_for(
        lambda: (lambda v: v if v and v["status"] == "hung" and v["hung_at"] == "after_complete" else None)(client.job(job_id)),
        timeout=15,
    )
    client.check("页面显示落盘后未回报时失联", bool(hung), hung["status"] if hung else "超时")
    if not hung:
        return
    landed = [f for f in hung["files"] if f["download_ready"]]
    client.check("落盘成品现在就可下载", len(landed) >= 1,
                 ", ".join(f["name"] for f in landed))
    client.check("该成品尚未被回报为完成",
                 all(not f["reported_complete"] for f in landed))
    if landed:
        code, body, _ = client.download(job_id, landed[0]["name"])
        client.check("失联期间下载成功", code == 200 and len(body) > 0, f"HTTP {code}")
    worker = client.wait_worker(exclude_pid=pid)
    client.check("原有流程自动重启", worker["pid"] != pid, f"{pid} → {worker['pid']}")
    done = client.wait_for(
        lambda: (lambda v: v if v and v["status"] == "done" and v["worker_pid"] == worker["pid"] else None)(client.job(job_id)),
        timeout=30,
    )
    client.check("重启后这批单据完成", bool(done), done["status"] if done else "超时")
    if done:
        client.check("已落盘成品被直接复用（未重压）",
                     done["reused_count"] >= 1, f"复用 {done['reused_count']} 份")
        client.check("未完成的文件由新进程补做并回报",
                     done["reported_count"] >= 1, f"回报 {done['reported_count']} 份")
        client.check("进度报告来自新子进程",
                     done["worker_pid"] == worker["pid"] and done["report_live"])


def scenario_download_guards(client: Client, data_root: str) -> None:
    print("\n== 归档 E：下载只允许清单内的完整成品 ==")
    job_id = client.create()["job"]["job_id"]
    code, _, _ = client.download(job_id, "not-in-manifest")
    client.check("清单外文件名被拒绝", code == 404, f"HTTP {code}")
    code, _, _ = client.download(job_id, "..%2Fmanifest.json")
    client.check("路径穿越被拒绝", code == 404, f"HTTP {code}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8201")
    parser.add_argument("--data-root", default="/tmp/archive")
    parser.add_argument("--only", default="")
    args = parser.parse_args()
    client = Client(args.base)
    scenarios = {
        "A": scenario_create_is_idempotent,
        "B": scenario_full_archive,
        "C": scenario_mid_compress_hang,
        "D": scenario_after_complete_hang,
        "E": scenario_download_guards,
    }
    try:
        for key in args.only or "ABCDE":
            scenarios[key](client, args.data_root)
    finally:
        try:
            client.hang("off")
        except Exception:
            pass
    print()
    if client.failures:
        print(f"FAILED: {len(client.failures)} check(s): {client.failures}")
        return 1
    print("全部检查通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
