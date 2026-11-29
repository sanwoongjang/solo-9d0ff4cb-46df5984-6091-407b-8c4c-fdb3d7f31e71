"""Unit checks for preset archive jobs (no live worker needed).

Run with:  python -I -m unittest discover -s tests -v
"""

from __future__ import annotations

import gzip
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import archive_jobs as jobs  # noqa: E402


def tiny_specs() -> list[dict]:
    return [
        {
            "id": "tiny-batch",
            "label": "测试批次",
            "version": 1,
            "day": 28,
            "seed": 7,
            "files": [
                {"name": "a.log.1", "target_bytes": 40_000},
                {"name": "b.log.1", "target_bytes": 25_000},
            ],
        }
    ]


class ArchiveStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = jobs.ArchiveStore(self.tmp.name, specs=tiny_specs())

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _manifest(self) -> dict:
        return self.store.ensure_job("tiny-batch")

    def _write_artifact(self, manifest: dict, name: str, payload: bytes = b"hello") -> str:
        path = self.store.artifact_path(manifest, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # A real closed gzip stream, written like the worker writes it.
        with open(path, "wb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as gz:
                gz.write(payload)
        return path

    # ------------------------------------------------------------- job identity
    def test_repeated_submission_is_the_same_job(self) -> None:
        first = self._manifest()
        second = self.store.ensure_job("tiny-batch")
        third = self.store.ensure_job("tiny-batch-v1")  # job id accepted too
        self.assertEqual(first["job_id"], second["job_id"])
        self.assertEqual(first["created_at"], second["created_at"])
        self.assertEqual(first["created_at"], third["created_at"])
        self.assertEqual(len(self.store.list_manifests()), 1)
        # Manifest is not rewritten on repeat (input hashes stay stable).
        self.assertEqual(
            [f["sha256"] for f in first["files"]],
            [f["sha256"] for f in second["files"]],
        )

    def test_unknown_batch_is_rejected(self) -> None:
        with self.assertRaises(jobs.ArchiveError):
            self.store.ensure_job("nope")

    def test_job_id_cannot_escape_jobs_root(self) -> None:
        with self.assertRaises(jobs.ArchiveError):
            self.store.job_dir("../escape")

    # ------------------------------------------------------------- downloading
    def test_only_complete_artifact_is_downloadable(self) -> None:
        manifest = self._manifest()
        name = "a.log.1"
        part = self.store.part_path(manifest, name)
        os.makedirs(os.path.dirname(part), exist_ok=True)
        with open(part, "wb") as handle:
            handle.write(b"half-written gzip payload")
        with self.assertRaises(jobs.ArchiveError):
            self.store.artifact_for_download(manifest["job_id"], name)
        view = self.store.view(manifest)
        self.assertFalse(view["files"][0]["download_ready"])
        self.assertEqual(view["files"][0]["state"], "partial")
        self.assertGreater(view["files"][0]["temporary_bytes"], 0)

        path = self._write_artifact(manifest, name, b"complete")
        got, download_name = self.store.artifact_for_download(manifest["job_id"], name)
        self.assertEqual(got, path)
        self.assertEqual(download_name, "a.log.1.gz")
        with gzip.open(path, "rb") as handle:
            self.assertEqual(handle.read(), b"complete")

    def test_download_rejects_names_outside_manifest(self) -> None:
        manifest = self._manifest()
        for name in ("../manifest.json", "other.log", ".a.log.1.part", ""):
            with self.assertRaises(jobs.ArchiveError):
                self.store.artifact_for_download(manifest["job_id"], name)

    def test_truncated_or_garbage_artifact_is_not_ready(self) -> None:
        manifest = self._manifest()
        path = self._write_artifact(manifest, "a.log.1")
        with open(path, "r+b") as handle:  # corrupt the magic
            handle.write(b"\x00\x00")
        self.assertFalse(jobs.gzip_looks_complete(path))

    # ------------------------------------------------------------- views
    def test_finished_artifact_is_ready_before_progress_report(self) -> None:
        manifest = self._manifest()
        self._write_artifact(manifest, "a.log.1", b"done")
        # No state.json at all: the worker may have died after the rename.
        view = self.store.view(manifest)
        files = {f["name"]: f for f in view["files"]}
        self.assertTrue(files["a.log.1"]["download_ready"])
        self.assertEqual(files["a.log.1"]["state"], "landed")
        self.assertFalse(files["a.log.1"]["reported_complete"])
        self.assertEqual(files["b.log.1"]["state"], "pending")

    def test_report_only_counts_for_the_process_that_wrote_it(self) -> None:
        manifest = self._manifest()
        self._write_artifact(manifest, "a.log.1")
        self.store.write_state(
            manifest["job_id"],
            {
                "worker_pid": 111,
                "generation": 2,
                "status": "running",
                "current": "b.log.1",
                "current_bytes": 10,
                "current_size": 100,
                "completed": ["a.log.1"],
                "reported_completed": ["a.log.1"],
                "reused": [],
            },
        )
        live = self.store.view(manifest, current_pid=111, current_generation=2, worker_alive=True)
        self.assertEqual(live["status"], "running")
        self.assertEqual(live["current_file"], "b.log.1")

        stale = self.store.view(manifest, current_pid=222, current_generation=3, worker_alive=True)
        self.assertTrue(stale["report_stale"])
        self.assertIsNone(stale["current_file"])
        # Progress is never lost: the landed file is still counted.
        self.assertEqual(stale["completed_count"], 1)
        self.assertEqual(stale["reused_count"], 0)
        self.assertEqual(stale["status"], "interrupted")

    def test_reused_artifact_counts_even_without_being_reported(self) -> None:
        manifest = self._manifest()
        self._write_artifact(manifest, "a.log.1", b"done")
        self._write_artifact(manifest, "b.log.1", b"done")
        self.store.write_state(
            manifest["job_id"],
            {
                "worker_pid": 5,
                "generation": 1,
                "status": "done",
                "completed": [],
                "reported_completed": [],
                "reused": ["a.log.1"],
            },
        )
        view = self.store.view(manifest, current_pid=5, current_generation=1)
        self.assertEqual(view["status"], "done")
        self.assertEqual(view["completed_count"], 2)
        self.assertEqual(view["reused_count"], 1)
        self.assertEqual(view["reported_count"], 0)

    def test_unknown_job_has_no_state(self) -> None:
        with self.assertRaises(jobs.ArchiveError):
            self.store.load_manifest("missing")

    # ------------------------------------------------------------- hang arming
    def test_hang_is_single_use_and_persistent(self) -> None:
        self.assertIsNone(self.store.get_hang())
        armed = self.store.set_hang("mid_compress")
        self.assertEqual(armed["at"], "mid_compress")
        # Persisted on disk (survives a replacement child).
        self.assertEqual(jobs.ArchiveStore(self.tmp.name, specs=tiny_specs()).get_hang()["at"], "mid_compress")
        self.assertFalse(self.store.take_hang("after_complete"))
        self.assertTrue(self.store.take_hang("mid_compress"))
        self.assertIsNone(self.store.get_hang())
        self.assertFalse(self.store.take_hang("mid_compress"))

    def test_hang_kind_is_validated(self) -> None:
        with self.assertRaises(jobs.ArchiveError):
            self.store.set_hang("whenever")

    def test_ensure_job_is_idempotent_under_repeat(self) -> None:
        manifest = self._manifest()
        for _ in range(3):
            again = self.store.ensure_job("tiny-batch")
        self.assertEqual(manifest, again)


if __name__ == "__main__":
    unittest.main()
