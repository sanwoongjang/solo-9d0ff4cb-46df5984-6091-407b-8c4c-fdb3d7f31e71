"""Flask ops page for the log-compression sample.

Run locally:   python app.py
In container:  gunicorn --workers 1 --threads 8 app:app
"""

from __future__ import annotations

import atexit
import os

from flask import Flask, jsonify, render_template, request, send_file

from ops_controller import Config, OpsController, OpsError

APP_DIR = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__)

config = Config.from_env(os.environ.get("WORKER_SCRIPT", os.path.join(APP_DIR, "sample_worker.py")))
if not config.data_root:
    # Local runs keep archives next to the code; the container sets
    # ARCHIVE_DATA_ROOT=/data (a Compose volume).
    config.data_root = os.path.join(APP_DIR, "data")
controller = OpsController(config)


@app.before_request
def _start_controller() -> None:
    # Starting lazily keeps `flask run` / gunicorn imports side-effect free.
    if app.config.get("START_OPS", True):
        controller.start()


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/status")
def api_status():
    # Keep the JSON compact: thread stacks can be long and the page polls 1/s.
    response = jsonify(controller.status())
    response.headers["Cache-Control"] = "no-store"
    return response


@app.post("/api/sample/mode")
def api_sample_mode():
    payload = request.get_json(silent=True) or {}
    try:
        result = controller.set_sample_mode(str(payload.get("mode", "")))
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    return jsonify({"ok": True, "sample": result})


@app.post("/api/report-delay")
def api_report_delay():
    payload = request.get_json(silent=True) or {}
    try:
        seconds = float(payload.get("seconds", 0))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "seconds 必须是数字"}), 400
    try:
        value = controller.set_report_delay(seconds)
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    return jsonify({"ok": True, "report_delay": value})


@app.get("/healthz")
def healthz():
    return jsonify({"ok": True})


# --------------------------------------------------------------------- archive
@app.get("/api/archive")
def api_archive():
    try:
        payload = controller.archive_overview()
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 503
    response = jsonify(payload)
    response.headers["Cache-Control"] = "no-store"
    return response


@app.post("/api/archive/jobs")
def api_archive_create():
    payload = request.get_json(silent=True) or {}
    batch_id = str(payload.get("batch_id") or "")
    try:
        job = controller.archive_create(batch_id)
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 409
    # Idempotent: repeated submission of the same preset batch is the same job.
    return jsonify({"ok": True, "job": job})


@app.post("/api/archive/hang")
def api_archive_hang():
    payload = request.get_json(silent=True) or {}
    kind = str(payload.get("at") or "off")
    try:
        armed = controller.archive_hang(kind)
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400
    return jsonify({"ok": True, "hang": armed})


@app.post("/api/archive/jobs/<job_id>/reset")
def api_archive_reset(job_id: str):
    try:
        controller.archive_reset(job_id)
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 404
    return jsonify({"ok": True})


@app.get("/api/archive/jobs/<job_id>/files/<name>")
def api_archive_download(job_id: str, name: str):
    try:
        path, download_name = controller.archive_artifact(job_id, name)
    except OpsError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 404
    # Only complete artifacts exist under this name; .part files are never
    # reachable because the name is looked up in the manifest.
    return send_file(path, as_attachment=True, download_name=download_name, mimetype="application/gzip")


def _stop_controller() -> None:
    # The sample also exits on stdin EOF when this process dies, but a clean
    # shutdown should terminate it promptly.  atexit (not a SIGTERM handler)
    # keeps gunicorn's own graceful-shutdown handling intact.
    controller.stop()


atexit.register(_stop_controller)


if __name__ == "__main__":
    # The Flask reloader would fork a second controller and a second worker;
    # keep it off for this ops page.
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), debug=False)
