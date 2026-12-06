"""Flask web UI + JSON API for the Redis Cluster slot-migration demo."""

from __future__ import annotations

from flask import Flask, jsonify, render_template, request

from .config import load_config
from .demo import Demo


def create_app() -> Flask:
    app = Flask(__name__)
    config = load_config()
    demo = Demo(config)
    app.extensions["demo"] = demo

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/status")
    def api_status():
        return jsonify(demo.status())

    @app.get("/api/cluster")
    def api_cluster():
        """Raw per-node view: who each node thinks owns the slot, key counts."""
        return jsonify(demo.cluster_view())

    @app.post("/api/migrate-next")
    def api_migrate_next():
        return jsonify(demo.migrate_next_key())

    @app.post("/api/commit-slot")
    def api_commit_slot():
        return jsonify(demo.commit_slot())

    @app.post("/api/reset")
    def api_reset():
        return jsonify(demo.reset())

    @app.post("/api/read")
    def api_read():
        payload = request.get_json(silent=True) or {}
        raw_keys = payload.get("keys")
        if isinstance(raw_keys, str):
            keys = [k for k in raw_keys.replace(",", "\n").split("\n")]
        elif isinstance(raw_keys, list):
            keys = [str(k) for k in raw_keys]
        else:
            keys = []
        timeout_ms = payload.get("timeout_ms")
        try:
            timeout_value = int(timeout_ms) if timeout_ms is not None else None
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "timeout_ms must be an integer"}), 400
        result = demo.read_batch(keys, timeout_value)
        return jsonify(result), (200 if result.get("ok") else 400)

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True})

    return app


app = create_app()
