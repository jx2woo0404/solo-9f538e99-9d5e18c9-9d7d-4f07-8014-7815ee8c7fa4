"""Flask web UI + JSON API for the Redis Cluster slot-migration demo."""

from __future__ import annotations

from flask import Flask, jsonify, render_template, request

from .config import load_config
from .demo import Demo
from .drill import DrillConfig, EvictionDrill, catalog_payload


def create_app() -> Flask:
    app = Flask(__name__)
    config = load_config()
    demo = Demo(config)
    app.extensions["demo"] = demo
    eviction = EvictionDrill(DrillConfig.from_env())
    app.extensions["eviction"] = eviction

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

    # -- Session-store eviction-policy drill (isolated standalone Redis) ------
    @app.get("/eviction")
    def eviction_page():
        """The drill lives on the original drill page ("/"); this is a
        convenient alias for operators who bookmarked the feature."""
        return render_template("index.html")

    @app.get("/api/eviction/catalog")
    def api_eviction_catalog():
        return jsonify(catalog_payload())

    @app.get("/api/eviction/health")
    def api_eviction_health():
        return jsonify(eviction.health())

    @app.get("/api/eviction/recommend")
    def api_eviction_recommend():
        return jsonify(eviction.recommend())

    @app.post("/api/eviction/run")
    def api_eviction_run():
        payload = request.get_json(silent=True) or {}
        try:
            cap_bytes = _parse_cap_bytes(payload)
            hot_key = str(payload.get("hot_key") or "sess:003")
            delay_ms = payload.get("step_delay_ms")
            delay_ms = int(delay_ms) if delay_ms is not None else None
            job = eviction.start(cap_bytes=cap_bytes, hot_key=hot_key,
                                 step_delay_ms=delay_ms)
        except (TypeError, ValueError) as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400
        return jsonify({"ok": True, "job_id": job.id}), 202

    @app.get("/api/eviction/jobs/<job_id>")
    def api_eviction_job(job_id: str):
        job = eviction.get_job(job_id)
        if job is None:
            return jsonify({"ok": False, "error": "job not found"}), 404
        return jsonify(job.snapshot())

    @app.get("/api/eviction/jobs")
    def api_eviction_jobs():
        return jsonify({"ok": True, "jobs": eviction.recent_jobs()})

    @app.post("/api/eviction/reset")
    def api_eviction_reset():
        return jsonify(eviction.reset_redis())

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True})

    return app


_CAP_UNIT_FACTORS = {
    "bytes": 1, "b": 1,
    "kib": 1024, "kb": 1000,
    "mib": 1024 ** 2, "mb": 1000 ** 2,
}


def _parse_cap_bytes(payload: dict) -> int:
    """Accept ``cap_bytes`` or ``cap_value`` + ``cap_unit``."""
    if payload.get("cap_bytes") is not None:
        return int(payload["cap_bytes"])
    value = payload.get("cap_value")
    if value is None:
        raise ValueError("请填写内存上限")
    unit = str(payload.get("cap_unit") or "kib").lower()
    if unit not in _CAP_UNIT_FACTORS:
        raise ValueError(f"未知容量单位: {unit}")
    return int(float(value) * _CAP_UNIT_FACTORS[unit])


app = create_app()
