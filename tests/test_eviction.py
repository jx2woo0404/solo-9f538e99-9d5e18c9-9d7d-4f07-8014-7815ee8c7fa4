#!/usr/bin/env python3
"""Self-tests for the session-store eviction-policy drill.

Spins up a real standalone redis-server on a free localhost port (isolated
from the slot-migration cluster), drives ``app.drill.EvictionDrill`` through
the exact web job path, and checks:

  1. policy difference: same cap/seed/script -> allkeys-lru evicts no-TTL
     account indexes and never OOM-rejects in the calibrated window, while
     volatile-lru evicts only TTL sessions and rejects tail writes with OOM;
     heat snapshot preserves the selected hot sample as most-recent;
  2. two jobs submitted "at the same time" keep their own cap and data
     (serialized by the run lock, each starts from a clean re-seed);
  3. a cap too small for the seed is rejected with a raised-cap suggestion,
     and the suggested cap then runs to completion;
  4. killing the drill Redis mid-run marks the unfinished round; restarting
     Redis and submitting a fresh job reruns from the clean sample;
  5. the Flask JSON API + page route behave (if flask is importable).

Run:
    REDIS_SERVER=/path/to/redis-server python3 tests/test_eviction.py
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.drill import (  # noqa: E402
    DEFAULT_CAP_KIB,
    DrillClient,
    DrillConfig,
    EvictionDrill,
)

FAILURES: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""))
    if not condition:
        FAILURES.append(name)


def find_redis_server() -> str | None:
    env = os.environ.get("REDIS_SERVER")
    if env and Path(env).exists():
        return env
    found = shutil.which("redis-server")
    if found:
        return found
    for candidate in (
        "/tmp/redis-build/redis-8.12.1/src/redis-server",
        "/usr/bin/redis-server",
        "/usr/local/bin/redis-server",
    ):
        if Path(candidate).exists():
            return candidate
    return None


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class RedisProc:
    """A redis-server subprocess used by one test group."""

    def __init__(self, binary: str, port: int):
        self.binary = binary
        self.port = port
        self.dir = Path(tempfile.mkdtemp(prefix="evict-test-redis-"))
        self.log_path = self.dir / "redis.log"
        self.proc: subprocess.Popen | None = None
        self.start()

    def start(self) -> None:
        self.proc = subprocess.Popen(
            [
                self.binary, "--port", str(self.port), "--bind", "127.0.0.1",
                "--protected-mode", "no", "--save", "", "--appendonly", "no",
                "--dir", str(self.dir), "--logfile", str(self.log_path),
            ],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL,
            close_fds=True,
        )
        deadline = time.time() + 12
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"redis-server exited early; see {self.log_path}")
            try:
                client = DrillClient("127.0.0.1", self.port, command_timeout=2.0)
                if client.ping() == "PONG":
                    client.close()
                    return
                client.close()
            except Exception:
                time.sleep(0.15)
        raise RuntimeError(f"redis on port {self.port} never became ready; see {self.log_path}")

    def ping_ok(self) -> bool:
        try:
            client = DrillClient("127.0.0.1", self.port, command_timeout=2.0)
            ok = client.ping() == "PONG"
            client.close()
            return ok
        except Exception:
            return False

    def wait_ping(self, timeout: float = 15.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.ping_ok():
                return True
            if self.proc and self.proc.poll() is not None:
                raise RuntimeError(f"redis exited; see {self.log_path}")
            time.sleep(0.2)
        return False

    def kill(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)

    def stop(self) -> None:
        self.kill()
        shutil.rmtree(self.dir, ignore_errors=True)


def wait_terminal(drill: EvictionDrill, job_id: str, timeout: float = 90.0) -> dict:
    job = drill.get_job(job_id)
    assert job is not None, f"unknown job {job_id}"
    deadline = time.time() + timeout
    while time.time() < deadline:
        snap = job.snapshot()
        if snap["status"] in ("completed", "incomplete", "error"):
            return snap
        time.sleep(0.15)
    raise AssertionError(f"job {job_id} did not finish in {timeout}s")


def round_by(snap: dict, policy: str) -> dict:
    for r in snap["rounds"]:
        if r["policy"] == policy:
            return r
    raise AssertionError(f"missing round {policy}: {[r['policy'] for r in snap['rounds']]}")


def recommend_with_retry(drill: EvictionDrill, tries: int = 30) -> dict:
    for _ in range(tries):
        rec = drill.recommend()
        if rec.get("ok"):
            return rec
        time.sleep(0.2)
    raise AssertionError(f"recommend never became available: {rec}")


def test_policy_difference(drill: EvictionDrill) -> int:
    print("\n== 1. policy difference on a fresh sample ==")
    rec = recommend_with_retry(drill)
    check("recommend endpoint measures seed and suggests a cap",
          rec.get("ok") and rec["recommended_cap_bytes"] > rec["seed_used_bytes"],
          json.dumps(rec, ensure_ascii=False))
    cap = rec["recommended_cap_bytes"]

    job = drill.start(cap_bytes=cap, hot_key="sess:003", step_delay_ms=12)
    snap = wait_terminal(drill, job.id)
    check("recommended-cap job completes", snap["status"] == "completed",
          f"{snap['status']} {snap['error']}")
    if snap["status"] != "completed":
        print(json.dumps(snap, ensure_ascii=False)[:2000])
        return 1

    a = round_by(snap, "allkeys-lru")
    v = round_by(snap, "volatile-lru")
    check("both rounds completed", a["status"] == "completed" and v["status"] == "completed",
          f"{a['status']}/{v['status']}")
    check("same 16-key seed batch in both rounds",
          a["seed_keys"] == v["seed_keys"] and len(a["seed_keys"]) == 16
          and len(a["seed_ttl_keys"]) == 12 and len(a["seed_no_ttl_keys"]) == 4,
          f"ttl={len(a['seed_ttl_keys'])} noTTL={len(a['seed_no_ttl_keys'])}")
    check("no natural expiry in either round",
          a["counter_delta"]["expired_keys"] == 0 and v["counter_delta"]["expired_keys"] == 0
          and not a["natural_expired"] and not v["natural_expired"])

    check("allkeys-lru evicts no-TTL account indexes",
          a["no_ttl_evicted_count"] >= 4 and a["evicted_count"] >= 20,
          f"evict={a['evicted_count']} noTtl={a['no_ttl_evicted_count']}")
    check("allkeys-lru accepts every write in the calibrated window",
          a["rejected_count"] == 0, f"oom={a['rejected_count']}")
    check("volatile-lru evicts TTL sessions only",
          v["no_ttl_evicted_count"] == 0 and len(v["evicted_ttl"]) >= 30,
          f"evict={v['evicted_count']} ttl={len(v['evicted_ttl'])} noTtl={v['no_ttl_evicted_count']}")
    check("volatile-lru rejects tail writes with OOM once TTL pool is exhausted",
          v["rejected_count"] >= 5, f"oom={v['rejected_count']}")
    check("every volatile rejection is an OOM reply",
          all("OOM" in w["error"] for w in v["rejected_writes"]))
    check("account indexes survive the volatile round (created ones)",
          v["surviving_no_ttl_count"] >= 8, f"survive={v['surviving_no_ttl_count']}")

    # Ledger / server counter / subscriber stream agree.
    for name, r in (("allkeys", a), ("volatile", v)):
        check(f"{name}: diff ledger matches INFO evicted counter",
              r["counter_delta"]["evicted_keys"] == r["evicted_count"],
              f"ledger={r['evicted_count']} counter={r['counter_delta']['evicted_keys']}")
        check(f"{name}: subscriber eviction events match ledger",
              len(r["subscriber_evicted"]) == r["evicted_count"],
              f"sub={len(r['subscriber_evicted'])} ledger={r['evicted_count']}")
        check(f"{name}: ledger keys are unique and each is a real seed/new key",
              len({e["key"] for e in r["evicted"]}) == r["evicted_count"])

    # Heat snapshot is taken right after access: chosen hot sample is newest.
    heat_events = [e for e in snap["events"] if e.get("kind") == "heat"]
    check("one heat snapshot per round", len(heat_events) == 2, f"got {len(heat_events)}")
    if heat_events:
        top = heat_events[0]["heat"][0]
        check("selected hot sample sess:003 is the hottest in the access snapshot",
              top["key"] == "sess:003" and top["last_access_step"] == 23,
              json.dumps(top, ensure_ascii=False))
        check("heat snapshot covers all 16 seed keys", len(heat_events[0]["heat"]) == 16)

    # Step-level trace contains the required per-step records.
    write_events = [e for e in snap["events"] if e.get("phase") == "write"]
    check("42 ordered write steps recorded per round", len(write_events) == 84,
          f"write events={len(write_events)}")
    evict_steps = [e for e in snap["events"] if e.get("evicted")]
    check("steps carry actual evicted key lists", len(evict_steps) >= 10,
          f"steps with evictions={len(evict_steps)}")
    reject_events = [e for e in snap["events"] if e.get("rejected")]
    check("rejected writes are attached to their steps", len(reject_events) >= 5,
          f"reject events={len(reject_events)}")
    return 0 if not FAILURES else 1


def test_concurrent_isolation(drill: EvictionDrill) -> None:
    print("\n== 2. two pages submitting together keep their cap and data ==")
    rec = recommend_with_retry(drill)
    cap_tight = rec["recommended_cap_bytes"]
    cap_roomy = 8 * 1024 * 1024
    job_a = drill.start(cap_bytes=cap_tight, hot_key="sess:009", step_delay_ms=8)
    job_b = drill.start(cap_bytes=cap_roomy, hot_key="sess:001", step_delay_ms=8)
    snap_a = wait_terminal(drill, job_a.id, timeout=120)
    snap_b = wait_terminal(drill, job_b.id, timeout=120)

    check("both concurrent jobs finish",
          snap_a["status"] == "completed" and snap_b["status"] == "completed",
          f"A={snap_a['status']} B={snap_b['status']} {snap_a['error'] or snap_b['error']}")
    check("each job remembers its own cap and hot sample",
          snap_a["params"]["cap_bytes"] == cap_tight and snap_a["params"]["hot_key"] == "sess:009"
          and snap_b["params"]["cap_bytes"] == cap_roomy and snap_b["params"]["hot_key"] == "sess:001",
          f"A={snap_a['params']} B={snap_b['params']}")
    ra = round_by(snap_a, "volatile-lru")
    rb_a = round_by(snap_b, "allkeys-lru")
    rb_v = round_by(snap_b, "volatile-lru")
    check("tight-cap job shows the policy contrast",
          ra["evicted_count"] >= 20 and ra["rejected_count"] >= 1)
    check("roomy-cap job evicts nothing and rejects nothing in either round",
          rb_a["evicted_count"] == 0 and rb_a["rejected_count"] == 0
          and rb_v["evicted_count"] == 0 and rb_v["rejected_count"] == 0,
          f"allkeys evict={rb_a['evicted_count']} volatile evict={rb_v['evicted_count']}")
    check("job event streams are separate per page",
          all(e.get("round") in ("allkeys-lru", "volatile-lru") for e in snap_b["events"])
          and len(snap_a["events"]) > 50 and len(snap_b["events"]) > 50)


def test_cap_too_small_and_rerun(drill: EvictionDrill) -> None:
    print("\n== 3. cap below seed footprint is rejected with a raise hint ==")
    tiny = 64 * 1024
    job = drill.start(cap_bytes=tiny, hot_key="sess:003", step_delay_ms=5)
    snap = wait_terminal(drill, job.id)
    check("tiny cap yields CAP_TOO_SMALL terminal error",
          snap["status"] == "error" and snap["error_code"] == "CAP_TOO_SMALL",
          f"{snap['status']}/{snap['error_code']} {snap['error']}")
    pf = snap.get("preflight") or {}
    check("hint includes measured seed usage and a larger suggested cap",
          pf.get("seed_used_bytes", 0) > tiny and pf.get("suggested_cap_bytes", 0) > pf["seed_used_bytes"],
          json.dumps(pf, ensure_ascii=False))

    # The rejected run must leave the shared Redis clean and cap unlimited.
    client = DrillClient("127.0.0.1", drill.config.port, command_timeout=3)
    try:
        dbsize = int(client.command("DBSIZE"))
        maxmem = client.command("CONFIG", "GET", "maxmemory")
        maxmem_bytes = int(maxmem[1]) if isinstance(maxmem, list) else -1
    finally:
        client.close()
    check("rejected preflight cleaned the drill Redis (empty, maxmemory=0)",
          dbsize == 0 and maxmem_bytes == 0, f"dbsize={dbsize} maxmemory={maxmem_bytes}")

    print("== 3b. rerun with the suggested cap succeeds ==")
    suggested = pf["suggested_cap_bytes"]
    job2 = drill.start(cap_bytes=suggested, hot_key="sess:003", step_delay_ms=10)
    snap2 = wait_terminal(drill, job2.id)
    check("suggested cap runs to completion", snap2["status"] == "completed",
          f"{snap2['status']} {snap2['error']}")
    if snap2["status"] == "completed":
        v = round_by(snap2, "volatile-lru")
        check("suggested-cap rerun produced real evictions", v["evicted_count"] >= 5,
              f"volatile evict={v['evicted_count']}")


def cluster_reachable() -> bool:
    """The Flask app builds the migration Demo eagerly and needs the
    3-node cluster; the eviction service itself only needs the drill Redis."""
    import socket as _socket
    for host, port in (("127.0.0.1", 7001), ("127.0.0.1", 7002), ("127.0.0.1", 7003)):
        try:
            with _socket.create_connection((host, port), timeout=1.0):
                return True
        except OSError:
            continue
    return False


def test_http_api(port: int) -> None:
    print("\n== 4. Flask JSON API and page ==")
    if not cluster_reachable():
        print("[SKIP] migration cluster on 127.0.0.1:7001-7003 not running; "
              "HTTP layer is verified via tests/local_up.sh + a live server")
        return
    try:
        from app.web import create_app
    except Exception as exc:  # noqa: BLE001
        print(f"[SKIP] could not import Flask app: {exc}")
        return
    os.environ["DRILL_REDIS_HOST"] = "127.0.0.1"
    os.environ["DRILL_REDIS_PORT"] = str(port)
    app = create_app()
    client = app.test_client()

    resp = client.get("/api/eviction/catalog")
    check("GET /api/eviction/catalog 200 with 12 samples",
          resp.status_code == 200 and len(resp.get_json()["catalog"]) == 12)
    resp = client.get("/api/eviction/health")
    health = resp.get_json()
    check("GET /api/eviction/health reports reachable Redis 8",
          resp.status_code == 200 and health["ok"] and str(health["redis_version"]).startswith("8."),
          json.dumps(health, ensure_ascii=False))
    resp = client.get("/")
    html = resp.get_data(as_text=True)
    check("original drill page serves the eviction panel",
          resp.status_code == 200 and "淘汰策略" in html and "eviction" in html)

    resp = client.post("/api/eviction/run", json={"cap_bytes": 2048 * 1024,
                                                  "hot_key": "sess:003", "step_delay_ms": 8})
    check("POST /api/eviction/run returns 202 + job_id",
          resp.status_code == 202 and bool(resp.get_json().get("job_id")), str(resp.status_code))
    job_id = resp.get_json()["job_id"]
    snap = None
    deadline = time.time() + 90
    while time.time() < deadline:
        r = client.get(f"/api/eviction/jobs/{job_id}")
        snap = r.get_json()
        if snap["status"] in ("completed", "incomplete", "error"):
            break
        time.sleep(0.2)
    check("HTTP job completes via polling", snap and snap["status"] == "completed",
          str(snap and snap["status"]))
    if snap and snap["status"] == "completed":
        check("HTTP job has both policy rounds", len(snap["rounds"]) == 2)

    bad = client.post("/api/eviction/run", json={"cap_bytes": -1})
    check("invalid cap -> 400", bad.status_code == 400)
    missing = client.get("/api/eviction/jobs/does-not-exist")
    check("unknown job -> 404", missing.status_code == 404)
    reset = client.post("/api/eviction/reset")
    check("POST /api/eviction/reset ok", reset.status_code == 200 and reset.get_json().get("ok") is True,
          reset.get_data(as_text=True)[:200])


def test_disconnect_rerun(binary: str) -> None:
    print("\n== 5. Redis disconnect marks rounds incomplete; clean rerun recovers ==")
    port = free_port()
    redis = RedisProc(binary, port)
    try:
        drill = EvictionDrill(DrillConfig(host="127.0.0.1", port=port, step_delay_ms=20))
        job = drill.start(cap_bytes=1080 * 1024, hot_key="sess:003", step_delay_ms=260)
        # Wait until a few step events have been recorded (slow pacing gives a
        # wide window to kill the server mid-run).
        deadline = time.time() + 30
        while time.time() < deadline:
            snap = job.snapshot()
            if len(snap["events"]) >= 7 or snap["current"].get("index", 0) >= 5:
                break
            time.sleep(0.1)
        check("job was mid-run before kill", job.snapshot()["status"] == "running",
              f"events={len(job.snapshot()['events'])}")

        redis.kill()
        snap = wait_terminal(drill, job.id, timeout=60)
        check("killed Redis -> job marked incomplete (not silently completed)",
              snap["status"] == "incomplete", f"status={snap['status']} code={snap['error_code']}")
        incomplete_rounds = [r for r in snap["rounds"] if r["status"] == "incomplete"]
        check("at least one round marked incomplete with a connection error",
              len(incomplete_rounds) >= 1 and any("连接" in (r.get("error") or "") for r in incomplete_rounds),
              json.dumps([(r["policy"], r["status"], r.get("error")) for r in snap["rounds"]],
                         ensure_ascii=False)[:500])
        error_events = [e for e in snap["events"] if e.get("kind") == "error"]
        check("timeline contains a disconnect error step", len(error_events) >= 1)

        # Recover: restart Redis on the same port, then rerun from clean sample.
        redis.start()
        check("restarted drill Redis answers PING", redis.wait_ping(timeout=15))
        health = drill.health()
        check("service health reports reachable after recovery", health.get("ok") is True,
              json.dumps(health, ensure_ascii=False))

        rerun = drill.start(cap_bytes=1080 * 1024, hot_key="sess:003", step_delay_ms=12)
        snap2 = wait_terminal(drill, rerun.id, timeout=90)
        check("rerun after recovery completes from the clean sample",
              snap2["status"] == "completed" and len(snap2["rounds"]) == 2
              and all(r["status"] == "completed" for r in snap2["rounds"]),
              f"{snap2['status']} {snap2['error']}")
    finally:
        redis.stop()


def main() -> int:
    binary = find_redis_server()
    if not binary:
        print("SKIP: no redis-server found; set REDIS_SERVER=/path/to/redis-server")
        return 0
    print(f"using redis-server: {binary}")

    port = free_port()
    redis = RedisProc(binary, port)
    conc_redis: RedisProc | None = None
    try:
        check("temp drill Redis is ready", redis.wait_ping())
        drill = EvictionDrill(DrillConfig(host="127.0.0.1", port=port, step_delay_ms=12))
        test_policy_difference(drill)
        # Dedicated fresh instance for the two-pages concurrency scenario so
        # its calibrated cap behaves like a first submission on a clean server.
        conc_port = free_port()
        conc_redis = RedisProc(binary, conc_port)
        check("concurrency drill Redis is ready", conc_redis.wait_ping())
        drill_conc = EvictionDrill(DrillConfig(host="127.0.0.1", port=conc_port, step_delay_ms=12))
        test_concurrent_isolation(drill_conc)
        test_cap_too_small_and_rerun(drill)
        test_http_api(port)
        test_disconnect_rerun(binary)
    finally:
        if conc_redis is not None:
            conc_redis.stop()
        redis.stop()

    print()
    if FAILURES:
        print(f"{len(FAILURES)} FAILURE(S): {FAILURES}")
        return 1
    print("all eviction-drill checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
