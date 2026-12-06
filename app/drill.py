"""Eviction-policy drill for the session store.

A dedicated *standalone* Redis (the ``drill-redis`` service in
``docker-compose.yml``; never one of the three slot-migration cluster nodes)
runs two identical rounds with the same memory cap, the same seeded sample
batch and the same ordered access/write script:

* ``allkeys-lru``  -- every key (TTL sessions *and* no-TTL account indexes)
                       is an eviction candidate;
* ``volatile-lru`` -- only keys carrying a TTL are candidates.

Each page submission is a :class:`EvictionJob` executed by a background
thread.  A process-wide lock serializes runs against the shared drill Redis:
two pages submitting at the same time each get their own parameters and a
freshly FLUSHALL-ed, re-seeded clean sample (the second job is visibly
``queued`` until the first finishes).  Job state is kept in memory, matching
the single-gunicorn-worker deployment of the migration demo.

All Redis traffic uses the project's tiny stdlib RESP client
(:mod:`app.resp`); no third-party Redis library is required.
"""

from __future__ import annotations

import logging
import os
import socket
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from .resp import ProtocolError, RespError, _read_reply, encode_command

log = logging.getLogger("app.drill")

POLICIES: tuple[str, ...] = ("allkeys-lru", "volatile-lru")

# ---------------------------------------------------------------------------
# Fixed sample design -- identical for both rounds and every rerun.
# ---------------------------------------------------------------------------
SEED_SESSION_COUNT = 12          # TTL session keys sess:001 .. sess:012
SEED_ACCOUNT_UIDS = (1001, 1002, 1003, 1004)   # no-TTL account index keys
SESSION_VALUE_LEN = 4096         # fixed-size session JSON blob (bytes)
INDEX_VALUE_LEN = 4096           # fixed-size account index blob (bytes)
SESSION_TTL_S = 7200             # 2h: the whole drill lasts seconds, so the
                                 # samples can never expire naturally mid-run
NEW_SESSION_COUNT = 24           # sess:new-01 .. sess:new-24 (TTL writes)
# New no-TTL account indexes: four are interleaved with the session writes and
# fourteen more form a final index batch.  Under volatile-lru these keys can
# never be evicted, so the tail batch exhausts the finite TTL candidate pool
# and produces a visible block of real OOM rejections; under allkeys-lru the
# indexes themselves are eviction victims and writes keep succeeding.
NEW_ACCOUNT_UIDS = tuple(range(1005, 1023))  # 1005..1022 (18 indexes)

DEFAULT_STEP_DELAY_MS = 60
MIN_STEP_DELAY_MS = 0
MAX_STEP_DELAY_MS = 2000
CONNECT_TIMEOUT_S = 3.0
COMMAND_TIMEOUT_S = 15.0
SETTLE_S = 0.2
MAX_CAP_BYTES = 16 * 1024 * 1024 * 1024
MAX_JOBS_KEPT = 40

# Tuned on Redis 8.12.1 (the same tag pinned in docker-compose.yml) against a
# freshly started standalone instance whose seeded footprint (12 TTL sessions
# + 4 no-TTL indexes, 4 KiB values, plus the subscriber connection) is about
# 995 KiB: 1080 KiB lands in the sweet window where allkeys-lru runs a long
# LRU parade including the account indexes with zero rejects, while
# volatile-lru evicts every TTL session and then rejects the tail index writes
# with OOM.  The /api/eviction/recommend endpoint re-measures the live server
# and returns a cap tailored to its actual footprint; the preflight also asks
# for a higher cap whenever the entered limit cannot hold the seed.
DEFAULT_CAP_KIB = int(os.environ.get("DRILL_DEFAULT_CAP_KIB", "1080"))
DEFAULT_CAP_BYTES = DEFAULT_CAP_KIB * 1024
CAP_PRESETS_KIB = (1024, 1060, 1080, 1120, 1280, 2048)
# Recommendation = measured seeded used_memory + this pressure window.
RECOMMEND_PRESSURE_BYTES = 88 * 1024
RECOMMEND_ROUND_BYTES = 4 * 1024

HOT_KEY_DEFAULT = "sess:003"
# Nominal access profile shown in the picker (the trial itself re-creates the
# heat via the shared access script; these labels only orient the operator).
HOT_PROFILE_HITS = {
    "sess:001": 860, "sess:002": 1240, "sess:003": 2480, "sess:004": 410,
    "sess:005": 620, "sess:006": 355, "sess:007": 770, "sess:008": 505,
    "sess:009": 1530, "sess:010": 690, "sess:011": 980, "sess:012": 445,
}


def session_key(i: int) -> str:
    return f"sess:{i:03d}"


def account_index_key(uid: int) -> str:
    return f"acct:{uid}:idx"


def new_session_key(i: int) -> str:
    return f"sess:new-{i:02d}"


def sample_catalog() -> list[dict[str, Any]]:
    """The selectable frequently-accessed sample sessions."""
    catalog: list[dict[str, Any]] = []
    for i in range(1, SEED_SESSION_COUNT + 1):
        key = session_key(i)
        hits = HOT_PROFILE_HITS[key]
        if key == HOT_KEY_DEFAULT:
            heat = "高频 · 推荐（默认选中）"
        elif hits >= 1200:
            heat = "高频"
        elif hits >= 700:
            heat = "中频"
        else:
            heat = "常访问"
        catalog.append({
            "key": key,
            "kind": "ttl-session",
            "kind_label": "带 TTL 会话",
            "ttl_s": SESSION_TTL_S,
            "profile_hits_1h": hits,
            "heat_label": heat,
            "default_hot": key == HOT_KEY_DEFAULT,
        })
    return catalog


def catalog_payload() -> dict[str, Any]:
    return {
        "ok": True,
        "policies": list(POLICIES),
        "catalog": sample_catalog(),
        "default_hot_key": HOT_KEY_DEFAULT,
        "default_cap_bytes": DEFAULT_CAP_BYTES,
        "default_cap_kib": DEFAULT_CAP_KIB,
        "cap_presets_kib": list(CAP_PRESETS_KIB),
        "default_step_delay_ms": DEFAULT_STEP_DELAY_MS,
        "sample_design": {
            "seed_ttl_sessions": [session_key(i) for i in range(1, SEED_SESSION_COUNT + 1)],
            "seed_no_ttl_indexes": [account_index_key(u) for u in SEED_ACCOUNT_UIDS],
            "new_ttl_sessions": [new_session_key(i) for i in range(1, NEW_SESSION_COUNT + 1)],
            "new_no_ttl_indexes": [account_index_key(u) for u in NEW_ACCOUNT_UIDS],
            "value_len_bytes": SESSION_VALUE_LEN,
            "session_ttl_s": SESSION_TTL_S,
            "access_steps": "全部样例键各 GET 一次 + 选定热样例 4 次强化访问",
            "write_steps": f"{NEW_SESSION_COUNT} 条新 TTL 会话 + {len(NEW_ACCOUNT_UIDS)} 条新无 TTL 账号索引",
            "note": "样例 TTL 为 7200s，试跑全程仅数秒，不会自然到期。",
        },
    }


def make_value(key: str, length: int) -> bytes:
    """Deterministic fixed-length payload so both rounds seed identical bytes."""
    prefix = f'{{"session":"{key}","ver":1,"payload":"'.encode("utf-8")
    suffix = b'"}}'
    if length < len(prefix) + len(suffix):
        return (prefix + suffix)[:length]
    pad = b"q" * (length - len(prefix) - len(suffix))
    return prefix + pad + suffix


# ---------------------------------------------------------------------------
# Errors / low-level client
# ---------------------------------------------------------------------------

class DrillConnectionError(RuntimeError):
    """The drill Redis could not be reached or the connection was lost."""


class DrillCommandError(RuntimeError):
    """A Redis error reply (-...), e.g. OOM."""

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message

    @property
    def is_oom(self) -> bool:
        return "OOM command not allowed" in self.message


class DrillClient:
    """One persistent RESP2 connection to the standalone drill Redis."""

    def __init__(self, host: str, port: int, command_timeout: float = COMMAND_TIMEOUT_S):
        self.host, self.port = host, port
        try:
            self.sock = socket.create_connection((host, port), timeout=CONNECT_TIMEOUT_S)
        except OSError as exc:
            raise DrillConnectionError(f"无法连接演练 Redis {host}:{port}: {exc}") from exc
        self.sock.settimeout(command_timeout)
        self._stream = self.sock.makefile("rb")

    def command(self, *args: str | bytes) -> Any:
        try:
            self.sock.sendall(encode_command(*args))
            reply = _read_reply(self._stream)
        except (OSError, ProtocolError) as exc:
            raise DrillConnectionError(
                f"演练 Redis {self.host}:{self.port} 连接中断：{exc}"
            ) from exc
        if isinstance(reply, RespError):
            raise DrillCommandError(reply.message)
        return reply

    def ping(self) -> str:
        return str(self.command("PING"))

    def close(self) -> None:
        try:
            self._stream.close()
        finally:
            try:
                self.sock.close()
            except OSError:
                pass


def parse_info(raw: bytes | str | None) -> dict[str, str]:
    if raw is None:
        return {}
    if isinstance(raw, bytes):
        text = raw.decode("utf-8", "replace")
    else:
        text = raw
    info: dict[str, str] = {}
    for line in text.splitlines():
        if not line or line.startswith("#") or ":" not in line:
            continue
        key, value = line.split(":", 1)
        info[key.strip()] = value.strip()
    return info


def info_int(info: dict[str, str], key: str, default: int = 0) -> int:
    try:
        return int(info.get(key, ""))
    except (TypeError, ValueError):
        return default


# ---------------------------------------------------------------------------
# Eviction / expiry event watcher (keyspace notifications over a 2nd conn)
# ---------------------------------------------------------------------------

class EvictionWatcher(threading.Thread):
    """Subscribe to ``__keyevent@0__:evicted`` / ``:expired``.

    The before/after key inventory diff is the authoritative per-step record;
    this stream cross-checks it and proves no natural expiry happened.

    The reader runs blocking on the makefile (a timed-out buffered read would
    latch SocketIO into "cannot read from timed out object"); ``stop()``
    shuts the socket down so the blocked read wakes immediately.
    """

    def __init__(self, host: str, port: int):
        super().__init__(daemon=True, name="drill-evict-watcher")
        try:
            self.sock = socket.create_connection((host, port), timeout=CONNECT_TIMEOUT_S)
        except OSError as exc:
            raise DrillConnectionError(f"无法连接演练 Redis 事件通道 {host}:{port}: {exc}") from exc
        self.sock.settimeout(None)  # blocking reads for the lifetime of the thread
        self._stream = self.sock.makefile("rb")
        self._lock = threading.Lock()
        self._events: list[dict[str, str]] = []
        self._stop_event = threading.Event()
        self.sock.sendall(encode_command(
            "SUBSCRIBE",
            "__keyevent@0__:evicted",
            "__keyevent@0__:expired",
        ))
        for _ in range(2):  # one subscribe acknowledgement per channel
            reply = _read_reply(self._stream)
            if isinstance(reply, RespError):
                raise DrillCommandError(reply.message)

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                msg = _read_reply(self._stream)
            except (OSError, ProtocolError):
                break
            if msg is None:
                break
            if isinstance(msg, list) and len(msg) == 3 and msg[0] == b"message":
                channel = msg[1].decode("utf-8", "replace")
                key = msg[2].decode("utf-8", "replace")
                kind = "evicted" if channel.endswith(":evicted") else "expired"
                with self._lock:
                    self._events.append({"kind": kind, "key": key})

    def events(self) -> list[dict[str, str]]:
        with self._lock:
            return list(self._events)

    def stop(self) -> None:
        self._stop_event.set()
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.join(timeout=2.0)
        try:
            self._stream.close()
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Script definition (identical for both policies and both pages/runs)
# ---------------------------------------------------------------------------

def build_script(hot_key: str) -> list[dict[str, Any]]:
    steps: list[dict[str, Any]] = []

    def add_access(key: str, title: str) -> None:
        steps.append({
            "phase": "access",
            "kind": "get",
            "key": key,
            "op": ("GET", key),
            "command": f"GET {key}",
            "title": title,
        })

    # 1) Walk every seeded key once in a fixed order (builds baseline heat).
    for i in range(1, SEED_SESSION_COUNT + 1):
        key = session_key(i)
        tag = "（选定的常访问样例）" if key == hot_key else ""
        add_access(key, f"顺序访问带 TTL 会话 {key}{tag}")
    for uid in SEED_ACCOUNT_UIDS:
        key = account_index_key(uid)
        add_access(key, f"读取无 TTL 账号会话索引 {key}")

    # 2) Reinforce the operator-selected hot sample (it is the very last read,
    #    so it ends the access phase as the most-recently-used key).
    reinforce = [hot_key, "sess:001", hot_key, "sess:002", hot_key,
                 account_index_key(1001), hot_key]
    for n, key in enumerate(reinforce, start=1):
        if key == hot_key:
            title = f"强化常访问样例 {key}（第 {n} 次强化 GET，刷新 LRU 热度）"
        else:
            title = f"补充访问 {key}（制造差异化热度）"
        add_access(key, title)

    # 3) New writes: mostly fresh TTL sessions, interspersed with new no-TTL
    #    account indexes that volatile-lru can never evict.
    write_plan: list[tuple[str, bool]] = []
    for i in range(1, 9):
        write_plan.append((new_session_key(i), True))
    write_plan.append((account_index_key(1005), False))
    for i in range(9, 17):
        write_plan.append((new_session_key(i), True))
    write_plan.append((account_index_key(1006), False))
    for i in range(17, 25):
        write_plan.append((new_session_key(i), True))
    write_plan.append((account_index_key(1007), False))
    write_plan.append((account_index_key(1008), False))
    # Final no-TTL index batch: under volatile-lru these pile onto the
    # non-evictable base once the TTL pool is recycled, triggering OOM rejects.
    for uid in NEW_ACCOUNT_UIDS[4:]:
        write_plan.append((account_index_key(uid), False))

    for n, (key, with_ttl) in enumerate(write_plan, start=1):
        if with_ttl:
            steps.append({
                "phase": "write",
                "kind": "set-ttl",
                "key": key,
                "ttl": True,
                "value_len": SESSION_VALUE_LEN,
                "op": ("SET", key, make_value(key, SESSION_VALUE_LEN),
                       "EX", str(SESSION_TTL_S)),
                "command": f"SET {key} <{SESSION_VALUE_LEN}B 会话载荷> EX {SESSION_TTL_S}",
                "title": f"新增带 TTL 会话写入 {key}（第 {n}/{len(write_plan)} 笔写入）",
            })
        else:
            steps.append({
                "phase": "write",
                "kind": "set-index",
                "key": key,
                "ttl": False,
                "value_len": INDEX_VALUE_LEN,
                "op": ("SET", key, make_value(key, INDEX_VALUE_LEN)),
                "command": f"SET {key} <{INDEX_VALUE_LEN}B 账号索引载荷>（无 TTL）",
                "title": f"新增无 TTL 账号会话索引 {key}（第 {n}/{len(write_plan)} 笔写入）",
            })
    return steps


def seed_spec() -> list[dict[str, Any]]:
    """The exact initial batch seeded at the start of every round."""
    spec: list[dict[str, Any]] = []
    for i in range(1, SEED_SESSION_COUNT + 1):
        key = session_key(i)
        spec.append({"key": key, "kind": "ttl-session", "ttl_s": SESSION_TTL_S,
                     "value_len": SESSION_VALUE_LEN,
                     "value": make_value(key, SESSION_VALUE_LEN)})
    for uid in SEED_ACCOUNT_UIDS:
        key = account_index_key(uid)
        spec.append({"key": key, "kind": "no-ttl-index", "ttl_s": None,
                     "value_len": INDEX_VALUE_LEN,
                     "value": make_value(key, INDEX_VALUE_LEN)})
    return spec


# ---------------------------------------------------------------------------
# Job + service
# ---------------------------------------------------------------------------

@dataclass
class DrillConfig:
    host: str = "drill-redis"
    port: int = 6379
    step_delay_ms: int = DEFAULT_STEP_DELAY_MS

    @classmethod
    def from_env(cls) -> "DrillConfig":
        return cls(
            host=os.environ.get("DRILL_REDIS_HOST", "drill-redis"),
            port=int(os.environ.get("DRILL_REDIS_PORT", "6379")),
            step_delay_ms=int(os.environ.get("DRILL_STEP_DELAY_MS", str(DEFAULT_STEP_DELAY_MS))),
        )


class EvictionJob:
    def __init__(self, cap_bytes: int, hot_key: str, step_delay_ms: int,
                 config: DrillConfig):
        self.id = uuid.uuid4().hex[:12]
        self.created_at_ms = int(time.time() * 1000)
        self.params = {
            "cap_bytes": cap_bytes,
            "cap_kib": cap_bytes // 1024,
            "hot_key": hot_key,
            "step_delay_ms": step_delay_ms,
            "redis": f"{config.host}:{config.port}",
        }
        self.status = "queued"      # queued | running | completed | incomplete | error
        self.error_code: str | None = None
        self.error: str | None = None
        self.current: dict[str, Any] = {"round": None, "phase": None,
                                        "index": 0, "total": 0, "label": "排队等待演练锁"}
        self.events: list[dict[str, Any]] = []
        self.rounds: list[dict[str, Any]] = []
        self.comparison: dict[str, Any] | None = None
        self.preflight: dict[str, Any] | None = None
        self.started_at_ms: int | None = None
        self.finished_at_ms: int | None = None
        self._lock = threading.Lock()

    def add_event(self, event: dict[str, Any]) -> None:
        with self._lock:
            self.events.append(event)

    def set_current(self, **kwargs: Any) -> None:
        with self._lock:
            self.current.update(kwargs)

    def set_status(self, status: str, error_code: str | None = None,
                   error: str | None = None) -> None:
        with self._lock:
            self.status = status
            if error_code is not None:
                self.error_code = error_code
            if error is not None:
                self.error = error
            if status in ("completed", "incomplete", "error"):
                self.finished_at_ms = int(time.time() * 1000)

    def add_round(self, round_result: dict[str, Any]) -> None:
        with self._lock:
            self.rounds.append(round_result)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "job_id": self.id,
                "status": self.status,
                "error_code": self.error_code,
                "error": self.error,
                "params": dict(self.params),
                "current": dict(self.current),
                "created_at_ms": self.created_at_ms,
                "started_at_ms": self.started_at_ms,
                "finished_at_ms": self.finished_at_ms,
                "preflight": self.preflight,
                "events": [dict(e) for e in self.events],
                "rounds": [dict(r) for r in self.rounds],
                "comparison": dict(self.comparison) if self.comparison else None,
            }


class EvictionDrill:
    """Owns job registry and the global run lock for the shared drill Redis."""

    def __init__(self, config: DrillConfig | None = None):
        self.config = config or DrillConfig.from_env()
        self._run_lock = threading.Lock()
        self._jobs: dict[str, EvictionJob] = {}
        self._jobs_order: list[str] = []
        self._jobs_guard = threading.Lock()

    # -- job registry ---------------------------------------------------------
    def start(self, cap_bytes: int, hot_key: str,
              step_delay_ms: int | None = None) -> EvictionJob:
        cap_bytes = int(cap_bytes)
        if not (1 <= cap_bytes <= MAX_CAP_BYTES):
            raise ValueError(f"内存上限须在 1 字节 ~ {MAX_CAP_BYTES // (1024**3)} GiB 之间")
        valid_hot = {c["key"] for c in sample_catalog()}
        if hot_key not in valid_hot:
            raise ValueError(f"未知样例会话: {hot_key}")
        delay = self.config.step_delay_ms if step_delay_ms is None else int(step_delay_ms)
        if not (MIN_STEP_DELAY_MS <= delay <= MAX_STEP_DELAY_MS):
            raise ValueError(f"节奏须在 {MIN_STEP_DELAY_MS}~{MAX_STEP_DELAY_MS} ms 之间")
        job = EvictionJob(cap_bytes, hot_key, delay, self.config)
        with self._jobs_guard:
            self._jobs[job.id] = job
            self._jobs_order.append(job.id)
            while len(self._jobs_order) > MAX_JOBS_KEPT:
                old_id = self._jobs_order.pop(0)
                self._jobs.pop(old_id, None)
        thread = threading.Thread(target=self._worker, args=(job,),
                                  name=f"eviction-job-{job.id}", daemon=True)
        thread.start()
        return job

    def get_job(self, job_id: str) -> EvictionJob | None:
        with self._jobs_guard:
            return self._jobs.get(job_id)

    def recent_jobs(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._jobs_guard:
            ids = list(self._jobs_order[-limit:])
        return [self._jobs[i].snapshot() for i in reversed(ids) if i in self._jobs]

    # -- health / manual reset -----------------------------------------------
    def health(self) -> dict[str, Any]:
        started = time.monotonic()
        try:
            client = DrillClient(self.config.host, self.config.port)
            try:
                pong = client.ping()
                info = parse_info(client.command("INFO", "server"))
                mem = parse_info(client.command("INFO", "memory"))
                cfg = client.command("CONFIG", "GET", "maxmemory")
                maxmemory = 0
                if isinstance(cfg, list) and len(cfg) == 2:
                    maxmemory = int(cfg[1])
                policy_cfg = client.command("CONFIG", "GET", "maxmemory-policy")
                policy = policy_cfg[1].decode() if isinstance(policy_cfg, list) else "?"
                latency_ms = round((time.monotonic() - started) * 1000, 1)
                return {
                    "ok": pong == "PONG",
                    "host": self.config.host,
                    "port": self.config.port,
                    "redis_version": info.get("redis_version", "?"),
                    "maxmemory_bytes": maxmemory,
                    "maxmemory_policy": policy,
                    "used_memory_bytes": info_int(mem, "used_memory"),
                    "latency_ms": latency_ms,
                    "busy": self._run_lock.locked(),
                }
            finally:
                client.close()
        except DrillConnectionError as exc:
            return {"ok": False, "host": self.config.host, "port": self.config.port,
                    "error": str(exc), "busy": self._run_lock.locked()}

    def reset_redis(self) -> dict[str, Any]:
        """Clean the drill Redis outside a run (rejects while a job holds the lock)."""
        if not self._run_lock.acquire(blocking=False):
            return {"ok": False, "error": "已有试跑正在使用演练 Redis，请等其结束后再清理"}
        try:
            client = DrillClient(self.config.host, self.config.port)
            try:
                client.command("CONFIG", "SET", "maxmemory", "0")
                client.command("CONFIG", "SET", "maxmemory-policy", "noeviction")
                client.command("FLUSHALL")
                return {"ok": True}
            finally:
                client.close()
        except DrillConnectionError as exc:
            return {"ok": False, "error": str(exc)}
        finally:
            self._run_lock.release()

    def recommend(self) -> dict[str, Any]:
        """Measure the canonical seed footprint and suggest a cap in the
        calibrated pressure window.  Takes the run lock so the measurement
        never interleaves with a live job."""
        if not self._run_lock.acquire(blocking=False):
            return {"ok": False, "busy": True,
                    "error": "已有试跑正在使用演练 Redis，稍后再获取推荐上限"}
        probe_sub: DrillClient | None = None
        client: DrillClient | None = None
        try:
            client = DrillClient(self.config.host, self.config.port)
            client.ping()
            # Reset maxmemory to 0 BEFORE opening the subscriber: a previous
            # run may have left a tight cap under which even SUBSCRIBE gets an
            # OOM reply in Redis 8.
            self._reset_server(client)
            # Mirror the job's second (subscriber) connection so the measured
            # footprint includes its server-side client buffers.
            probe_sub = DrillClient(self.config.host, self.config.port)
            probe_sub.command("SUBSCRIBE", "__keyevent@0__:evicted")
            self._seed(client)
            time.sleep(SETTLE_S)
            mem = parse_info(client.command("INFO", "memory"))
            seed_used = info_int(mem, "used_memory")
            recommended = self.cap_for_seed(seed_used)
            self._safe_cleanup(client)
            return {
                "ok": True,
                "host": self.config.host,
                "port": self.config.port,
                "seed_used_bytes": seed_used,
                "recommended_cap_bytes": recommended,
                "recommended_cap_kib": recommended // 1024,
                "pressure_bytes": RECOMMEND_PRESSURE_BYTES,
            }
        except (DrillConnectionError, DrillCommandError) as exc:
            return {"ok": False, "error": str(exc)}
        finally:
            if probe_sub is not None:
                probe_sub.close()
            if client is not None:
                client.close()
            self._run_lock.release()

    @staticmethod
    def cap_for_seed(seed_used: int) -> int:
        """Cap = measured seed footprint + calibrated pressure window, rounded
        up to a 4 KiB boundary."""
        raw = seed_used + RECOMMEND_PRESSURE_BYTES
        return ((raw + RECOMMEND_ROUND_BYTES - 1) // RECOMMEND_ROUND_BYTES) * RECOMMEND_ROUND_BYTES

    @staticmethod
    def _suggest_cap(seed_used: int) -> int:
        return EvictionDrill.cap_for_seed(seed_used)

    # -- worker ---------------------------------------------------------------
    def _worker(self, job: EvictionJob) -> None:
        # Serialize all runs on the shared drill Redis.
        with self._run_lock:
            job.started_at_ms = int(time.time() * 1000)
            job.set_status("running")
            job.set_current(round=None, phase="prepare", index=0, total=0,
                            label="连接演练 Redis 并播种干净样例")
            try:
                self._execute(job)
            except Exception as exc:  # noqa: BLE001 - never let the thread die silently
                log.exception("eviction job %s failed", job.id)
                job.set_status("error", error_code="INTERNAL", error=f"试跑内部错误: {exc}")
                job.add_event({
                    "seq": 0, "round": None, "phase": "error", "kind": "error",
                    "ok": False, "title": f"试跑异常中止：{exc}",
                    "at_ms": int(time.time() * 1000),
                })

    def _connect(self) -> DrillClient:
        return DrillClient(self.config.host, self.config.port)

    def _reset_server(self, client: DrillClient) -> None:
        # maxmemory=0 first: a previous crashed run may have left a tiny cap
        # that makes even non-write commands fail with OOM.
        client.command("CONFIG", "SET", "maxmemory", "0")
        client.command("CONFIG", "SET", "maxmemory-policy", "noeviction")
        client.command("CONFIG", "SET", "maxmemory-samples", "10")
        client.command("CONFIG", "SET", "notify-keyspace-events", "Eex")
        client.command("FLUSHALL")

    def _seed(self, client: DrillClient) -> list[str]:
        seeded: list[str] = []
        for item in seed_spec():
            args = ["SET", item["key"], item["value"]]
            if item["ttl_s"] is not None:
                args += ["EX", str(item["ttl_s"])]
            client.command(*args)
            seeded.append(item["key"])
        return seeded

    def _execute(self, job: EvictionJob) -> None:
        params = job.params
        cap_bytes = int(params["cap_bytes"])
        hot_key = params["hot_key"]
        delay_s = int(params["step_delay_ms"]) / 1000.0

        try:
            client = self._connect()
            client.ping()
        except DrillConnectionError as exc:
            job.set_status("error", error_code="DRILL_REDIS_UNREACHABLE", error=str(exc))
            job.preflight = {"reachable": False, "error": str(exc)}
            return

        watcher: EvictionWatcher | None = None
        try:
            self._reset_server(client)
            watcher = EvictionWatcher(self.config.host, self.config.port)
            watcher.start()
            self._seed(client)
            time.sleep(SETTLE_S)
            mem = parse_info(client.command("INFO", "memory"))
            seed_used = info_int(mem, "used_memory")
            dataset = info_int(mem, "used_memory_dataset")
            startup = info_int(mem, "used_memory_startup")
            job.preflight = {
                "reachable": True,
                "seed_used_bytes": seed_used,
                "seed_dataset_bytes": dataset,
                "redis_startup_bytes": startup,
                "cap_bytes": cap_bytes,
                "fits_initial_data": cap_bytes >= seed_used,
            }
            if cap_bytes < seed_used:
                suggested = self._suggest_cap(seed_used)
                job.preflight["suggested_cap_bytes"] = suggested
                job.preflight["suggested_cap_kib"] = suggested // 1024
                job.set_status(
                    "error",
                    error_code="CAP_TOO_SMALL",
                    error=(
                        f"上限 {cap_bytes/1024:.1f} KiB 装不下初始样例：播种后演练 Redis "
                        f"已用 {seed_used/1024:.1f} KiB（进程基线约 {startup/1024:.1f} KiB、"
                        f"样例数据约 {dataset/1024:.1f} KiB）。请把内存上限调高到至少 "
                        f"{seed_used/1024:.0f} KiB，推荐 {suggested/1024:.0f} KiB 后重跑。"
                    ),
                )
                job.add_event({
                    "seq": 0, "round": None, "phase": "preflight", "kind": "reject-cap",
                    "ok": False,
                    "title": f"上限过小被预检拒绝：{job.error}",
                    "at_ms": int(time.time() * 1000),
                })
                self._safe_cleanup(client)
                return

            # Both rounds share the job's watcher; slice its events per round.
            incomplete = False
            for policy in POLICIES:
                watch_index = len(watcher.events())
                round_result = self._run_round(
                    job=job, client=client, watcher=watcher, policy=policy,
                    cap_bytes=cap_bytes, hot_key=hot_key, delay_s=delay_s,
                    watch_index=watch_index,
                )
                job.add_round(round_result)
                if round_result["status"] == "incomplete":
                    incomplete = True
                    # The connection may be gone; try one fresh connection so a
                    # quickly recovered Redis can still run the other round.
                    client.close()
                    try:
                        client = self._connect()
                        client.ping()
                        self._reset_server(client)
                        watcher.stop()
                        watcher = EvictionWatcher(self.config.host, self.config.port)
                        watcher.start()
                        round_result["recovery"] = "连接已重建，后续轮次继续"
                    except DrillConnectionError as exc:
                        for remaining in POLICIES[POLICIES.index(policy) + 1:]:
                            skipped = self._incomplete_round(
                                remaining, cap_bytes,
                                f"演练 Redis 不可达，本轮未执行：{exc}",
                            )
                            job.add_round(skipped)
                        break
            job.comparison = build_comparison(job.rounds, cap_bytes, hot_key)
            job.set_status("incomplete" if incomplete or
                          any(r["status"] == "incomplete" for r in job.rounds)
                          else "completed")
        finally:
            if watcher is not None:
                watcher.stop()
            client.close()

    def _safe_cleanup(self, client: DrillClient) -> None:
        try:
            client.command("CONFIG", "SET", "maxmemory", "0")
            client.command("FLUSHALL")
        except DrillConnectionError:
            pass

    # -- one policy round -----------------------------------------------------
    def _run_round(self, *, job: EvictionJob, client: DrillClient,
                   watcher: EvictionWatcher, policy: str, cap_bytes: int,
                   hot_key: str, delay_s: float, watch_index: int) -> dict[str, Any]:
        started = time.monotonic()
        round_no = POLICIES.index(policy) + 1
        total_steps = len(build_script(hot_key)) + 2  # seed + heat snapshot
        result: dict[str, Any] = {
            "policy": policy,
            "round_no": round_no,
            "status": "running",
            "cap_bytes": cap_bytes,
            "hot_key": hot_key,
            "started_at_ms": int(time.time() * 1000),
            "steps_total": total_steps,
            "events": [],
            "evicted": [],
            "rejected_writes": [],
            "seed_keys": [],
            "seed_ttl_keys": [],
            "seed_no_ttl_keys": [],
            "error": None,
        }

        def emit(event: dict[str, Any]) -> None:
            event.setdefault("round", policy)
            event.setdefault("at_ms", int(time.time() * 1000))
            result["events"].append(event)
            job.add_event(event)

        try:
            # Each round starts from the identical clean batch.
            self._reset_server(client)
            seeded = self._seed(client)
            result["seed_keys"] = seeded
            result["seed_ttl_keys"] = [k for k in seeded if k.startswith("sess:")]
            result["seed_no_ttl_keys"] = [k for k in seeded if k.startswith("acct:")]
            time.sleep(SETTLE_S)
            mem0 = parse_info(client.command("INFO", "memory"))
            stats0 = parse_info(client.command("INFO", "stats"))
            seed_used = info_int(mem0, "used_memory")

            client.command("CONFIG", "SET", "maxmemory-policy", policy)
            client.command("CONFIG", "SET", "maxmemory", str(cap_bytes))

            emit({
                "seq": 0, "phase": "seed", "kind": "seed", "ok": True,
                "title": (f"播种同一批初始样例：{len(result['seed_ttl_keys'])} 个带 TTL 会话"
                          f"（TTL {SESSION_TTL_S}s）+ {len(result['seed_no_ttl_keys'])} 个无 TTL 账号索引；"
                          f"播种后 used_memory={seed_used} B"),
                "used_memory": seed_used, "maxmemory": cap_bytes,
                "seed_ttl_count": len(result["seed_ttl_keys"]),
                "seed_no_ttl_count": len(result["seed_no_ttl_keys"]),
            })

            script = build_script(hot_key)
            access_steps = [s for s in script if s["phase"] == "access"]
            write_steps = [s for s in script if s["phase"] == "write"]
            present: set[str] = set(seeded)
            last_step_of_key: dict[str, int] = {}
            evicted_order: list[dict[str, Any]] = []
            rejected: list[dict[str, Any]] = []

            def run_step(step: dict[str, Any], seq: int) -> None:
                job.set_current(round=policy, phase=step["phase"], index=seq,
                                total=len(script), label=step["title"])
                event: dict[str, Any] = {
                    "seq": seq,
                    "phase": step["phase"],
                    "kind": step["kind"],
                    "key": step.get("key"),
                    "command": step["command"],
                    "title": step["title"],
                    "ok": True,
                    "reply": "",
                    "evicted": [],
                    "rejected": None,
                }
                if step["phase"] == "access":
                    key = step["key"]
                    try:
                        reply = client.command(*step["op"])
                    except DrillCommandError as exc:
                        # GETs should not hit OOM rejection, but record honestly.
                        event["ok"] = False
                        event["reply"] = f"错误: {exc.message}"
                    else:
                        last_step_of_key[key] = seq
                        event["reply"] = "命中（刷新 LRU 热度）" if reply is not None else "未命中（键已不存在）"
                        if reply is None:
                            event["ok"] = False
                else:
                    try:
                        client.command(*step["op"])
                        event["reply"] = "OK（写入成功）"
                    except DrillCommandError as exc:
                        if exc.is_oom:
                            event["ok"] = False
                            event["reply"] = "OOM 拒绝写入"
                            rejected.append({
                                "step": seq, "key": step["key"],
                                "command": step["command"], "error": exc.message,
                            })
                            event["rejected"] = {
                                "key": step["key"], "command": step["command"],
                                "error": exc.message,
                            }
                        else:
                            event["ok"] = False
                            event["reply"] = f"Redis 错误: {exc.message}"
                            rejected.append({
                                "step": seq, "key": step["key"],
                                "command": step["command"], "error": exc.message,
                            })

                # Inventory diff: every key missing since the previous step is
                # an actual eviction (nothing else deletes keys; TTLs are 2h).
                raw_keys = client.command("KEYS", "*")
                after = {k.decode("utf-8", "replace") for k in raw_keys}
                info = parse_info(client.command("INFO"))
                evicted_now = sorted(present - after)
                if evicted_now:
                    event["evicted"] = evicted_now
                    for key in evicted_now:
                        evicted_order.append({
                            "key": key, "at_step": seq, "phase": step["phase"],
                            "kind": ("no-ttl-index" if key.startswith("acct:")
                                     else "ttl-session"),
                        })
                present_update = after
                present.clear()
                present.update(present_update)
                event["used_memory"] = info_int(info, "used_memory")
                event["maxmemory"] = cap_bytes
                event["evicted_counter"] = info_int(info, "evicted_keys")
                emit(event)
                if delay_s:
                    time.sleep(delay_s)

            # -- phase 1: identical access sequence (builds the heat order) ----
            seq = 0
            for step in access_steps:
                seq += 1
                run_step(step, seq)

            # -- heat snapshot immediately after access, before any new writes --
            heat_rows: list[dict[str, Any]] = []
            for key in result["seed_keys"]:
                idle = client.command("OBJECT", "IDLETIME", key)
                heat_rows.append({
                    "key": key,
                    "kind": "no-ttl-index" if key.startswith("acct:") else "ttl-session",
                    "last_access_step": last_step_of_key.get(key),
                    "idletime_s": int(idle) if isinstance(idle, int) else None,
                })
            # Authoritative heat order = last access step in the shared script
            # (the selected hot sample is last); idletime is the Redis-side
            # approximate LRU evidence.
            heat_rows.sort(key=lambda r: (r["last_access_step"] is None,
                                           -(r["last_access_step"] or 0)))
            emit({
                "seq": seq, "phase": "heat", "kind": "heat", "ok": True,
                "title": "访问阶段结束 · 热度快照：按脚本最近访问序号排序（附 Redis OBJECT IDLETIME）",
                "heat": heat_rows,
            })

            # -- phase 2: identical ordered new writes -------------------------
            for step in write_steps:
                seq += 1
                run_step(step, seq)

            # -- final inventory reconciliation --------------------------------
            # Commands after the last write (OBJECT/INFO/KEYS) also run Redis'
            # eviction hook; collect any keys that disappeared after the last
            # script step so the ledger matches the server counter exactly.
            def reconcile(prev: set[str], event_seq: int, title: str) -> set[str]:
                raw = client.command("KEYS", "*")
                now = {k.decode("utf-8", "replace") for k in raw}
                tail = sorted(prev - now)
                if tail:
                    for key in tail:
                        evicted_order.append({
                            "key": key, "at_step": event_seq, "phase": "final",
                            "kind": "no-ttl-index" if key.startswith("acct:")
                                     else "ttl-session",
                        })
                    emit({
                        "seq": event_seq, "phase": "final", "kind": "reconcile",
                        "ok": True, "title": title, "evicted": tail,
                        "used_memory": info_int(parse_info(client.command("INFO", "memory")),
                                               "used_memory"),
                        "maxmemory": cap_bytes,
                    })
                return now

            present = reconcile(present, seq + 1,
                               "收尾核对：统计命令期间 Redis 继续淘汰的键")

            final_heat: list[dict[str, Any]] = []
            for key in sorted(present):
                try:
                    idle = client.command("OBJECT", "IDLETIME", key)
                    final_heat.append({
                        "key": key,
                        "kind": "no-ttl-index" if key.startswith("acct:") else "ttl-session",
                        "idletime_s": int(idle) if isinstance(idle, int) else None,
                    })
                except DrillCommandError:
                    pass
            # OBJECT calls above run the eviction hook too; reconcile once more.
            present = reconcile(present, seq + 2,
                                "最终核对：生成热度表时补记的淘汰键")
            final_keys = sorted(present)
            final_heat.sort(key=lambda r: r["idletime_s"] if r["idletime_s"] is not None else 1 << 30)

            # Collect counters and subscriber events only after every command
            # (and its eviction hook) has finished; give the watcher thread a
            # moment to drain the pub/sub queue.
            time.sleep(0.05)
            stats1 = parse_info(client.command("INFO", "stats"))
            mem_end_info = parse_info(client.command("INFO", "memory"))
            watch_events = watcher.events()[watch_index:]
            sub_evicted = [e["key"] for e in watch_events if e["kind"] == "evicted"]
            sub_expired = [e["key"] for e in watch_events if e["kind"] == "expired"]

            result.update({
                "status": "completed",
                "duration_ms": round((time.monotonic() - started) * 1000),
                "seed_used_bytes": seed_used,
                "evicted": evicted_order,
                "evicted_count": len(evicted_order),
                "evicted_ttl": [e["key"] for e in evicted_order if e["kind"] == "ttl-session"],
                "evicted_no_ttl": [e["key"] for e in evicted_order if e["kind"] == "no-ttl-index"],
                "no_ttl_evicted_count": sum(1 for e in evicted_order if e["kind"] == "no-ttl-index"),
                "rejected_writes": rejected,
                "rejected_count": len(rejected),
                "surviving_keys": final_keys,
                "surviving_ttl_count": sum(1 for k in final_keys if k.startswith("sess:")),
                "surviving_no_ttl_keys": [k for k in final_keys if k.startswith("acct:")],
                "surviving_no_ttl_count": sum(1 for k in final_keys if k.startswith("acct:")),
                "final_heat": final_heat,
                "heat_snapshot": heat_rows,
                "counter_delta": {
                    "evicted_keys": info_int(stats1, "evicted_keys") - info_int(stats0, "evicted_keys"),
                    "expired_keys": info_int(stats1, "expired_keys") - info_int(stats0, "expired_keys"),
                    "total_error_replies": info_int(stats1, "total_error_replies")
                                           - info_int(stats0, "total_error_replies"),
                },
                "subscriber_evicted": sub_evicted,
                "subscriber_expired": sub_expired,
                "natural_expired": sub_expired,
                "used_memory_end": info_int(mem_end_info, "used_memory"),
                "finished_at_ms": int(time.time() * 1000),
            })
            return result
        except DrillConnectionError as exc:
            log.warning("round %s interrupted: %s", policy, exc)
            result["status"] = "incomplete"
            result["error"] = str(exc)
            result["duration_ms"] = round((time.monotonic() - started) * 1000)
            result["finished_at_ms"] = int(time.time() * 1000)
            emit({
                "seq": len(result["events"]) + 1, "phase": "error", "kind": "error",
                "ok": False,
                "title": f"演练 Redis 连接中断，{policy} 轮未完成：{exc}",
                "at_ms": int(time.time() * 1000),
            })
            return result

    @staticmethod
    def _incomplete_round(policy: str, cap_bytes: int, error: str) -> dict[str, Any]:
        return {
            "policy": policy,
            "round_no": POLICIES.index(policy) + 1,
            "status": "incomplete",
            "cap_bytes": cap_bytes,
            "started_at_ms": None,
            "finished_at_ms": int(time.time() * 1000),
            "duration_ms": 0,
            "events": [],
            "evicted": [],
            "rejected_writes": [],
            "seed_keys": [],
            "seed_ttl_keys": [],
            "seed_no_ttl_keys": [],
            "error": error,
            "evicted_count": 0,
            "evicted_ttl": [],
            "evicted_no_ttl": [],
            "no_ttl_evicted_count": 0,
            "rejected_count": 0,
            "surviving_keys": [],
            "surviving_ttl_count": 0,
            "surviving_no_ttl_keys": [],
            "surviving_no_ttl_count": 0,
            "final_heat": [],
            "heat_snapshot": [],
            "counter_delta": {},
            "subscriber_evicted": [],
            "subscriber_expired": [],
            "natural_expired": [],
        }


def build_comparison(rounds: list[dict[str, Any]], cap_bytes: int,
                     hot_key: str) -> dict[str, Any]:
    by_policy = {r["policy"]: r for r in rounds}
    notes: list[str] = []
    for policy in POLICIES:
        r = by_policy.get(policy)
        if r is None:
            continue
        if r["status"] == "incomplete":
            notes.append(f"{policy} 轮未完成（{r.get('error') or '连接中断'}），不参与差异对比；"
                         "恢复演练 Redis 后可从干净样例重跑。")
            continue
        notes.append(
            f"{policy}：上限 {cap_bytes/1024:.0f} KiB、热样例 {hot_key}；"
            f"实际淘汰 {r['evicted_count']} 键（带 TTL 会话 {len(r['evicted_ttl'])}、"
            f"无 TTL 账号索引 {r['no_ttl_evicted_count']}），OOM 拒写 {r['rejected_count']} 次，"
            f"自然到期 {len(r['natural_expired'])} 键。"
        )
    a = by_policy.get("allkeys-lru")
    v = by_policy.get("volatile-lru")
    if a and v and a.get("status") == "completed" and v.get("status") == "completed":
        if a["no_ttl_evicted_count"] > 0 and v["no_ttl_evicted_count"] == 0:
            notes.append(
                "策略差异成立：allkeys-lru 把无 TTL 的账号会话索引也按 LRU 淘汰；"
                f"volatile-lru 只在带 TTL 的会话键中选受害者，本轮成功写入并存活的 "
                f"{v['surviving_no_ttl_count']} 个无 TTL 账号索引（含初始 4 个）无一被淘汰。"
            )
        elif a["no_ttl_evicted_count"] == 0:
            notes.append(
                "本轮上限较宽松或热度分布使 allkeys-lru 也未轮到账号索引被淘汰；"
                "可调低上限（不得低于初始占用）后重跑以观察账号索引被淘汰。"
            )
        if v["rejected_count"] > a["rejected_count"]:
            notes.append(
                f"volatile-lru 候选池更小，出现 {v['rejected_count']} 次 OOM 拒写，"
                f"多于 allkeys-lru 的 {a['rejected_count']} 次。"
            )
        elif v["rejected_count"] == 0 and a["rejected_count"] == 0:
            notes.append("两轮写入均被容量接纳（淘汰腾出了空间），没有 OOM 拒写。")
    return {"notes": notes, "policies": list(POLICIES)}
