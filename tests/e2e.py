"""End-to-end checks against a running demo (local_up.sh or docker compose).

Run:  python3 tests/e2e.py [base_url]

Scenario:
  1. baseline batch GET: all keys straight to the source
  2. migrate only the first sample key -> the moved key's read is ASKed to the
     target with ASKING+GET on the same connection, and the slot map is unchanged
  3. commit -> reads are MOVED once, then go straight to the new owner; keys
     that were never migrated are dropped from the source at commit
  4. timeout: a paused node makes the batch exceed its budget; timeouts are
     reported separately from missing keys
  5. reset restores the pre-migration state
"""

from __future__ import annotations

import json
import sys
import time
import urllib.request

sys.path.insert(0, __file__.rsplit("/", 2)[0])
from app.resp import NodeConnection  # noqa: E402

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"
MISSING_KEY = "{account}:not-a-real-key"

failures: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {name}" + (f"  ({detail})" if detail else ""))
    if not condition:
        failures.append(name)


def api(path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST" if body is not None else "GET",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def read(keys: list[str], timeout_ms: int = 1500) -> dict:
    return api("/api/read", {"keys": keys, "timeout_ms": timeout_ms})


def by_key(payload: dict) -> dict[str, dict]:
    return {r["key"]: r for r in payload["results"]}


def main() -> int:
    status = api("/api/status")
    slot = status["slot"]
    source = status["nodes"][status["source"]]
    target = status["nodes"][status["target"]]
    keys = status["sample_keys"]
    sample = [keys[0], keys[1], MISSING_KEY]
    print(f"slot={slot} source={source} target={target} keys={keys}")

    # -- reset first so the scenario is repeatable -------------------------
    reset = api("/api/reset", {})
    check("reset ok", reset["ok"], reset.get("error", ""))
    check("phase idle after reset", reset["status"]["phase"] == "idle")

    # -- 1. baseline -------------------------------------------------------
    baseline = read(sample)
    rows = by_key(baseline)
    check("baseline: 2 hits + 1 miss",
          baseline["summary"]["hit"] == 2 and baseline["summary"]["miss"] == 1,
          json.dumps(baseline["summary"]))
    check("baseline: no redirects, one connection per key",
          all(r["hops"] == [] for r in baseline["results"])
          and baseline["summary"]["connections"] == len(sample),
          str(baseline["summary"]["connections"]))
    check("baseline: missing key reported as miss, not error/timeout",
          rows[MISSING_KEY]["status"] == "miss" and rows[MISSING_KEY]["value"] is None)

    # -- 2. migrate exactly one key, reads must be ASKed -------------------
    migrate = api("/api/migrate-next", {})
    check("migrate only the first key", migrate["ok"] and migrate["migrated"] == keys[0],
          str(migrate.get("error", "")))
    check("second key still unmoved", keys[1] not in migrate["status"]["copied"])

    during = read(sample)
    rows = by_key(during)
    moved_key = rows[keys[0]]
    unmoved_key = rows[keys[1]]
    check("during move: moved key answered via ASK on target",
          moved_key["status"] == "hit"
          and [h.split()[0] for h in moved_key["hops"]] == ["ASK", "ASKING"]
          and moved_key["served_by"] == target,
          str(moved_key["hops"]))
    check("during move: unmoved key stays local on source (key still there)",
          unmoved_key["status"] == "hit"
          and unmoved_key["hops"] == []
          and unmoved_key["served_by"] == source,
          str(unmoved_key["hops"]))
    check("during move: moved key used 2 connections, unmoved key 1",
          moved_key["connections"] == 2 and unmoved_key["connections"] == 1,
          f"{moved_key['connections']}/{unmoved_key['connections']}")
    check("during move: slot map unchanged (still source)",
          during["status"]["owner"] == during["status"]["source"],
          during["status"]["owner"])
    check("during move: ASK did not become MOVED",
          all("MOVED" not in " ".join(r["hops"]) for r in during["results"]))
    check("during move: missing key is a miss, not a timeout",
          rows[MISSING_KEY]["status"] == "miss")

    # -- 3. commit, then MOVED once then direct ---------------------------
    commit = api("/api/commit-slot", {})
    check("commit ok", commit["ok"], str(commit.get("error", "")))
    check("commit dropped the never-migrated key",
          commit.get("dropped") == [keys[1]], str(commit.get("dropped")))
    check("phase committed", commit["status"]["phase"] == "committed")

    after = read(sample)
    rows = by_key(after)
    check("after commit: every key redirected with MOVED",
          all([h.split()[0] for h in r["hops"]] == ["MOVED"] for r in after["results"]),
          json.dumps([r["hops"] for r in after["results"]]))
    check("after commit: values read from new owner",
          all(r["served_by"] == target for r in after["results"]))
    check("after commit: unmoved key now simply missing on new owner",
          rows[keys[1]]["status"] == "miss" and rows[keys[1]]["value"] is None)
    check("after commit: MOVED updated the client slot map",
          after["status"]["owner"] == after["status"]["target"],
          after["status"]["owner"])

    second = read(sample)
    check("second read after commit is direct (no redirect)",
          all(r["hops"] == [] for r in second["results"])
          and second["summary"]["connections"] == len(sample),
          json.dumps(second["summary"]))
    # Redis reports only the first redirect for a given read, so a fresh read
    # in the committed phase must be a MOVED, then the map-based read is direct.
    view = api("/api/cluster")
    check("after commit: all three nodes report the target as slot owner",
          all(n.get("owner_addr") == target for n in view["nodes"].values()),
          json.dumps({k: v.get("owner_addr") for k, v in view["nodes"].items()}))

    # -- 4. timeout vs missing ---------------------------------------------
    # Pause the owner so client reads block longer than the budget.
    host, port = after["status"]["nodes"][after["status"]["owner"]].rsplit(":", 1)
    conn = NodeConnection(host, int(port), time.monotonic() + 2.0)
    paused = conn.command("CLIENT", "PAUSE", 4000)
    conn.close()
    check("pause armed", paused == "OK", str(paused))
    short = read([keys[0], MISSING_KEY], timeout_ms=200)
    check("timeout: reported separately from miss",
          short["summary"]["timeout"] == 2 and short["summary"]["miss"] == 0,
          json.dumps(short["summary"]))
    check("timeout: total elapsed within ~budget+slack",
          short["summary"]["elapsed_ms"] < 1000,
          f"{short['summary']['elapsed_ms']} ms vs budget {short['summary']['timeout_ms']}")
    # wait out the pause, confirm the same keys read fine again
    time.sleep(4.0)
    healthy = read([keys[0], MISSING_KEY])
    rows = by_key(healthy)
    check("after timeout window: hit again",
          rows[keys[0]]["status"] == "hit", rows[keys[0]]["status"])

    # -- 5. reset ----------------------------------------------------------
    reset = api("/api/reset", {})
    check("reset back to source-owned, idle", reset["ok"] and reset["status"]["phase"] == "idle"
          and reset["status"]["owner"] == reset["status"]["source"], json.dumps(reset["status"])[:200])
    final = read([keys[0], keys[1]])
    check("after reset: both seeded keys hit on source",
          all(r["status"] == "hit" and r["hops"] == [] for r in final["results"]))

    print()
    if failures:
        print(f"{len(failures)} FAILURE(S): {failures}")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
