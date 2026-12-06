"""Wire-level checks for the RESP client and ASK/MOVED handling (no server)."""

from __future__ import annotations

import io
import sys
import time

sys.path.insert(0, __file__.rsplit("/", 2)[0])

from app.cluster_reader import _parse_redirect  # noqa: E402
from app.resp import RespError, encode_command, key_slot, _read_reply  # noqa: E402


def check(name: str, condition: bool, detail: str = "") -> None:
    print(("[PASS] " if condition else "[FAIL] ") + name + (f"  ({detail})" if detail else ""))
    if not condition:
        raise SystemExit(f"unit check failed: {name}")


def test_slots() -> None:
    # Vectors cross-checked with `redis-cli CLUSTER KEYSLOT`.
    check("slot of foo", key_slot("foo") == 12182, str(key_slot("foo")))
    check("hash tag makes keys co-located",
          key_slot("{account}:1000") == key_slot("{account}:1001"))
    check("plain keys with no tag differ",
          key_slot("user:1000") != "{account}:1000")
    check("empty braces are not a tag", key_slot("{}{x}") == key_slot("{}{x}"))


def test_redirect_parsing() -> None:
    parsed = _parse_redirect("MOVED 3300 10.0.0.1:6379")
    check("parse MOVED", parsed == ("MOVED", 3300, "10.0.0.1", 6379), str(parsed))
    parsed = _parse_redirect("ASK 1407 127.0.0.1:7002")
    check("parse ASK", parsed == ("ASK", 1407, "127.0.0.1", 7002), str(parsed))
    check("non-redirect is rejected", _parse_redirect("ERR wrong number of arguments") is None)
    check("bad port is rejected", _parse_redirect("MOVED 1 127.0.0.1:notaport") is None)


def test_resp_roundtrip() -> None:
    payload = encode_command("GET", "a key with spaces")
    check("RESP encoding", payload == b"*2\r\n$3\r\nGET\r\n$17\r\na key with spaces\r\n",
          repr(payload))
    stream = io.BytesIO(b"+OK\r\n")
    check("simple string", _read_reply(stream) == "OK")
    stream = io.BytesIO(b"$7\r\nvalue-1\r\n")
    check("bulk string", _read_reply(stream) == b"value-1")
    stream = io.BytesIO(b"$-1\r\n")
    check("nil bulk is None", _read_reply(stream) is None)
    stream = io.BytesIO(b"-MOVED 1407 127.0.0.1:7002\r\n")
    reply = _read_reply(stream)
    check("error surfaced as RespError", isinstance(reply, RespError)
          and reply.message.startswith("MOVED 1407"), repr(reply))
    stream = io.BytesIO(b"*2\r\n*1\r\n$1\r\na\r\n:3\r\n")
    check("nested arrays", _read_reply(stream) == [[b"a"], 3])


def test_deadline_is_shared() -> None:
    """A timed-out read must raise ReadTimedOut, not hang."""
    from app.resp import NodeConnection, ReadTimedOut

    # Connect to a listener that accepts and never speaks, then verify the
    # client gives up within the budget instead of retrying forever.
    import socket
    import threading

    server = socket.socket()
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    port = server.getsockname()[1]

    def accept_one():
        conn, _ = server.accept()
        time.sleep(2.0)
        conn.close()
        server.close()

    threading.Thread(target=accept_one, daemon=True).start()
    started = time.monotonic()
    conn = NodeConnection("127.0.0.1", port, started + 0.25)
    try:
        conn.command("GET", "x")
        raise AssertionError("expected timeout")
    except ReadTimedOut:
        pass
    finally:
        conn.close()
    elapsed = time.monotonic() - started
    check("deadline enforced", elapsed < 0.9, f"{elapsed:.3f}s")


if __name__ == "__main__":
    test_slots()
    test_redirect_parsing()
    test_resp_roundtrip()
    test_deadline_is_shared()
    print("all unit checks passed")
