"""Cluster slot map + a GET client that follows ASK/MOVED within one deadline.

The client never uses redis-py's cluster class: the point is to show the redirect
handling on the wire and to follow an *ASK* by sending `ASKING` and the original
`GET` back to back on the same target connection, without touching the slot map.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from .resp import (
    NodeConnection,
    ProtocolError,
    ReadTimedOut,
    RespError,
    key_slot,
)


class NodeError(Exception):
    """A structural / topology problem (not a per-key read timeout)."""


@dataclass
class SlotMap:
    """Thread-safe view of which node owns a slot."""

    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _slots: dict[int, str] = field(default_factory=dict, repr=False)

    def owner(self, slot: int) -> str | None:
        with self._lock:
            return self._slots.get(slot)

    def set_owner(self, slot: int, node_id: str) -> None:
        with self._lock:
            self._slots[slot] = node_id


@dataclass
class GetResult:
    key: str
    slot: int
    status: str  # "hit" | "miss" | "timeout" | "error"
    value: str | None = None
    error: str | None = None
    hops: list[str] = field(default_factory=list)
    connections: int = 0
    served_by: str | None = None

    def to_dict(self) -> dict:
        return {
            "key": self.key,
            "slot": self.slot,
            "status": self.status,
            "value": self.value,
            "error": self.error,
            "hops": self.hops,
            "connections": self.connections,
            "served_by": self.served_by,
        }


class ClusterReader:
    def __init__(self, seed_nodes: list[tuple[str, int]], connect_timeout: float = 2.0):
        if not seed_nodes:
            raise ValueError("at least one seed node is required")
        self.seed_nodes = list(seed_nodes)
        self.connect_timeout = connect_timeout
        self.slot_map = SlotMap()
        self.addrs: dict[str, tuple[str, int]] = {}
        # Maps an address (host:port, possibly a container IP reported by
        # CLUSTER SLOTS) to the node id we know it by.
        self.id_by_addr: dict[tuple[str, int], str] = {}
        self._topology_lock = threading.Lock()
        self.refresh_from_cluster()

    # -- topology ----------------------------------------------------------
    def raw_command(self, node: tuple[str, int], *args) -> object:
        """One command on a fresh connection to a specific node.

        Tests use this to see ASK/MOVED verbatim instead of following them.
        """
        conn = NodeConnection(node[0], node[1], time.monotonic() + self.connect_timeout)
        try:
            return conn.command(*args)
        finally:
            conn.close()

    def refresh_from_cluster(self) -> None:
        with self._topology_lock:
            last_error = "no seed node reachable"
            for host, port in self.seed_nodes:
                try:
                    conn = NodeConnection(host, port, time.monotonic() + self.connect_timeout)
                except (OSError, ReadTimedOut, ProtocolError) as exc:
                    last_error = str(exc)
                    continue
                try:
                    reply = conn.command("CLUSTER", "SLOTS")
                except (ProtocolError, ReadTimedOut, OSError) as exc:
                    last_error = str(exc)
                    conn.close()
                    continue
                conn.close()
                if not isinstance(reply, list):
                    last_error = "unexpected CLUSTER SLOTS reply"
                    continue
                self._apply_cluster_slots(reply, host)
                return
            raise NodeError(f"could not read CLUSTER SLOTS: {last_error}")

    def _apply_cluster_slots(self, reply: list, seed_host: str) -> None:
        owners: dict[int, str] = {}
        for entry in reply:
            if not isinstance(entry, list) or len(entry) < 3:
                continue
            master = entry[2]
            if not isinstance(master, list) or len(master) < 3:
                continue
            ip_raw, port_raw, node_id_raw = master[0], master[1], master[2]
            if not isinstance(node_id_raw, bytes):
                continue
            node_id = node_id_raw.decode()
            ip = ip_raw.decode() if isinstance(ip_raw, bytes) else str(ip_raw)
            if ip in ("", "?"):
                ip = seed_host
            addr = (ip, int(port_raw))
            self.addrs[node_id] = addr
            self.id_by_addr[addr] = node_id
            for slot in range(int(entry[0]), int(entry[1]) + 1):
                owners[slot] = node_id
        for slot, node_id in owners.items():
            self.slot_map.set_owner(slot, node_id)

    def _address_id(self, host: str, port: int) -> str:
        return self.id_by_addr.get((host, port), f"{host}:{port}")

    def owner_id(self, slot: int) -> str | None:
        return self.slot_map.owner(slot)

    def address_of(self, node_id: str) -> tuple[str, int] | None:
        return self.addrs.get(node_id)

    # -- redirect-aware GET ------------------------------------------------
    def masked_get(self, key: str, timeout_s: float) -> GetResult:
        """GET one key, following ASK/MOVED, all under one wall-clock budget."""
        deadline = time.monotonic() + timeout_s
        slot = key_slot(key)
        hops: list[str] = []
        connections = 0
        asking = False

        owner = self.slot_map.owner(slot)
        if owner is None:
            try:
                self.refresh_from_cluster()
            except NodeError as exc:
                return GetResult(key, slot, "error", error=str(exc))
            owner = self.slot_map.owner(slot)
        if owner is None:
            return GetResult(key, slot, "error", error="slot owner unknown")
        addr = self.address_of(owner)
        if addr is None:
            return GetResult(key, slot, "error", error=f"unknown owner {owner!r}")
        host, port = addr

        conn: NodeConnection | None = None
        try:
            while True:
                if conn is None:
                    conn = NodeConnection(host, port, deadline)
                    connections += 1
                if asking:
                    # ASKING and the original GET go out in one write on
                    # this same connection, exactly as required.
                    asking = False
                    ask_reply, reply = conn.commands(
                        ("ASKING",), ("GET", key)
                    )
                    hops.append(f"ASKING {host}:{port}")
                    if isinstance(ask_reply, RespError):
                        raise NodeError(f"ASKING rejected: {ask_reply.message}")
                else:
                    reply = conn.command("GET", key)
                if not isinstance(reply, RespError):
                    return self._finish(key, slot, reply, hops, connections, host, port)

                redirect = _parse_redirect(reply.message)
                if redirect is None:
                    raise NodeError(f"unexpected error reply: {reply.message}")
                kind, new_slot, new_host, new_port = redirect
                hops.append(f"{kind} {host}:{port}")

                if kind == "MOVED":
                    # Ownership changed for good: update the map and reconnect.
                    if new_slot != slot:
                        raise NodeError(
                            f"MOVED for slot {new_slot} while reading key in slot {slot}"
                        )
                    self.slot_map.set_owner(new_slot, self._address_id(new_host, new_port))
                    conn.close()
                    conn = None
                    host, port = new_host, new_port
                else:  # ASK
                    # Importing node only; ownership stays where it was.
                    if new_slot != slot:
                        raise NodeError(
                            f"ASK for slot {new_slot} while reading key in slot {slot}"
                        )
                    conn.close()
                    conn = None
                    host, port = new_host, new_port
                    asking = True
        except ReadTimedOut:
            return GetResult(key, slot, "timeout", hops=hops, connections=connections)
        except (OSError, ProtocolError, NodeError) as exc:
            return GetResult(key, slot, "error", error=str(exc), hops=hops, connections=connections)
        finally:
            if conn is not None:
                conn.close()

    @staticmethod
    def _finish(key, slot, reply, hops, connections, host, port) -> GetResult:
        served_by = f"{host}:{port}"
        if reply is None:
            return GetResult(key, slot, "miss", hops=hops, connections=connections, served_by=served_by)
        value = reply.decode("utf-8", "replace") if isinstance(reply, bytes) else str(reply)
        return GetResult(key, slot, "hit", value=value, hops=hops, connections=connections, served_by=served_by)


def _parse_redirect(message: str) -> tuple[str, int, str, int] | None:
    """Parse 'ASK 3300 10.0.0.4:6379' / 'MOVED 3300 10.0.0.1:6379'."""
    parts = message.split()
    if len(parts) != 3 or parts[0] not in ("ASK", "MOVED"):
        return None
    try:
        slot = int(parts[1])
    except ValueError:
        return None
    host, sep, port = parts[2].rpartition(":")
    if not sep or not host:
        return None
    try:
        return parts[0], slot, host, int(port)
    except ValueError:
        return None
