"""Environment-driven configuration for the cluster migration demo."""

from __future__ import annotations

import os
from dataclasses import dataclass

from .resp import key_slot


def _parse_nodes(raw: str) -> dict[str, tuple[str, int]]:
    nodes: dict[str, tuple[str, int]] = {}
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        name, sep, address = item.partition("=")
        if not sep:
            name, _, address = "node%d" % (len(nodes) + 1), item
            sep = "="
            del sep
        host, port = address.rsplit(":", 1)
        nodes[name] = (host, int(port))
    if not nodes:
        raise RuntimeError("REDIS_NODES must list at least one node")
    return nodes


@dataclass(frozen=True)
class Config:
    nodes: dict[str, tuple[str, int]]
    source: str
    target: str
    slot: int
    sample_keys: tuple[str, ...]
    read_timeout_s: float
    connect_timeout_s: float
    max_batch: int

    def addresses(self) -> list[tuple[str, int]]:
        return list(self.nodes.values())


def load_config() -> Config:
    nodes = _parse_nodes(
        os.environ.get(
            "REDIS_NODES",
            "node1=127.0.0.1:7001,node2=127.0.0.1:7002,node3=127.0.0.1:7003",
        )
    )
    source = os.environ.get("SOURCE_NODE", "node1")
    target = os.environ.get("TARGET_NODE", "node2")
    if source not in nodes or target not in nodes:
        raise RuntimeError(f"source/target node not in REDIS_NODES: {source}, {target}")
    sample_keys = tuple(
        k.strip()
        for k in os.environ.get("SAMPLE_KEYS", "{account}:1000,{account}:1001").split(",")
        if k.strip()
    )
    if not sample_keys:
        raise RuntimeError("SAMPLE_KEYS must not be empty")
    slots = {key_slot(k) for k in sample_keys}
    if len(slots) != 1:
        raise RuntimeError(f"SAMPLE_KEYS must share one slot, got {sorted(slots)}")
    return Config(
        nodes=nodes,
        source=source,
        target=target,
        slot=slots.pop(),
        sample_keys=sample_keys,
        read_timeout_s=float(os.environ.get("READ_TIMEOUT_MS", "1500")) / 1000.0,
        connect_timeout_s=float(os.environ.get("CONNECT_TIMEOUT_MS", "1500")) / 1000.0,
        max_batch=int(os.environ.get("MAX_BATCH_KEYS", "64")),
    )
