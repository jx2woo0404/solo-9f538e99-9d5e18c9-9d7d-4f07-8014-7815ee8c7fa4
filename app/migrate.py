"""Slot migration operations: MIGRATE a key, then commit the slot to a new owner."""

from __future__ import annotations

import time

from .config import Config
from .resp import NodeConnection, ProtocolError, ReadTimedOut, RespError


class MigrationError(Exception):
    pass


def _cmd(config: Config, node: str, timeout: float, *args):
    host, port = config.nodes[node]
    try:
        conn = NodeConnection(host, port, time.monotonic() + timeout)
    except (OSError, ReadTimedOut) as exc:
        raise MigrationError(f"{node}: connect failed: {exc}") from exc
    try:
        reply = conn.command(*args)
    except ReadTimedOut as exc:
        raise MigrationError(f"{node}: command timed out") from exc
    except (ProtocolError, OSError) as exc:
        raise MigrationError(f"{node}: {exc}") from exc
    finally:
        conn.close()
    if isinstance(reply, RespError):
        raise MigrationError(f"{node}: {' '.join(str(a) for a in args[:3])} -> {reply.message}")
    return reply


def _node_id(config: Config, node: str, timeout: float = 3.0) -> str:
    node_id = _cmd(config, node, timeout, "CLUSTER", "MYID")
    if isinstance(node_id, bytes):
        node_id = node_id.decode()
    if not isinstance(node_id, str) or not node_id:
        raise MigrationError(f"{node}: unexpected CLUSTER MYID reply")
    return node_id


def migrate_key(config: Config, key: str, timeout: float = 5.0) -> bool:
    """MIGRATE key to the target; the source copy is removed (default MIGRATE)."""
    host, port = config.nodes[config.target]
    # MIGRATE host port key db timeout [COPY] [REPLACE]
    reply = _cmd(
        config,
        config.source,
        timeout,
        "MIGRATE",
        host,
        port,
        key,
        0,
        int(timeout * 1000),
        "REPLACE",
    )
    return reply == "OK"


def key_exists_on_target(config: Config, key: str, timeout: float = 3.0) -> bool:
    """True when the key is readable on the target (ASKING absorbed by a redirect).

    Uses ASKING first so a slot in IMPORTING state is served locally; a MOVED
    reply means the key lives elsewhere, which is also 'not on target'.
    """
    host, port = config.nodes[config.target]
    deadline = time.monotonic() + timeout
    conn = NodeConnection(host, port, deadline)
    try:
        ask, reply = conn.commands(("ASKING",), ("EXISTS", key))
    finally:
        conn.close()
    if isinstance(ask, RespError):
        raise MigrationError(f"{config.target}: ASKING failed: {ask.message}")
    if isinstance(reply, RespError):
        if reply.message.startswith(("MOVED", "ASK")):
            return False
        raise MigrationError(f"{config.target}: EXISTS -> {reply.message}")
    return int(reply) == 1


def begin_slot_move(config: Config) -> None:
    """Mark target IMPORTING and source MIGRATING for the slot.

    Both nodes are explicitly set STABLE first so a slot left in a transient
    state by an interrupted earlier run is cleaned up instead of surfacing as
    "already the owner" during the import.
    """
    source_id = _node_id(config, config.source)
    target_id = _node_id(config, config.target)
    for node in (config.source, config.target):
        try:
            _cmd(config, node, 3.0, "CLUSTER", "SETSLOT", config.slot, "STABLE")
        except MigrationError:
            pass
    _cmd(config, config.target, 5.0, "CLUSTER", "SETSLOT", config.slot, "IMPORTING", source_id)
    _cmd(config, config.source, 5.0, "CLUSTER", "SETSLOT", config.slot, "MIGRATING", target_id)


def commit_slot(config: Config, drop_keys: list[str] | None = None) -> list[str]:
    """Give the slot to the target on every node.

    The target first assigns the slot to itself (optionally importing from the
    old owner); that bumps the target's config epoch, so peers accept the new
    owner through gossip. Keys that were never migrated are deleted from the
    source first: Redis refuses the hand-over while the source still holds
    keys for the slot, and leaving them behind would orphan them.
    """
    target_id = _node_id(config, config.target)
    owner_id = _slots_owner_id(config)
    dropped: list[str] = []
    for key in drop_keys or []:
        if owner_id is not None and owner_id != target_id:
            _delete_key_wherever(config, key, owner_id, dropped)

    if owner_id is not None and owner_id != target_id:
        try:
            _cmd(config, config.target, 5.0, "CLUSTER", "SETSLOT", config.slot,
                 "IMPORTING", owner_id)
        except MigrationError:
            pass
    _cmd(config, config.target, 5.0, "CLUSTER", "SETSLOT", config.slot, "NODE", target_id)

    for node in config.nodes:
        if node == config.target:
            continue
        _assign_with_retry(config, node, config.slot, target_id)
    return dropped


def _delete_key_wherever(config: Config, key: str, owner_id: str, dropped: list[str]) -> None:
    for node in config.nodes:
        if _node_id(config, node) != owner_id:
            continue
        reply = _cmd(config, node, 3.0, "DEL", key)
        if int(reply) == 1:
            dropped.append(key)
        return


def _assign_with_retry(config: Config, node: str, slot: int, to_id: str,
                       attempts: int = 20) -> None:
    last_error = "no attempt"
    for _ in range(attempts):
        try:
            _cmd(config, node, 3.0, "CLUSTER", "SETSLOT", slot, "NODE", to_id)
            return
        except MigrationError as exc:
            last_error = str(exc)
            time.sleep(0.1)
    raise MigrationError(f"{node}: could not assign slot {slot}: {last_error}")


def reset_cluster(config: Config) -> None:
    """Restore a clean pre-migration state: source owns the slot, both keys there."""
    source_id = _node_id(config, config.source)

    # 1. Clear transient IMPORTING/MIGRATING flags everywhere so a slot left
    #    half-moved by an interrupted run can still be reassigned.
    for node in config.nodes:
        try:
            _cmd(config, node, 3.0, "CLUSTER", "SETSLOT", config.slot, "STABLE")
        except MigrationError:
            pass

    # 2. Remove sample copies from whoever currently owns the slot; SETSLOT
    #    NODE is refused by the old owner while it still holds keys.
    _delete_from_owner(config)
    _delete_everywhere_ignoring_redirects(config)

    # 3. Hand the slot back with an epoch bump: on the source, IMPORT from
    #    the current owner and then assign the slot to itself. That increments
    #    the source config epoch, which is what makes peers accept the change
    #    via gossip instead of reverting to the old owner.
    _assign_slot_with_epoch_bump(config, config.source, source_id)

    # 4. Tell the remaining nodes, then confirm every node agrees.
    for node in config.nodes:
        try:
            _cmd(config, node, 3.0, "CLUSTER", "SETSLOT", config.slot, "NODE", source_id)
        except MigrationError:
            pass
    _wait_owner(config, config.slot, source_id)

    # 5. Reseed on the source now that it is authoritative again.
    _delete_everywhere_ignoring_redirects(config)
    for key in config.sample_keys:
        _seed_with_retry(config, key, f"seed:{key}:on:{config.source}")


def _slots_owner_id(config: Config) -> str | None:
    """Current owner node id as reported by the source node (or any seed)."""
    host, port = config.nodes[config.source]
    conn = NodeConnection(host, port, time.monotonic() + 3.0)
    try:
        reply = conn.command("CLUSTER", "SLOTS")
    finally:
        conn.close()
    if not isinstance(reply, list):
        return None
    for entry in reply:
        if isinstance(entry, list) and len(entry) >= 3:
            if int(entry[0]) <= config.slot <= int(entry[1]):
                master = entry[2]
                if isinstance(master, list) and len(master) >= 3 and isinstance(master[2], bytes):
                    return master[2].decode()
    return None


def _delete_from_owner(config: Config) -> None:
    owner_id = _slots_owner_id(config)
    if owner_id is None:
        return
    for key in config.sample_keys:
        for node in config.nodes:
            if _node_id(config, node) == owner_id:
                try:
                    _cmd(config, node, 3.0, "DEL", key)
                except MigrationError:
                    pass
                break


def _delete_everywhere_ignoring_redirects(config: Config) -> None:
    for node in config.nodes:
        for key in config.sample_keys:
            try:
                _cmd(config, node, 3.0, "DEL", key)
            except MigrationError:
                pass


def _assign_slot_with_epoch_bump(config: Config, to_node: str, to_id: str) -> None:
    owner_id = _slots_owner_id(config)
    if owner_id == to_id:
        return
    if owner_id is not None:
        try:
            _cmd(config, to_node, 3.0, "CLUSTER", "SETSLOT", config.slot,
                 "IMPORTING", owner_id)
        except MigrationError:
            pass
    try:
        _cmd(config, to_node, 3.0, "CLUSTER", "SETSLOT", config.slot, "NODE", to_id)
    except MigrationError as exc:
        raise MigrationError(f"{to_node}: could not take slot {config.slot}: {exc}") from exc


def _wait_owner(config: Config, slot: int, expected_id: str, timeout: float = 5.0) -> None:
    host, port = config.nodes[config.source]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            _check_owner(host, port, slot, expected_id)
            return
        except (MigrationError, OSError, ReadTimedOut, ProtocolError):
            time.sleep(0.1)
    raise MigrationError(f"slot {slot} did not settle on {expected_id}")


def _check_owner(host: str, port: int, slot: int, expected_id: str) -> None:
    conn = NodeConnection(host, port, time.monotonic() + 2.0)
    try:
        reply = conn.command("CLUSTER", "SLOTS")
    finally:
        conn.close()
    if not isinstance(reply, list):
        raise MigrationError("bad CLUSTER SLOTS reply")
    for entry in reply:
        if isinstance(entry, list) and len(entry) >= 3:
            if int(entry[0]) <= slot <= int(entry[1]):
                master = entry[2]
                if isinstance(master, list) and master[2] == expected_id.encode():
                    return
    raise MigrationError(f"slot {slot} still served by someone else")


def _seed_with_retry(config: Config, key: str, value: str, attempts: int = 30) -> None:
    """SET on the source, retrying while the cluster finishes agreeing on ownership."""
    last_error = "no attempt made"
    for _ in range(attempts):
        try:
            _cmd(config, config.source, 3.0, "SET", key, value)
            return
        except MigrationError as exc:
            last_error = str(exc)
            time.sleep(0.2)
    raise MigrationError(f"could not seed {key} on {config.source}: {last_error}")
