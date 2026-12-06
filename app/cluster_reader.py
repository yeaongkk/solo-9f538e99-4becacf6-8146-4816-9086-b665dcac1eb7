"""Cluster slot map + a GET client that follows ASK/MOVED within one deadline.

The client never uses redis-py's cluster class: the point is to show the redirect
handling on the wire and to follow an *ASK* by sending `ASKING` and the original
`GET` back to back on the same target connection, without touching the slot map.

It also survives a master **changing address without changing node id**: when the
cached address of a slot owner refuses connections, the client asks the still
reachable cluster nodes (via `CLUSTER NODES`) where that node id now lives,
verifies the answer on the wire and re-reads on the remaining deadline. The
re-discovery is shared: concurrent reads hitting the same dead address join one
in-flight lookup instead of each starting their own.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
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


@dataclass
class _Rediscovery:
    """One in-flight 'where did node id X move to?' lookup, shared by all reads."""

    node_id: str
    old_addr: tuple[str, int]
    deadline: float
    event: threading.Event = field(default_factory=threading.Event)
    new_addr: tuple[str, int] | None = None
    error: str | None = None


class ClusterReader:
    def __init__(
        self,
        seed_nodes: list[tuple[str, int]],
        connect_timeout: float = 2.0,
        rediscover_delay_s: float = 0.0,
        rediscover_total_timeout_s: float = 4.0,
        rediscover_node_timeout_s: float = 0.5,
    ):
        if not seed_nodes:
            raise ValueError("at least one seed node is required")
        self.seed_nodes = list(seed_nodes)
        self.connect_timeout = connect_timeout
        # Re-discovery tuning. The delay is a test/demo knob that simulates slow
        # topology discovery so read deadlines of different lengths can be
        # exercised deterministically.
        self.rediscover_delay_s = max(0.0, rediscover_delay_s)
        self.rediscover_total_timeout_s = rediscover_total_timeout_s
        self.rediscover_node_timeout_s = rediscover_node_timeout_s
        self.slot_map = SlotMap()
        # node id -> current known address
        self.addrs: dict[str, tuple[str, int]] = {}
        # Maps an address (host:port, possibly a container IP reported by
        # CLUSTER SLOTS) to the node id we know it by.
        self.id_by_addr: dict[tuple[str, int], str] = {}
        self._topology_lock = threading.Lock()
        # node id -> shared in-flight re-discovery
        self._rediscoveries: dict[str, _Rediscovery] = {}
        self._rediscover_lock = threading.Lock()
        # Diagnostics: total lookups started (concurrent reads of the same dead
        # address must add at most one per relocation wave) and current waiters.
        self.rediscover_started = 0
        # Lookups run off the reader threads: a read whose own deadline expires
        # while waiting must still be able to return immediately even though the
        # shared lookup keeps running for reads with longer deadlines.
        self._resolver_pool = ThreadPoolExecutor(
            max_workers=8, thread_name_prefix="rediscover"
        )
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
        with self._topology_lock:
            return self.addrs.get(node_id)

    # -- node re-discovery after an address change -------------------------
    def _remember_address(self, node_id: str, new_addr: tuple[str, int]) -> None:
        """Cache the new address of a node id and drop its stale address key."""
        with self._topology_lock:
            old = self.addrs.get(node_id)
            self.addrs[node_id] = new_addr
            self.id_by_addr[new_addr] = node_id
            if old is not None and old != new_addr:
                self.id_by_addr.pop(old, None)

    @staticmethod
    def _parse_cluster_nodes(reply: object, node_id: str) -> tuple[str, int] | None:
        """Pull host:port for node_id out of a CLUSTER NODES text reply."""
        if isinstance(reply, bytes):
            text = reply.decode("utf-8", "replace")
        elif isinstance(reply, str):
            text = reply
        else:
            return None
        for line in text.splitlines():
            fields = line.split()
            if len(fields) < 2 or fields[0] != node_id:
                continue
            host_port = fields[1].split("@", 1)[0]
            host, sep, port = host_port.rpartition(":")
            if not sep:
                return None
            try:
                return host, int(port)
            except ValueError:
                return None
        return None

    def _ask_seed_for_node(
        self, seed: tuple[str, int], node_id: str, deadline: float
    ) -> tuple[str, int] | None:
        """Ask one reachable node where node_id lives; None means 'not here'."""
        conn = NodeConnection(seed[0], seed[1], deadline)
        try:
            return self._parse_cluster_nodes(conn.command("CLUSTER", "NODES"), node_id)
        finally:
            conn.close()

    def _verify_identity(
        self, addr: tuple[str, int], node_id: str, deadline: float
    ) -> bool:
        """Confirm the candidate really serves the node id we are chasing."""
        conn = NodeConnection(addr[0], addr[1], deadline)
        try:
            reply = conn.command("CLUSTER", "MYID")
        except (OSError, ProtocolError, ReadTimedOut):
            return False
        finally:
            conn.close()
        return isinstance(reply, bytes) and reply.decode() == node_id

    def _run_rediscovery(self, lookup: _Rediscovery) -> None:
        """Walk the reachable seeds until node_id's new address is confirmed."""
        try:
            if self.rediscover_delay_s:
                # Demo/test knob: emulate slow topology discovery. The wait is
                # bounded by the lookup's own budget so it cannot stall forever.
                remaining = lookup.deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(self.rediscover_delay_s, remaining))
            last_error = "no reachable cluster node knew the new address"
            for seed in self.seed_nodes:
                if time.monotonic() >= lookup.deadline:
                    break
                per_node_deadline = min(
                    lookup.deadline,
                    time.monotonic() + self.rediscover_node_timeout_s,
                )
                try:
                    candidate = self._ask_seed_for_node(seed, lookup.node_id, per_node_deadline)
                except (OSError, ProtocolError, ReadTimedOut) as exc:
                    # This seed is unreachable or slow; keep asking the others.
                    last_error = f"seed {seed[0]}:{seed[1]} unreachable: {exc}"
                    continue
                if candidate is None or candidate == lookup.old_addr:
                    # Seed has not learned the move yet (or only remembers the
                    # dead address); another node may already know better.
                    continue
                if time.monotonic() >= lookup.deadline:
                    break
                verify_deadline = min(
                    lookup.deadline,
                    time.monotonic() + self.rediscover_node_timeout_s,
                )
                if not self._verify_identity(candidate, lookup.node_id, verify_deadline):
                    last_error = (
                        f"candidate {candidate[0]}:{candidate[1]} is not "
                        f"node {lookup.node_id}"
                    )
                    continue
                self._remember_address(lookup.node_id, candidate)
                lookup.new_addr = candidate
                return
            lookup.error = last_error
        finally:
            with self._rediscover_lock:
                self._rediscoveries.pop(lookup.node_id, None)
            lookup.event.set()

    def rediscover_node(
        self, node_id: str, old_addr: tuple[str, int], deadline: float
    ) -> tuple[str, int]:
        """Return the current address of node_id, sharing concurrent lookups.

        The caller's own ``deadline`` bounds how long *this call* waits. The
        underlying lookup runs on a resolver thread with its own budget, so a
        short-deadline read timing out here does not cancel work that a
        long-deadline read is still waiting on.
        """
        now = time.monotonic()
        if deadline <= now:
            raise ReadTimedOut()
        with self._rediscover_lock:
            existing = self._rediscoveries.get(node_id)
            if existing is not None and not existing.event.is_set():
                lookup = existing
                # The shared lookup must live long enough for the longest
                # waiter that joins before it finishes, capped by the lookup's
                # own total budget.
                lookup.deadline = max(
                    lookup.deadline,
                    min(deadline, now + self.rediscover_total_timeout_s),
                )
            else:
                lookup = _Rediscovery(
                    node_id=node_id,
                    old_addr=old_addr,
                    deadline=min(deadline, now + self.rediscover_total_timeout_s),
                )
                self._rediscoveries[node_id] = lookup
                self.rediscover_started += 1
                self._resolver_pool.submit(self._run_rediscovery, lookup)

        if not lookup.event.wait(timeout=max(0.0, deadline - time.monotonic())):
            # This read's budget ran out first; the lookup itself continues for
            # other waiters.
            raise ReadTimedOut()
        if lookup.new_addr is not None:
            return lookup.new_addr
        raise NodeError(
            f"node {node_id} moved away from {old_addr[0]}:{old_addr[1]} and no "
            f"reachable node could confirm a new address: {lookup.error}"
        )

    # -- redirect-aware GET ------------------------------------------------
    def masked_get(self, key: str, timeout_s: float) -> GetResult:
        """GET one key, following ASK/MOVED, all under one wall-clock budget."""
        deadline = time.monotonic() + timeout_s
        slot = key_slot(key)
        hops: list[str] = []
        connections = 0
        asking = False
        # A sane read hits at most a handful of redirects/re-discoveries. A
        # repeating target means the topology data is inconsistent, so fail as
        # an error instead of looping until the deadline every time.
        seen_targets: set[tuple[str, str, int]] = set()
        max_redirects = 8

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
                    try:
                        conn = NodeConnection(host, port, deadline)
                    except ReadTimedOut:
                        raise
                    except (OSError, ProtocolError):
                        # The owner's cached address is dead (connection
                        # refused/reset). Same node id, possibly new address:
                        # re-discover through the healthy peers, share any
                        # in-flight lookup, then re-read on the remaining budget.
                        conn = None
                        new_addr = self.rediscover_node(owner, (host, port), deadline)
                        hops.append(
                            f"REDISCOVER {host}:{port} -> {new_addr[0]}:{new_addr[1]}"
                        )
                        host, port = new_addr
                        continue
                    connections += 1
                try:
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
                except (OSError, ProtocolError):
                    # A live-then-dead socket (reset/RST) mid-read is the same
                    # relocation symptom. Close it, re-discover and retry the
                    # whole GET while the deadline allows.
                    conn.close()
                    conn = None
                    new_addr = self.rediscover_node(owner, (host, port), deadline)
                    hops.append(
                        f"REDISCOVER {host}:{port} -> {new_addr[0]}:{new_addr[1]}"
                    )
                    host, port = new_addr
                    continue
                if not isinstance(reply, RespError):
                    return self._finish(key, slot, reply, hops, connections, host, port)

                # A freshly relocated node answers for a short window while its
                # cluster bus re-handshakes: CLUSTERDOWN / TRYAGAIN / LOADING.
                # The address is already correct, so retry on the same
                # connection inside the remaining budget instead of failing.
                if _is_transient_cluster_error(reply.message) and time.monotonic() < deadline:
                    time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
                    continue

                redirect = _parse_redirect(reply.message)
                if redirect is None:
                    raise NodeError(f"unexpected error reply: {reply.message}")
                kind, new_slot, new_host, new_port = redirect
                hops.append(f"{kind} {host}:{port}")
                if len(hops) > max_redirects:
                    raise NodeError(
                        f"too many redirects reading {key!r}: {hops[-1]}"
                    )
                target_key = (kind, new_host, new_port)
                if kind == "MOVED" and target_key in seen_targets:
                    raise NodeError(
                        f"redirect loop for slot {slot}: {reply.message}"
                    )
                seen_targets.add(target_key)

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


# Replies that mean "the topology/address is right, but the node cannot serve
# this instant". They warrant a bounded in-deadline retry, not a hard failure.
_TRANSIENT_ERROR_PREFIXES = ("CLUSTERDOWN", "TRYAGAIN", "LOADING", "MASTERDOWN")


def _is_transient_cluster_error(message: str) -> bool:
    head = message.lstrip("-").split(" ", 1)[0].upper()
    return head in _TRANSIENT_ERROR_PREFIXES
