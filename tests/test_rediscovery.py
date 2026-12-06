"""Re-discovery tests for the relocation read path (no real Redis needed).

A tiny in-process RESP2 server plays a cluster node. The tests move a node id
from one address to another behind the ClusterReader's back, refuse the old
address, and assert:

  * the reader re-discovers the new address from a healthy peer and re-reads
    on the remaining deadline, showing a REDISCOVER hop and the real path;
  * peers that have not learned the move yet are skipped in favour of others;
  * concurrent reads to the same dead address share one in-flight lookup;
  * short-deadline reads time out on time while a long-deadline read on the
    same lookup still gets the value;
  * reads served by healthy nodes are unaffected;
  * no new address anywhere -> error/timeout, and a later batch retries;
  * ASK/MOVED handling still works exactly as before.
"""

from __future__ import annotations

import socket
import sys
import threading
import time

sys.path.insert(0, __file__.rsplit("/", 2)[0])

from app.cluster_reader import ClusterReader, _is_transient_cluster_error  # noqa: E402
from app.resp import key_slot  # noqa: E402

failures: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""))
    if not condition:
        failures.append(name)


def enc(*args) -> bytes:
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(b), b))
    return b"".join(out)


def simple(value: str) -> bytes:
    return b"+" + value.encode() + b"\r\n"


def error(message: str) -> bytes:
    return b"-" + message.encode() + b"\r\n"


def bulk(value: bytes | None) -> bytes:
    if value is None:
        return b"$-1\r\n"
    return b"$%d\r\n%s\r\n" % (len(value), value)


def integer(value: int) -> bytes:
    return b":%d\r\n" % value


class FakeNode:
    """Minimal RESP2 cluster node: GET, CLUSTER NODES, CLUSTER MYID, redirects."""

    def __init__(self, node_id: str, topology: "Topology", keys: dict | None = None,
                 respond_delay: float = 0.0):
        self.node_id = node_id
        self.topology = topology
        self.keys = keys or {}
        # Optional per-node override of the advertised topology (a peer whose
        # gossip has not caught up yet still reports the old address).
        self.view_override: dict[str, tuple[str, int]] | None = None
        self.respond_delay = respond_delay
        self._sock = socket.socket()
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(64)
        self.host, self.port = self._sock.getsockname()[:2]
        self.addr = (self.host, self.port)
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self) -> None:
        self._sock.settimeout(0.2)
        while not self.stopped.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _read_line(self, conn) -> bytes:
        data = b""
        while not data.endswith(b"\r\n"):
            chunk = conn.recv(1)
            if not chunk:
                raise ConnectionError("closed")
            data += chunk
        return data

    def _handle(self, conn) -> None:
        try:
            while True:
                line = self._read_line(conn)
                if not line.startswith(b"*"):
                    return
                argc = int(line[1:])
                argv = []
                for _ in range(argc):
                    n = int(self._read_line(conn)[1:])
                    payload = b""
                    while len(payload) < n + 2:
                        payload += conn.recv(n + 2 - len(payload))
                    argv.append(payload[:-2])
                if self.respond_delay:
                    time.sleep(self.respond_delay)
                self._dispatch(conn, [a.decode() for a in argv])
        except (ConnectionError, OSError):
            pass
        finally:
            conn.close()

    def _dispatch(self, conn, argv: list[str]) -> None:
        cmd = argv[0].upper()
        if cmd == "GET":
            key = argv[1]
            slot = key_slot(key)
            owner = self.topology.owner_of(slot)
            if owner is not None and owner != self.node_id:
                host, port = self.topology.address_of(owner)
                conn.sendall(error(f"MOVED {slot} {host}:{port}"))
                return
            conn.sendall(bulk(self.keys.get(key)))
        elif cmd == "CLUSTER":
            sub = argv[1].upper()
            if sub == "MYID":
                conn.sendall(bulk(self.node_id.encode()))
            elif sub == "NODES":
                view = self.view_override if self.view_override is not None else None
                if view is None:
                    payload = self.topology.cluster_nodes_text()
                else:
                    payload = "".join(
                        f"{nid} {host}:{port}@0 master - 0 0 1 connected 0-16383\n"
                        for nid, (host, port) in view.items()
                    )
                conn.sendall(bulk(payload.encode()))
            elif sub == "SLOTS":
                conn.sendall(self.topology.cluster_slots_reply())
            else:
                conn.sendall(error("ERR unknown subcommand"))
        elif cmd == "ASKING":
            conn.sendall(simple("OK"))
        else:
            conn.sendall(error("ERR unknown command"))

    def stop(self) -> None:
        self.stopped.set()
        try:
            self._sock.close()
        except OSError:
            pass


class Topology:
    """Shared, mutable cluster view used by every fake node."""

    def __init__(self):
        self._lock = threading.Lock()
        self.nodes: dict[str, FakeNode] = {}
        # node id -> address currently advertised (may point at a dead socket)
        self.advertised: dict[str, tuple[str, int]] = {}
        self.slots: list[tuple[int, int, str]] = [(0, 16383, "A")]

    def add(self, node: FakeNode) -> None:
        with self._lock:
            self.nodes[node.node_id] = node
            self.advertised[node.node_id] = node.addr

    def move(self, node_id: str, new_node: FakeNode) -> None:
        with self._lock:
            old = self.nodes.pop(node_id)
            self.nodes[node_id] = new_node
            self.advertised[node_id] = new_node.addr
            return old

    def address_of(self, node_id: str):
        with self._lock:
            return self.advertised.get(node_id)

    def owner_of(self, slot: int):
        with self._lock:
            for start, end, nid in self.slots:
                if start <= slot <= end:
                    return nid
        return None

    def cluster_nodes_text(self) -> str:
        with self._lock:
            return "".join(
                f"{nid} {host}:{port}@0 master - 0 0 1 connected 0-16383\n"
                for nid, (host, port) in self.advertised.items()
            )

    def cluster_slots_reply(self) -> bytes:
        """RESP nested array shaped like a real CLUSTER SLOTS reply."""
        with self._lock:
            parts = []
            for start, end, nid in self.slots:
                host, port = self.advertised[nid]
                parts.append(
                    b"*3\r\n" + integer(start) + integer(end)
                    + b"*3\r\n" + enc(host) + integer(port) + enc(nid)
                )
            return b"*%d\r\n" % len(parts) + b"".join(parts)


def test_basic_rediscovery():
    topo = Topology()
    a = FakeNode("A", topo, keys={"k": b"v1"}); topo.add(a)
    b = FakeNode("B", topo); topo.add(b)
    c = FakeNode("C", topo); topo.add(c)
    try:
        reader = ClusterReader([b.addr, c.addr], connect_timeout=1.0)
        reader._remember_address("A", a.addr)
        reader.slot_map.set_owner(key_slot("k"), "A")
        # sanity: direct read before the move
        ok = reader.masked_get("k", 2.0)
        check("baseline direct hit", ok.status == "hit" and ok.served_by == f"{a.host}:{a.port}")

        # relocate A: new fake node, same id; old socket stops accepting.
        a2 = FakeNode("A", topo, keys={"k": b"v2"})
        dead = a.addr
        old = topo.move("A", a2)
        old.stop()

        res = reader.masked_get("k", 3.0)
        check("relocated read hits new address",
              res.status == "hit" and res.value == "v2"
              and res.served_by == f"{a2.host}:{a2.port}", str(res))
        check("relocated read records REDISCOVER hop with both addresses",
              len(res.hops) == 1 and res.hops[0].startswith("REDISCOVER ")
              and f"{dead[0]}:{dead[1]}" in res.hops[0]
              and f"{a2.host}:{a2.port}" in res.hops[0], str(res.hops))
        check("address cache updated for the node id",
              reader.address_of("A") == a2.addr)
        # subsequent read (other slot, same node) goes straight to the new addr
        reader.slot_map.set_owner(key_slot("other-key"), "A")
        again = reader.masked_get("other-key", 2.0)
        check("follow-up read uses new address directly",
              again.served_by == f"{a2.host}:{a2.port}" and again.hops == [],
              str(again.hops))
        a2.stop()
    finally:
        for n in (a, b, c):
            n.stop()


def test_peers_learn_at_different_times():
    topo = Topology()
    a = FakeNode("A", topo, keys={"k": b"v"}); topo.add(a)
    b = FakeNode("B", topo); topo.add(b)
    c = FakeNode("C", topo); topo.add(c)
    try:
        reader = ClusterReader([b.addr, c.addr], connect_timeout=1.0,
                               rediscover_node_timeout_s=2.0)
        reader._remember_address("A", a.addr)
        reader.slot_map.set_owner(key_slot("k"), "A")
        a2 = FakeNode("A", topo, keys={"k": b"v"})
        old = topo.move("A", a2)
        old.stop()
        # B's gossip lags: it still advertises the dead address. C already
        # knows the new one. The lookup walks B first (seed order) and must
        # reject the stale answer instead of failing, then learn from C.
        b.view_override = {**topo.advertised, "A": old.addr}

        def late_gossip():
            time.sleep(0.4)
            b.view_override = None  # B catches up (C was already correct)

        threading.Thread(target=late_gossip, daemon=True).start()
        res = reader.masked_get("k", 3.0)
        check("stale answer rejected, learned the new address from another peer",
              res.status == "hit" and res.served_by == f"{a2.host}:{a2.port}",
              str(res))
        a2.stop()
    finally:
        for n in (a, b, c):
            n.stop()


def test_shared_lookup_and_split_deadlines():
    topo = Topology()
    a = FakeNode("A", topo, keys={"k": b"v"}); topo.add(a)
    b = FakeNode("B", topo); topo.add(b)
    c = FakeNode("C", topo); topo.add(c)
    try:
        # 1.2s simulated slow discovery: both batches start while it runs.
        reader = ClusterReader([b.addr, c.addr], connect_timeout=1.0,
                               rediscover_delay_s=1.2,
                               rediscover_total_timeout_s=3.0)
        reader._remember_address("A", a.addr)
        reader.slot_map.set_owner(key_slot("k"), "A")
        a2 = FakeNode("A", topo, keys={"k": b"v"})
        dead = a.addr
        old = topo.move("A", a2)
        old.stop()

        outcomes: dict[str, object] = {}

        def short_read():
            outcomes["short"] = reader.masked_get("k", 0.4)

        def long_read():
            outcomes["long"] = reader.masked_get("k", 2.5)

        t0 = time.monotonic()
        t_short = threading.Thread(target=short_read)
        t_long = threading.Thread(target=long_read)
        t_short.start()
        time.sleep(0.05)  # let the short read create the shared lookup first
        t_long.start()
        t_short.join()
        short_elapsed = time.monotonic() - t0
        t_long.join()
        total_elapsed = time.monotonic() - t0

        check("short-deadline read reports timeout",
              outcomes["short"].status == "timeout", str(outcomes["short"]))
        check("short read returned near its own deadline (~0.4s, not 1.2s)",
              short_elapsed < 0.9, f"{short_elapsed:.2f}s")
        check("long-deadline read on same lookup gets the value",
              outcomes["long"].status == "hit"
              and outcomes["long"].served_by == f"{a2.host}:{a2.port}",
              str(outcomes["long"]))
        check("concurrent reads shared one in-flight lookup",
              reader.rediscover_started == 1, f"{reader.rediscover_started} lookups")
        check("one lookup served both waits (~single discovery cost)",
              total_elapsed < 2.0, f"{total_elapsed:.2f}s")
        a2.stop()
    finally:
        for n in (a, b, c):
            n.stop()


def test_healthy_node_reads_unaffected():
    topo = Topology()
    a = FakeNode("A", topo); topo.add(a)
    b = FakeNode("B", topo, keys={"bk": b"bv"}); topo.add(b)
    c = FakeNode("C", topo); topo.add(c)
    try:
        with topo._lock:
            # bk's slot is owned by B in both the on-wire topology and the
            # slot ranges CLUSTER SLOTS reports.
            topo.slots = [(0, key_slot("bk") - 1, "A"),
                          (key_slot("bk"), 16383, "B")]
        reader = ClusterReader([a.addr, b.addr, c.addr], connect_timeout=1.0)
        # _apply_cluster_slots writes per-slot owners; make sure bk maps to B
        # and B's address is known exactly as a refresh would leave it.
        reader.slot_map.set_owner(key_slot("bk"), "B")
        reader._remember_address("B", b.addr)
        a.stop()  # A dead, but B's slots are healthy
        res = reader.masked_get("bk", 2.0)
        check("healthy-node read completes with no rediscovery",
              res.status == "hit" and res.value == "bv" and res.hops == [],
              str(res))
    finally:
        for n in (b, c):
            n.stop()


def test_not_found_errors_and_later_retry():
    topo = Topology()
    a = FakeNode("A", topo, keys={"k": b"v"}); topo.add(a)
    b = FakeNode("B", topo); topo.add(b)
    c = FakeNode("C", topo); topo.add(c)
    try:
        reader = ClusterReader([b.addr, c.addr], connect_timeout=1.0,
                               rediscover_total_timeout_s=1.0,
                               rediscover_node_timeout_s=1.0)
        reader._remember_address("A", a.addr)
        reader.slot_map.set_owner(key_slot("k"), "A")
        a2 = FakeNode("A", topo, keys={"k": b"v"})
        old = topo.move("A", a2)
        # Nobody advertises A anymore: peers cannot answer the lookup.
        topo.advertised.pop("A", None)
        old.stop()

        res = reader.masked_get("k", 2.0)
        check("unresolvable move -> error with explanation",
              res.status == "error" and "new address" in (res.error or ""),
              str(res))
        check("failed lookup is not cached: in-flight table cleared",
              reader._rediscoveries == {})

        # now the peers learn the new address; a fresh batch must retry and win
        topo.advertised["A"] = a2.addr
        again = reader.masked_get("k", 2.0)
        check("later batch re-runs discovery and reads the value",
              again.status == "hit" and again.served_by == f"{a2.host}:{a2.port}",
              str(again))
        a2.stop()
    finally:
        for n in (a, b, c):
            n.stop()


def test_ask_moved_still_followed():
    topo = Topology()
    a = FakeNode("A", topo); topo.add(a)
    b = FakeNode("B", topo, keys={"k": b"on-B"}); topo.add(b)
    try:
        # B owns the slot on the wire, but the reader's cached map still says A.
        with topo._lock:
            topo.slots = [(0, 16383, "B")]
        reader = ClusterReader([a.addr, b.addr], connect_timeout=1.0)
        with reader.slot_map._lock:
            reader.slot_map._slots.clear()
            reader.slot_map._slots[key_slot("k")] = "A"
        with reader._topology_lock:
            reader.addrs["A"] = a.addr
            reader.id_by_addr[a.addr] = "A"
            # As a real CLUSTER SLOTS refresh would, B is already a known node
            # id at its address, so the MOVED target resolves back to id "B".
            reader.addrs["B"] = b.addr
            reader.id_by_addr[b.addr] = "B"
        res = reader.masked_get("k", 2.0)
        check("MOVED still followed to the real owner",
              res.status == "hit" and res.value == "on-B"
              and [h.split()[0] for h in res.hops] == ["MOVED"], str(res))
        check("MOVED updated the slot map to B", reader.owner_id(key_slot("k")) == "B",
              reader.owner_id(key_slot("k")))
    finally:
        for n in (a, b):
            n.stop()


def test_transient_clusterdown_retried():
    topo = Topology()
    a = FakeNode("A", topo); topo.add(a)
    # B serves CLUSTERDOWN twice, then the real value on the third GET.
    b = FakeNode("B", topo); topo.add(b)
    b.keys = {"k": b"ready"}
    b.transient_left = 2
    original_dispatch = b._dispatch

    def flaky_dispatch(conn, argv):
        if argv and argv[0].upper() == "GET" and getattr(b, "transient_left", 0) > 0:
            b.transient_left -= 1
            conn.sendall(error("CLUSTERDOWN The cluster is down"))
            return
        original_dispatch(conn, argv)

    b._dispatch = flaky_dispatch
    try:
        with topo._lock:
            topo.slots = [(0, 16383, "B")]  # B owns the slot on the wire too
        reader = ClusterReader([a.addr, b.addr], connect_timeout=1.0)
        reader.slot_map.set_owner(key_slot("k"), "B")
        reader._remember_address("B", b.addr)
        res = reader.masked_get("k", 2.0)
        check("CLUSTERDOWN retried within deadline then read",
              res.status == "hit" and res.value == "ready" and res.hops == [],
              str(res))
        check("transient classifier recognises the prefixes",
              _is_transient_cluster_error("TRYAGAIN busy")
              and _is_transient_cluster_error("LOADING data")
              and not _is_transient_cluster_error("MOVED 1 1:1"))
    finally:
        for n in (a, b):
            n.stop()


def main() -> int:
    test_basic_rediscovery()
    test_peers_learn_at_different_times()
    test_shared_lookup_and_split_deadlines()
    test_healthy_node_reads_unaffected()
    test_not_found_errors_and_later_retry()
    test_ask_moved_still_followed()
    test_transient_clusterdown_retried()
    print()
    if failures:
        print(f"{len(failures)} FAILURE(S): {failures}")
        return 1
    print("all re-discovery checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
