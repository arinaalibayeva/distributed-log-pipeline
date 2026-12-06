"""A real three-broker cluster that runs inside the test process.

Each broker is a real uvicorn server on a free port, in its own thread, so
tests exercise the actual HTTP and replication code. Tests can stop a broker
(it refuses connections) and start it again with an empty log, like a crashed
broker coming back. Clients can count their requests and lose replies, and
tests can cut a broker off from the other brokers (a network partition)
while producers and consumers can still reach it.

The cluster uses short timeouts so takeovers happen within a second, and it
waits at startup until each partition is led by the first broker in its
preference order (login by 1, search by 2, upload by 3).
"""

import socket
import threading
import time

import httpx
import pytest
import uvicorn

from broker import config
from broker.client import ClusterClient
from broker.node import BrokerNode
from broker.partition import is_marker
from broker.server import create_app

INITIAL_LEADERS = {name: config.initial_leader(name) for name in config.PARTITIONS}


def make_node(broker_id, **options):
    """A BrokerNode in a cluster that started with the usual leaders, in epoch 0."""
    return BrokerNode(broker_id, leaders=INITIAL_LEADERS, **options)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# How long tests wait for the cluster before failing. Passing runs never wait
# this long; it only gives a slow or busy machine time to catch up.
WAIT = 15.0


def poll(condition, timeout):
    """Poll `condition` until it returns something truthy and return that, or None after `timeout`."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = condition()
        if result:
            return result
        time.sleep(0.01)
    return None


def wait_until(condition, timeout=WAIT, message="condition"):
    """Poll `condition` until it returns something truthy, or fail the test."""
    result = poll(condition, timeout)
    if not result:
        pytest.fail(f"timed out after {timeout}s waiting for {message}")
    return result


class LocalCluster:
    def __init__(self, **app_options):
        self.brokers = {b: f"http://127.0.0.1:{free_port()}" for b in config.BROKERS}
        self.options = {"interval": 0.05, "ack_timeout": 0.5, "leader_timeout": 0.3, "stagger": 0.2, **app_options}
        self.broker_at = {int(url.rsplit(":", 1)[1]): b for b, url in self.brokers.items()}
        self.blocked = set()  # (from broker, to broker) pairs whose messages are lost
        self.cut = set()  # brokers cut off with cut_off()
        self.apps = {}
        self.servers = {}
        self.threads = {}
        # If one broker starts a moment late, the next broker in a partition's
        # preference order can take that partition first. Handback is off in
        # tests, so it would never return: start the cluster again instead.
        for attempt in range(3):
            for broker_id in self.brokers:
                self._launch(broker_id)
            for broker_id in self.brokers:
                self._wait_started(broker_id)
            if poll(self._first_leaders_lead, timeout=5):
                return
            self.stop_all()
        pytest.fail("the first leaders never took over their partitions")

    def _first_leaders_lead(self):
        return (all(self.leader(name) == leader for name, leader in INITIAL_LEADERS.items())
                and all(self.node(b).leaders == INITIAL_LEADERS for b in self.brokers))

    def start(self, broker_id):
        """Start a stopped broker again with an empty log, rejoining after its crash."""
        self._launch(broker_id, rejoining=True)
        self._wait_started(broker_id)

    def _launch(self, broker_id, rejoining=False):
        app = create_app(broker_id, brokers=self.brokers, transport=NetworkTransport(self, broker_id),
                         rejoining=rejoining, **self.options)
        port = int(self.brokers[broker_id].rsplit(":", 1)[1])
        server = uvicorn.Server(uvicorn.Config(
            app, host="127.0.0.1", port=port, log_level="warning", timeout_graceful_shutdown=1,
        ))
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        self.apps[broker_id] = app
        self.servers[broker_id] = server
        self.threads[broker_id] = thread

    def _wait_started(self, broker_id):
        server = self.servers[broker_id]
        wait_until(lambda: server.started, timeout=10, message=f"broker {broker_id} to start")

    def stop(self, broker_id):
        """Stop a broker, like a crash: it stops answering and its log is gone."""
        server = self.servers.pop(broker_id)
        server.should_exit = True
        self.threads.pop(broker_id).join(timeout=10)

    def stop_all(self):
        for broker_id in list(self.servers):
            self.stop(broker_id)

    def cut_off(self, broker_id):
        """Lose every message between `broker_id` and the other brokers."""
        self.cut.add(broker_id)
        for other in self.brokers:
            if other != broker_id:
                self.blocked |= {(broker_id, other), (other, broker_id)}

    def reconnect(self, broker_id):
        """Undo cut_off(broker_id), keeping the other cut-off brokers cut off."""
        self.cut.discard(broker_id)
        self.blocked = {(a, b) for a, b in self.blocked if broker_id not in (a, b) or {a, b} & self.cut}

    def heal(self):
        self.cut.clear()
        self.blocked.clear()

    def node(self, broker_id):
        return self.apps[broker_id].state.node

    def leader(self, partition):
        """The running broker that leads `partition` in the newest epoch, or None."""
        leading = [b for b in self.servers if self.node(b).is_leader(partition)]
        return max(leading, key=lambda b: self.node(b).partitions[partition].epoch, default=None)

    def wait_for_leader(self, partition, among=None, timeout=WAIT):
        """Wait until a running broker (one of `among`, if given) leads `partition`; return it."""
        def found():
            leader = self.leader(partition)
            return leader if leader is not None and (among is None or leader in among) else None
        return wait_until(found, timeout=timeout, message=f"a leader for {partition}")

    def client(self, transport=None):
        http = httpx.Client(transport=transport or httpx.HTTPTransport())
        return ClusterClient(http=http, brokers=self.brokers)

    def transport(self):
        return TestTransport(self.brokers)

    def entries(self, broker_id, partition):
        """Return a copy of every log line entry broker `broker_id` stores for `partition`.

        New leaders' marker entries are left out (see log()), as consumers skip them.
        """
        return [e for e in self.log(broker_id, partition) if not is_marker(e)]

    def log(self, broker_id, partition):
        """Return a copy of every entry broker `broker_id` stores for `partition`, markers included."""
        return list(self.node(broker_id).partitions[partition].entries)


class NetworkTransport(httpx.AsyncBaseTransport):
    """How one broker reaches the others: fails messages the cluster has blocked."""

    def __init__(self, cluster, source):
        self.cluster = cluster
        self.source = source
        self.inner = httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request):
        target = self.cluster.broker_at[request.url.port]
        if (self.source, target) in self.cluster.blocked:
            raise httpx.ConnectError("network partition", request=request)
        return await self.inner.handle_async_request(request)

    async def aclose(self):
        await self.inner.aclose()


class TestTransport(httpx.HTTPTransport):
    """An HTTP transport that records requests and can lose replies.

    `lose_replies[broker]` is how many replies from that broker to drop
    after the broker has handled the request, like an ack lost on the way.
    """

    __test__ = False  # not a test class, despite the name

    def __init__(self, brokers):
        super().__init__()
        self.broker_at = {int(url.rsplit(":", 1)[1]): b for b, url in brokers.items()}
        self.requests = []  # (broker ID, method, path)
        self.lose_replies = {}

    def handle_request(self, request):
        broker_id = self.broker_at[request.url.port]
        self.requests.append((broker_id, request.method, request.url.path))
        response = super().handle_request(request)
        if self.lose_replies.get(broker_id, 0) > 0:
            self.lose_replies[broker_id] -= 1
            response.read()
            response.close()
            raise httpx.ReadTimeout("reply lost", request=request)
        return response


@pytest.fixture
def cluster():
    c = LocalCluster()
    yield c
    c.stop_all()


def make_line(n, service="login", level="INFO", ts=None):
    return {
        "msg_id": f"{service}-{n}",
        "service": service,
        "level": level,
        "text": f"line {n}",
        "ts": float(n if ts is None else ts),
    }


def send(client, line):
    """Append `line` through the cluster; returns once it is committed."""
    return client.call(line["service"], "POST", f"/partitions/{line['service']}/append", json=line)


def lines_of(entries):
    """The (offset, line) of each entry: what a committed entry is, whatever epoch it is marked with."""
    return [(e["offset"], e["line"]) for e in entries]


def check_invariants(cluster, partition, leader, acked, brokers=(1, 2, 3)):
    """Check what the system promises, on the copies of `brokers`.

    Every acknowledged line is stored exactly once on the leader, no copy
    holds a msg_id twice, and every copy agrees with the leader up to its
    commit index: the same lines at the same offsets. The epoch an entry is
    marked with may differ between copies once it is committed (see
    Partition.replicate): a new leader that hadn't yet heard a line was
    committed marks it with its own epoch, and only some copies may get that.
    """
    leader_entries = cluster.entries(leader, partition)
    leader_ids = [e["line"]["msg_id"] for e in leader_entries]
    for msg_id in acked:
        assert leader_ids.count(msg_id) == 1, f"acked line {msg_id} stored {leader_ids.count(msg_id)} times"
    for broker_id in brokers:
        entries = cluster.entries(broker_id, partition)
        ids = [e["line"]["msg_id"] for e in entries]
        assert len(ids) == len(set(ids)), f"broker {broker_id} holds a msg_id twice"
        committed = cluster.node(broker_id).partitions[partition].commit_index
        assert lines_of(entries[:committed + 1]) == lines_of(leader_entries[:committed + 1]), (
            f"broker {broker_id} disagrees with the leader below its commit index"
        )


def wait_for_copies(cluster, partition, length, brokers=(1, 2, 3)):
    """Wait until every broker holds `length` log lines and has committed them all (and any markers)."""
    def caught_up():
        return all(
            len(cluster.entries(b, partition)) == length
            and cluster.node(b).partitions[partition].commit_index == len(cluster.log(b, partition)) - 1
            for b in brokers
        )
    wait_until(caught_up, message=f"{partition} to reach {length} committed entries on {brokers}")
