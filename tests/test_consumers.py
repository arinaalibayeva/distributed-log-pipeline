import json

import pytest

from conftest import make_line, send
from consumers.alert_consumer import AlertConsumer, format_alert
from consumers.archive import Archive
from consumers.consumer import Consumer


@pytest.fixture
def writer(cluster):
    """Sends lines through the cluster; each call returns once committed."""
    client = cluster.client()
    return lambda line: send(client, line)


def test_consumer_reads_each_line_once(cluster, writer):
    consumer = Consumer(cluster.client())
    writer(make_line(0))
    writer(make_line(0, service="upload"))
    assert sorted(e["line"]["msg_id"] for e in consumer.poll()) == ["login-0", "upload-0"]
    assert consumer.poll() == []

    writer(make_line(1))
    assert [e["line"]["msg_id"] for e in consumer.poll()] == ["login-1"]
    assert consumer.offsets == {"login": 2, "search": 0, "upload": 1}


def test_consumer_never_sees_uncommitted_lines(cluster, writer):
    consumer = Consumer(cluster.client())
    writer(make_line(0))
    cluster.stop(2)
    cluster.stop(3)
    cluster.node(1).append("login", make_line(1))  # stored on the leader only
    assert [e["line"]["msg_id"] for e in consumer.poll()] == ["login-0"]
    assert consumer.poll() == []


def test_consumer_reads_in_batches(cluster, writer):
    consumer = Consumer(cluster.client(), partitions=["login"], batch=2)
    for n in range(5):
        writer(make_line(n))
    assert [len(consumer.poll()) for _ in range(4)] == [2, 2, 1, 0]


def test_consumer_skips_unreachable_partition(cluster, writer):
    consumer = Consumer(cluster.client())
    writer(make_line(0))
    writer(make_line(0, service="search"))
    cluster.stop(2)
    assert [e["line"]["msg_id"] for e in consumer.poll()] == ["login-0"]


def test_alert_consumer_raises_alert_for_burst(cluster, writer):
    alert_consumer = AlertConsumer(Consumer(cluster.client()))
    for n in range(3):
        writer(make_line(n, level="ERROR", ts=100 + n))
    writer(make_line(0, service="search", level="ERROR", ts=100))
    alerts = alert_consumer.poll()
    assert alerts == [{"service": "login", "count": 3, "start": 100.0, "end": 102.0}]
    assert alert_consumer.poll() == []


def test_format_alert():
    text = format_alert({"service": "login", "count": 3, "start": 100.0, "end": 102.5})
    assert text.startswith("ALERT ")
    assert text.endswith("login: 3 errors in 2.5s")


def test_archive_writes_one_file_per_partition(cluster, writer, tmp_path):
    archive = Archive(cluster.client(), tmp_path)
    for n in range(3):
        writer(make_line(n))
    writer(make_line(0, service="upload"))
    assert archive.poll() == 4

    login = [json.loads(row) for row in archive.path("login").read_text().splitlines()]
    assert [(e["offset"], e["line"]["msg_id"]) for e in login] == [(0, "login-0"), (1, "login-1"), (2, "login-2")]
    assert len(archive.path("upload").read_text().splitlines()) == 1
    assert not archive.path("search").exists()


def test_archive_resumes_where_it_left_off(cluster, writer, tmp_path):
    for n in range(3):
        writer(make_line(n))
    Archive(cluster.client(), tmp_path).poll()

    writer(make_line(3))
    restarted = Archive(cluster.client(), tmp_path)
    assert restarted.consumer.offsets["login"] == 3
    assert restarted.poll() == 1
    ids = [json.loads(row)["line"]["msg_id"] for row in restarted.path("login").read_text().splitlines()]
    assert ids == ["login-0", "login-1", "login-2", "login-3"]


class FakeClient:
    """Answers reads from a fixed log, `limit` entries at a time."""

    def __init__(self, log):
        self.log = log

    def call(self, name, method, path, params):
        start = params["offset"]
        return {"entries": [e for e in self.log if e["offset"] >= start][:params["limit"]]}


def test_consumer_skips_markers_but_moves_past_their_offsets():
    from broker.partition import marker_line
    log = [{"offset": 0, "epoch": 0, "line": make_line(0)},
           {"offset": 1, "epoch": 1, "line": marker_line("login", 1, leader=2)},
           {"offset": 2, "epoch": 1, "line": make_line(1)},
           {"offset": 3, "epoch": 2, "line": marker_line("login", 2, leader=1)}]
    consumer = Consumer(FakeClient(log), partitions=["login"], batch=2)
    assert [e["line"]["msg_id"] for e in consumer.poll()] == ["login-0"]
    assert consumer.offsets["login"] == 2
    assert [e["line"]["msg_id"] for e in consumer.poll()] == ["login-1"]
    assert consumer.offsets["login"] == 4  # a batch ending in a marker doesn't hold the consumer up
    assert consumer.poll() == []


def test_archive_resumes_after_the_last_offset_in_its_file(tmp_path):
    from broker.partition import marker_line
    log = [{"offset": 0, "epoch": 0, "line": make_line(0)},
           {"offset": 1, "epoch": 1, "line": marker_line("login", 1, leader=2)},
           {"offset": 2, "epoch": 1, "line": make_line(1)}]
    Archive(FakeClient(log[:2]), tmp_path, partitions=["login"]).poll()
    restarted = Archive(FakeClient(log), tmp_path, partitions=["login"])
    assert restarted.consumer.offsets["login"] == 1  # the marker isn't in the file, so it is read again and skipped
    assert restarted.poll() == 1
    rows = [json.loads(row) for row in restarted.path("login").read_text().splitlines()]
    assert [(e["offset"], e["line"]["msg_id"]) for e in rows] == [(0, "login-0"), (2, "login-1")]
