import json
import random
import time

import pytest

from conftest import make_line, wait_until
from producer.producer import LineGenerator, Producer, ProducerFiles


def msg_ids(cluster, broker_id, partition):
    return [e["line"]["msg_id"] for e in cluster.entries(broker_id, partition)]


def test_generator_makes_valid_lines():
    gen = LineGenerator("search", rng=random.Random(1), clock=lambda: 100.0)
    lines = [line for _ in range(200) for line in gen.next_lines()]
    assert all(line["service"] == "search" for line in lines)
    assert all(line["level"] in {"INFO", "WARN", "ERROR"} for line in lines)
    assert all(line["ts"] == 100.0 for line in lines)
    assert len({line["msg_id"] for line in lines}) == len(lines)


def test_generator_is_mostly_info():
    gen = LineGenerator("login", rng=random.Random(2), burst_chance=0)
    levels = [gen.next_lines()[0]["level"] for _ in range(1000)]
    assert levels.count("INFO") > 700
    assert levels.count("ERROR") < 100


def test_generator_bursts_are_three_to_five_errors():
    gen = LineGenerator("upload", rng=random.Random(3), burst_chance=1.0)
    for _ in range(20):
        burst = gen.next_lines()
        assert 3 <= len(burst) <= 5
        assert all(line["level"] == "ERROR" for line in burst)


def test_flush_sends_lines_in_order(cluster):
    producer = Producer("login", cluster.client())
    producer.add([make_line(n) for n in range(5)])
    assert producer.flush() is True
    assert producer.acked == 5
    assert msg_ids(cluster, 1, "login") == [f"login-{n}" for n in range(5)]


def test_acked_lines_are_on_a_majority(cluster):
    producer = Producer("login", cluster.client())
    producer.add([make_line(n) for n in range(5)])
    producer.flush()
    copies = sum(len(cluster.entries(b, "login")) == 5 for b in (1, 2, 3))
    assert copies >= 2


def test_lines_buffered_while_the_leader_is_down_reach_the_new_leader(cluster):
    producer = Producer("login", cluster.client())
    producer.add([make_line(0)])
    assert producer.flush() is True
    cluster.stop(1)
    producer.add([make_line(n) for n in range(1, 4)])
    wait_until(producer.flush, message="the producer to reach the new leader")
    assert cluster.leader("login") == 2
    assert msg_ids(cluster, 2, "login") == [f"login-{n}" for n in range(4)]


def test_lines_stay_buffered_without_a_majority(cluster):
    producer = Producer("login", cluster.client())
    cluster.cut_off(2)
    cluster.cut_off(3)
    producer.add([make_line(0), make_line(1)])
    assert producer.flush() is False
    assert producer.acked == 0
    assert len(producer.pending) == 2

    cluster.reconnect(3)
    wait_until(producer.flush, message="the producer to flush once a majority is back")
    for b in (1, 3):
        wait_until(lambda: msg_ids(cluster, b, "login") == ["login-0", "login-1"], message=f"broker {b} to have both")


def test_lost_ack_is_retried_without_duplicate(cluster):
    transport = cluster.transport()
    producer = Producer("login", cluster.client(transport))
    transport.lose_replies[1] = 1
    producer.add([make_line(0), make_line(1)])
    assert producer.flush() is True
    wait_until(lambda: all(len(cluster.entries(b, "login")) == 2 for b in (1, 2, 3)), message="replication")
    for b in (1, 2, 3):
        assert msg_ids(cluster, b, "login") == ["login-0", "login-1"]


def test_producer_finds_leader_from_wrong_guess(cluster):
    client = cluster.client()
    client.leader["upload"] = 2
    producer = Producer("upload", client)
    producer.add([make_line(0, service="upload")])
    assert producer.flush() is True
    assert msg_ids(cluster, 3, "upload") == ["upload-0"]


def test_flush_stops_after_its_time_budget_and_keeps_the_rest(cluster):
    producer = Producer("login", cluster.client())
    producer.add([make_line(n) for n in range(5)])
    ticks = iter([0.0, 0.0, 0.5, 1.0, 1.5])  # the budget runs out after two lines
    assert producer.flush(budget=1.0, clock=lambda: next(ticks)) is True
    assert producer.acked == 2 and [line["msg_id"] for line in producer.pending] == ["login-2", "login-3", "login-4"]
    assert producer.flush(budget=1.0) is True and not producer.pending


def test_producer_reports_its_send_rate_and_how_old_its_oldest_waiting_line_is(cluster):
    producer = Producer("login", cluster.client())
    assert producer.oldest_waiting() == 0.0
    producer.add([make_line(n, ts=100.0 + n) for n in range(3)])
    assert producer.oldest_waiting(now=112.0) == 12.0
    producer.flush()
    assert producer.oldest_waiting() == 0.0
    assert producer.sent_per_second(window=5.0) == pytest.approx(3 / 5)
    assert producer.sent_per_second(window=5.0, now=time.monotonic() + 10) == 0.0


def test_producer_files_share_status_and_commands(tmp_path):
    files = ProducerFiles(tmp_path, "login")
    assert files.read_control() == {"paused": False}
    files.write_status({"service": "login", "acked": 3, "waiting": 1})
    status = json.loads(files.status_path.read_text())
    assert (status["acked"], status["waiting"]) == (3, 1) and "updated" in status
    files.control_path.write_text(json.dumps({"paused": True}))
    assert files.read_control() == {"paused": True}
    files.control_path.write_text("{half written")
    assert files.read_control() == {"paused": False}
