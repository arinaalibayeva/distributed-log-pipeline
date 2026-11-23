"""Tests for handing leadership back to a partition's first-choice broker, and for broker capacity."""

import asyncio
import threading
import time

import pytest

from broker.node import TransferringError
from broker.server import Workload
from conftest import LocalCluster, make_line, make_node, wait_until

HANDBACK = 5.0
LATER = 10.0


def nodes(leaders, now=0.0):
    """Three brokers where `leaders` says who leads what, with hand-back on."""
    from broker.node import BrokerNode
    return {b: BrokerNode(b, leaders=leaders, handback_after=HANDBACK, now=now) for b in (1, 2, 3)}


def deliver(leader, follower, name="login", now=LATER):
    """One replication message and its reply, as the server and replicator do."""
    m = leader.message_for(name, follower.id, batch=100)
    accepted, length = follower.replicate(
        name, m["leader"], m["epoch"], m["start"], m["entries"], m["commit_index"],
        m["prev_msg_id"], m["prev_epoch"], now=now, to=m["to"], leader_length=m["length"],
    )
    leader.record_reply(name, follower.id, m, accepted, length, now=now, incarnation=follower.incarnation,
                        caught_up=follower.caught_up[name])


def heartbeats(leader, follower, start, end, name="login"):
    """A message every second from `start` to `end`, like the replicator's heartbeats."""
    t = start
    while t <= end:
        deliver(leader, follower, name, now=t)
        t += 1.0


# Broker 2 leads login (whose first choice is broker 1), as after broker 1 crashed.
STANDIN = {"login": 2, "search": 2, "upload": 3}


def test_hands_back_only_after_the_first_choice_is_healthy_for_a_while():
    n = nodes(STANDIN)
    assert n[2].handback_target("login", now=LATER) is None  # nothing heard from broker 1 yet
    heartbeats(n[2], n[1], LATER, LATER + HANDBACK - 1)
    assert n[2].handback_target("login", now=LATER + HANDBACK - 0.5) is None
    deliver(n[2], n[1], now=LATER + HANDBACK)
    assert n[2].handback_target("login", now=LATER + HANDBACK) == 1
    assert n[2].handback_target("search", now=LATER + HANDBACK) is None  # broker 2 is search's first choice


def test_a_first_choice_that_goes_quiet_or_is_rejoining_starts_the_wait_again():
    n = nodes(STANDIN)
    heartbeats(n[2], n[1], LATER, LATER + 4)
    # Broker 1 stops answering for longer than leader_timeout, just before its time is up.
    assert n[2].handback_target("login", now=LATER + 6.0) is None
    heartbeats(n[2], n[1], LATER + 6.0, LATER + 6.0 + HANDBACK - 1)
    assert n[2].handback_target("login", now=LATER + 6.0 + HANDBACK - 1) is None
    deliver(n[2], n[1], now=LATER + 6.0 + HANDBACK)
    assert n[2].handback_target("login", now=LATER + 6.0 + HANDBACK) == 1

    n = nodes(STANDIN)
    n[1].caught_up["login"] = False  # restarted after a crash and not caught up yet
    m = n[2].message_for("login", 1, batch=100)
    n[2].record_reply("login", 1, m, True, 0, now=LATER, caught_up=False)
    assert n[2].handback_target("login", now=LATER + 2 * HANDBACK) is None


def test_no_new_lines_while_handing_over():
    n = nodes(STANDIN)
    n[2].append("login", make_line(0))
    n[2].start_transfer("login", 1, now=LATER)
    with pytest.raises(TransferringError):
        n[2].append("login", make_line(1))
    assert n[2].state()["partitions"]["login"]["handing_over_to"] == 1
    n[2].end_transfer("login", now=LATER)
    assert n[2].append("login", make_line(1)) == 1


def test_handover_vote_ignores_a_recent_leader_and_the_leader_steps_down():
    n = nodes(STANDIN)
    deliver(n[2], n[1], now=LATER)
    deliver(n[2], n[3], now=LATER)
    epoch = n[1].next_epoch("login")
    # A normal takeover is refused: both have just heard from the leader.
    assert n[3].grant("login", 1, epoch, -1, now=LATER)["reason"] == "leader_alive"
    assert n[2].grant("login", 1, epoch, -1, now=LATER)["reason"] == "leader"
    # A handover is agreed to, but the leader only agrees once it is handing over to that broker.
    assert n[3].grant("login", 1, epoch, -1, dry_run=True, now=LATER, transfer=True)["granted"]
    assert n[2].grant("login", 1, epoch, -1, now=LATER, transfer=True)["reason"] == "leader"
    n[2].start_transfer("login", 3, now=LATER)
    assert n[2].grant("login", 1, epoch, -1, now=LATER, transfer=True)["reason"] == "leader"
    n[2].start_transfer("login", 1, now=LATER)
    reply = n[2].grant("login", 1, epoch, -1, now=LATER, transfer=True)
    assert reply["granted"]
    assert not n[2].is_leader("login")
    assert n[2].leaders["login"] == 1 and n[2].transfers["login"] is None


def test_handover_still_needs_a_caught_up_voter():
    n = nodes(STANDIN)
    n[3].caught_up["login"] = False
    epoch = n[1].next_epoch("login")
    assert n[3].grant("login", 1, epoch, -1, now=LATER, transfer=True)["reason"] == "catching_up"


def test_only_the_current_leader_can_ask_for_a_handover():
    n = nodes(STANDIN)
    deliver(n[2], n[1], now=LATER)
    epoch = n[2].partitions["login"].epoch
    assert n[1].ready_to_lead_now("login", 2, epoch)
    assert not n[1].ready_to_lead_now("login", 3, epoch)  # not its leader
    assert not n[1].ready_to_lead_now("login", 2, epoch + 1)  # not the current epoch
    n[1].caught_up["login"] = False
    assert not n[1].ready_to_lead_now("login", 2, epoch)


# ----- Capacity -----

def test_workload_handles_lines_one_at_a_time_at_its_capacity():
    async def run():
        workload = Workload(capacity=50)
        start = time.monotonic()
        await asyncio.gather(*(workload.handle() for _ in range(10)))
        return time.monotonic() - start, workload.stats()

    took, stats = asyncio.run(run())
    assert took >= 10 / 50 * 0.95
    assert stats["capacity"] == 50 and stats["lines_per_s"] == 2.0 and stats["queued"] == 0
    assert stats["busy"] == pytest.approx(2.0 / 50)


def test_workload_without_capacity_takes_no_time():
    async def run():
        workload = Workload()
        await asyncio.gather(*(workload.handle() for _ in range(100)))
        return workload.stats()

    stats = asyncio.run(run())
    assert stats["capacity"] is None and stats["busy"] is None and stats["lines_per_s"] == 20.0


# ----- A real cluster -----

@pytest.fixture
def handback_cluster():
    c = LocalCluster(handback_after=0.5)
    yield c
    c.stop_all()


def test_restarted_first_choice_gets_its_partition_back_without_losing_lines(handback_cluster):
    cluster = handback_cluster
    client = cluster.client()
    acked = []
    stop = threading.Event()

    def produce():
        n = 0
        while not stop.is_set():
            line = make_line(n)
            try:
                client.call("login", "POST", "/partitions/login/append", json=line)
            except Exception:  # no leader for a moment; retry the same line
                time.sleep(0.05)
                continue
            acked.append(line["msg_id"])
            n += 1

    writer = threading.Thread(target=produce)
    writer.start()
    try:
        wait_until(lambda: len(acked) >= 20, message="some lines to be acked")
        cluster.stop(1)
        cluster.wait_for_leader("login", among={2, 3})
        wait_until(lambda: len(acked) >= 60, message="lines to be acked by the stand-in leader")
        cluster.start(1)
        wait_until(lambda: cluster.leader("login") == 1, timeout=10, message="login to be handed back to broker 1")
        count = len(acked)
        wait_until(lambda: len(acked) >= count + 20, message="lines to be acked after the handback")
    finally:
        stop.set()
        writer.join(timeout=10)

    leader = cluster.node(1)
    assert not cluster.node(2).is_leader("login") and not cluster.node(3).is_leader("login")
    committed = [e["line"]["msg_id"] for e in leader.partitions["login"].read()]
    assert len(committed) == len(set(committed))  # nothing stored twice
    assert set(acked) <= set(committed)  # every acked line kept
    wait_until(lambda: all(cluster.entries(b, "login")[:len(committed)] == leader.partitions["login"].entries[:len(committed)]
                           for b in (2, 3)), message="the followers to match the new leader")
