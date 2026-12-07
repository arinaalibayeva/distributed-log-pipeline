"""Tests for the chaos test runner (dashboard/storm.py), against a fake cluster."""

import asyncio
import random
from types import SimpleNamespace

from dashboard.storm import SCENARIOS, Storm, archive_problems, lags, lost_lines, problems

PARTITIONS = ["login", "search", "upload"]
LEADERS = {"login": 1, "search": 2, "upload": 3}


def state(lengths, leaders=LEADERS, epoch=1, caught_up=True, me=None):
    """One broker's /state: `lengths` is {partition: length}, every line committed."""
    return {"partitions": {
        name: {"role": "leader" if me is not None and leaders[name] == me else "follower",
               "leader": leaders[name], "epoch": epoch, "length": lengths.get(name, 10),
               "commit_index": lengths.get(name, 10) - 1, "caught_up": caught_up}
        for name in PARTITIONS
    }, "messages": {"late_in_flight": 0}}


def healthy():
    return {b: state({}, me=b) for b in (1, 2, 3)}


def test_lags_count_lines_behind_the_leader_and_none_for_unknowns():
    states = healthy()
    states[2] = state({"login": 4}, me=2)
    states[3] = None
    assert lags(states, ["login"]) == {"login": {1: 0, 2: 6, 3: None}}
    no_leader = {b: state({}, leaders={n: None for n in PARTITIONS}) for b in (1, 2)}
    assert lags(no_leader, ["login"]) == {"login": {1: None, 2: None}}


def test_problems_is_empty_only_when_everything_is_back_to_normal():
    running = {1: "running", 2: "running", 3: "running"}
    assert problems(healthy(), running, [], {}, PARTITIONS) == []

    states = healthy()
    states[3] = state({"login": 2}, me=3)
    assert "broker 3 is 8 lines behind on login" in problems(states, running, [], {}, PARTITIONS)
    states[3] = state({}, me=3, caught_up=False)
    assert "broker 3 is still rejoining login" in problems(states, running, [], {}, PARTITIONS)
    states[3] = state({}, me=3, epoch=0)
    assert "broker 3 doesn't follow the login leader yet" in problems(states, running, [], {}, PARTITIONS)
    assert problems(healthy(), {**running, 2: "stopped"}, [], {}, PARTITIONS) == ["broker 2 is down"]
    assert problems(healthy(), running, ["broker 1 hears nothing"], {}, PARTITIONS) == ["broker 1 hears nothing"]
    producers = {"login": {"waiting": 3, "stale": False}, "search": {"waiting": 9, "stale": True}}
    assert problems(healthy(), running, [], producers, PARTITIONS) == ["the login producer has 3 lines waiting"]


def test_lost_lines_compares_each_leaders_commits_with_its_producers_acks():
    producers = {"login": {"acked": 10}, "search": {"acked": 12}, "upload": {"acked": 99, "stale": True}}
    assert lost_lines(healthy(), producers, PARTITIONS) == {"search": (12, 10)}
    assert lost_lines(healthy(), {"login": {"acked": 7}}, PARTITIONS) == {}  # ahead is fine: acks in flight


def test_lost_lines_leaves_out_committed_markers():
    states = healthy()
    states[1]["partitions"]["login"]["markers"] = [3, 9, 12]  # 12 is past the commit index
    assert lost_lines(states, {"login": {"acked": 9}}, PARTITIONS) == {"login": (9, 8)}
    assert lost_lines(states, {"login": {"acked": 8}}, PARTITIONS) == {}


class FakeCluster:
    """Records what a chaos test does, and answers like a cluster that recovers once healed."""

    def __init__(self, recovers=True, acked=None):
        self.calls = []
        self.recovers = recovers
        self.acked = acked or {}
        self.healed = False
        self.broken = {}  # broker -> how its network is broken
        self.down = set()
        self.events = []

    async def states(self):
        if self.healed and self.recovers and not self.down:
            return healthy()
        states = healthy()
        states[2] = state({"login": 3}, me=2)  # behind while things are broken
        for b in self.down:
            states[b] = None
        return states

    def ops(self):
        async def record(name, *args):
            self.calls.append((name, *args))

        async def network(**settings):
            self.healed = False
            await record("network", settings["drop_rate"])

        async def cut_off(b):
            self.broken[b] = "cut"
            await record("cut_off", b)

        async def one_way(b, direction):
            self.broken[b] = direction
            await record("one_way", b, direction)

        async def cut_link(a, b):
            self.broken[a] = f"link {b}"
            await record("cut_link", a, b)

        async def reconnect(b):
            self.broken.pop(b, None)
            await record("reconnect", b)

        async def kill(b):
            self.down.add(b)
            await record("kill", b)

        async def restart(b):
            self.down.discard(b)
            await record("restart", b)

        async def heal():
            self.healed = True
            self.broken.clear()
            await record("heal")

        return SimpleNamespace(
            partitions=PARTITIONS, states=self.states,
            processes=lambda: {b: "stopped" if b in self.down else "running" for b in (1, 2, 3)},
            network_trouble=lambda: [f"broker {b} {how}" for b, how in sorted(self.broken.items())],
            producers=lambda: {name: {"acked": n, "waiting": 0} for name, n in self.acked.items()},
            event=lambda kind, text: self.events.append((kind, text)),
            network=network, cut_off=cut_off, one_way=one_way, cut_link=cut_link, reconnect=reconnect,
            kill=kill, restart=restart, heal=heal,
        )


# Both chaos tests, each squeezed from about a minute into well under a second.
FAST = {key: {**s, "plan": [(at / 100, action, text) for at, action, text in s["plan"]]}
        for key, s in SCENARIOS.items()}


def run(storm, scenario, until):
    async def scenario_run():
        assert storm.start(scenario)
        for _ in range(500):
            storm.sample(await storm.ops.states(), PARTITIONS)
            if until(storm):
                break
            await asyncio.sleep(0.01)
        await asyncio.gather(storm.task, return_exceptions=True)
    asyncio.run(scenario_run())


def test_crash_test_breaks_everything_then_reports_back_to_normal():
    cluster = FakeCluster(acked={"login": 10})
    storm = Storm(cluster.ops(), scenarios=FAST, check_every=0.01)
    run(storm, "crashes", lambda s: s.phase in ("normal", "not_recovered"))
    assert storm.phase == "normal"
    assert storm.result.startswith("Recovered in")
    assert storm.result.endswith("all 10 lines kept")
    assert [c[0] for c in cluster.calls] == ["network", "cut_off", "reconnect", "kill", "restart",
                                             "cut_off", "reconnect", "heal"]
    assert cluster.calls[1] == ("cut_off", 1)  # login's leader
    assert cluster.calls[3] == ("kill", 2)  # search's leader
    assert cluster.calls[5] == ("cut_off", 3)  # upload's leader, not the restarted broker 2
    assert all(step["did"] for step in storm.steps)
    assert storm.peak["login"][2] == 7  # broker 2 was 7 lines behind on login while things were broken
    assert any(kind == "sync" and "chaos test passed" in text for kind, text in cluster.events)
    assert storm.view()["title"] == "Crash and rejoin"


def test_partition_test_goes_deaf_cuts_off_splits_and_flaps():
    cluster = FakeCluster()
    storm = Storm(cluster.ops(), scenarios=FAST, check_every=0.01, rng=random.Random(4))
    run(storm, "partitions", lambda s: s.phase in ("normal", "not_recovered"))
    assert storm.phase == "normal", storm.result
    calls = cluster.calls
    assert calls[:6] == [
        ("network", 0.15),
        ("one_way", 1, "deaf"),  # login's leader goes deaf
        ("reconnect", 1), ("cut_off", 2),  # then search's leader is cut off
        ("reconnect", 2), ("cut_link", 2, 1),  # then it can reach broker 3 only
    ]
    flaps = [c for c in calls[6:-1] if c[0] in ("cut_off", "one_way")]
    assert len(flaps) == 4
    assert all(c[1] in (1, 2, 3) for c in flaps)
    assert calls[-1] == ("heal",)
    assert cluster.broken == {}
    assert storm.steps[4]["did"].startswith("Flapped")


def test_a_chaos_test_fails_if_acknowledged_lines_are_missing():
    cluster = FakeCluster(acked={"search": 12})  # the leaders only ever commit 10 lines
    storm = Storm(cluster.ops(), scenarios=FAST, check_every=0.01)
    run(storm, "crashes", lambda s: s.phase in ("normal", "not_recovered"))
    assert storm.phase == "not_recovered"
    assert storm.result == "Lost acknowledged lines: search acknowledged 12 but stored 10"


def test_a_chaos_test_says_so_when_the_cluster_doesnt_recover():
    cluster = FakeCluster(recovers=False)
    storm = Storm(cluster.ops(), scenarios=FAST, check_every=0.01, recovery_limit=0.1)
    run(storm, "crashes", lambda s: s.phase == "not_recovered")
    assert storm.phase == "not_recovered"
    assert "broker 2 is 7 lines behind on login" in storm.result


def test_stopping_early_heals_and_restarts_the_killed_broker():
    cluster = FakeCluster()
    slow = {"crashes": {"title": "t", "plan": [(0, "kill", "kill"), (60, "restart", "restart")]}}
    storm = Storm(cluster.ops(), scenarios=slow)

    async def scenario():
        assert storm.start("crashes")
        assert not storm.start("crashes")  # one at a time
        await asyncio.sleep(0.05)
        assert cluster.down == {2}
        assert await storm.stop()
        assert not await storm.stop()

    asyncio.run(scenario())
    assert storm.phase == "stopped"
    assert cluster.down == set()
    assert cluster.healed


def test_problems_can_require_each_partition_back_with_its_first_choice():
    running = {1: "running", 2: "running", 3: "running"}
    preference = {"login": [1, 2, 3], "search": [2, 3, 1], "upload": [3, 1, 2]}
    assert problems(healthy(), running, [], {}, PARTITIONS, preference) == []
    stand_in = {"login": 2, "search": 2, "upload": 3}
    states = {b: state({}, leaders=stand_in, me=b) for b in (1, 2, 3)}
    assert problems(states, running, [], {}, PARTITIONS, preference) == ["login is led by broker 2, not broker 1 yet"]
    assert problems(states, running, [], {}, PARTITIONS) == []  # without a preference, any leader will do


def test_view_lists_what_recovery_still_waits_for_only_while_recovering():
    storm = Storm(FakeCluster().ops())
    storm.issues = ["the login producer has 40 lines waiting"]
    storm.phase = "recovering"
    assert storm.view()["issues"] == ["the login producer has 40 lines waiting"]
    storm.phase = "normal"
    assert storm.view()["issues"] == []


def archived(*msg_ids, offsets=None):
    offsets = offsets or range(len(msg_ids))
    return [{"offset": o, "line": {"msg_id": m}} for o, m in zip(offsets, msg_ids)]


def committed(*msg_ids, offsets=None):
    return list(zip(offsets or range(len(msg_ids)), msg_ids))


def test_archive_problems_finds_gaps_repeats_wrong_lines_and_missing_lines():
    assert archive_problems("login", archived("a", "b", "c"), committed("a", "b", "c")) == []
    assert archive_problems("login", archived("a", "b", "c", "d"), committed("a", "b", "c")) == []  # committed since the read
    assert archive_problems("login", archived("a", "c", offsets=[0, 2]), committed("a", "b", "c")) == [
        "the login archive has offset 2 where offset 1 belongs",
        "the login archive is missing 1 committed lines",
    ]
    assert archive_problems("login", archived("a", "a"), committed("a", "b")) == ["the login archive holds line a twice"]
    assert archive_problems("login", archived("a", "x"), committed("a", "b")) == [
        "the login archive has a different line at offset 1 than the cluster"]
    assert archive_problems("login", archived("a"), committed("a", "b", "c")) == [
        "the login archive is missing 2 committed lines"]


def test_archive_problems_expects_the_offsets_markers_take_up_to_be_skipped():
    # A new leader's marker sits at offset 1: consumers skip it.
    lines = committed("a", "b", "c", offsets=[0, 2, 3])
    assert archive_problems("login", archived("a", "b", "c", offsets=[0, 2, 3]), lines) == []
    assert archive_problems("login", archived("a", "b", "c"), lines) == [
        "the login archive has offset 1 where offset 2 belongs"]


def run_with_archive(result):
    cluster = FakeCluster(acked={"login": 10})
    ops = cluster.ops()

    async def check_archive():
        return result

    ops.check_archive = check_archive
    storm = Storm(ops, scenarios=FAST, check_every=0.01)
    run(storm, "crashes", lambda s: s.phase in ("normal", "not_recovered"))
    return storm


def test_chaos_test_passes_only_if_the_archive_matches_the_cluster():
    storm = run_with_archive([])
    assert storm.phase == "normal" and storm.result.endswith("all 10 lines kept · archived once each")
    storm = run_with_archive(["the login archive holds line a twice"])
    assert storm.phase == "not_recovered"
    assert storm.result == "The archive doesn't match the cluster: the login archive holds line a twice"
    storm = run_with_archive(None)  # no archive consumer running: nothing to check
    assert storm.phase == "normal" and "archived" not in storm.result
