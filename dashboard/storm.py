"""The chaos tests: the dashboard breaks the cluster in many ways at once, then checks it recovers.

There are two, each about a minute of chaos on top of brokers losing and
delaying the messages they send each other (some delays short, some up to
a minute):

- "crashes" (crash and rejoin): the dashboard cuts a leader off, kills a
  broker and starts it again empty, and cuts off another broker while the
  restarted one is still catching up.
- "partitions" (shifting partitions): nobody crashes, but the network
  splits in confusing ways. A leader goes deaf (what it sends gets
  through, but it hears nothing back); another leader is cut off while
  producers can still reach it, so it must not acknowledge anything; then
  it can reach only one of the other two brokers; then brokers are cut
  off, made deaf or made mute (heard by nobody) a few seconds at a time.

Only one broker is ever fully cut off or down at once, so a majority can
always form somewhere. Then each test heals everything and watches until
the cluster is back to normal: every broker up and following the same
leaders, each partition led by its first-choice broker again, every copy
caught up with its leader, and no producer holding lines it couldn't send. Messages delayed before the heal keep arriving for
up to a minute after it, so the cluster has to get back to normal while
they do. Finally it checks that every line a producer was told is stored
is stored: each leader has committed at least as many lines as its
producer has had acknowledged. If the archive consumer is running, it also
checks that the archive files hold every committed line exactly once, in
order, so nothing is lost or doubled on the way from producer to archive.

Throughout, it records how many lines behind its leader each copy of each
partition is, once a second, for the dashboard's chart.

    storm = Storm(ops)
    storm.start("crashes")  # runs in the background on the event loop
    storm.sample(...)       # the dashboard's watcher calls this every second
    storm.view()            # what the page shows
    await storm.stop()      # stop early: heal, and restart a broker it killed
"""

import asyncio
import random
import time

from dashboard.events import IN_SYNC, leader_of

MAX_DELAY = 60.0  # seconds; the longest a message is held back
# Seconds after the heal to wait for the cluster to be back to normal. Producers
# keep making lines through the chaos, so most of this goes on sending the
# hundreds of lines that piled up, with the spare capacity the brokers have.
RECOVERY_LIMIT = 300.0
NORMAL_FOR = 3  # looks in a row the cluster must look normal for
SAMPLES = 400  # most lag samples kept (one a second)
FLAP_ROUNDS = 4  # how many brokers the flapping step breaks, one after another

# Each step is (seconds after the start, what to do, what the page says it
# will do). The targets are picked when the step runs, from who leads what
# at that moment.
SCENARIOS = {
    "crashes": {
        "title": "Crash and rejoin",
        "plan": [
            (0, "noise", f"Lose 20% of messages between brokers and delay 30% by up to {MAX_DELAY:.0f} s"),
            (8, "cut_leader", "Cut off the login leader"),
            (20, "reconnect", "Reconnect it"),
            (26, "kill", "Kill the search leader (its log is lost)"),
            (34, "restart", "Restart it empty"),
            (42, "cut_other", "Cut off another leader while the restarted broker catches up"),
            (54, "reconnect", "Reconnect it"),
            (64, "heal", "Stop the chaos: heal the network"),
        ],
    },
    "partitions": {
        "title": "Shifting partitions",
        "plan": [
            (0, "noise_light", f"Lose 15% of messages between brokers and delay 30% by up to {MAX_DELAY:.0f} s"),
            (6, "deaf_leader", "The login leader goes deaf: what it sends gets through, it hears nothing back"),
            (18, "cut_search", "Restore it, and cut off the search leader; producers can still reach it"),
            (30, "partial", "Let the cut-off broker reach one of the other two, but not the other"),
            (42, "flap", f"Flap: {FLAP_ROUNDS} times, a random broker is cut off, deaf or mute for a few seconds"),
            (58, "heal", "Stop the chaos: heal the network"),
        ],
    },
}

NOISE = {
    "noise": {"drop_rate": 0.2, "delay_rate": 0.3, "max_delay": MAX_DELAY},
    "noise_light": {"drop_rate": 0.15, "delay_rate": 0.3, "max_delay": MAX_DELAY},
}
BREAKS = {"cut": "cut off", "deaf": "deaf (hears nothing)", "mute": "mute (can't be heard)"}


def lags(states, partitions):
    """{partition: {broker ID: lines behind the leader, or None}} for one look at the cluster.

    A broker that doesn't answer, or a partition without a leader, has None.
    """
    result = {}
    for name in partitions:
        leader = leader_of(states, name)
        result[name] = {}
        for b, state in states.items():
            if state is None or leader is None:
                result[name][b] = None
            else:
                result[name][b] = max(0, leader[2] - state["partitions"][name]["length"])
    return result


def problems(states, processes, network, producers, partitions, preference=None):
    """What keeps the cluster from being back to normal; empty when it is.

    `network` lists the parts of the network the dashboard still has broken.
    With `preference` ({partition: broker IDs, first choice first}), each
    partition must also be led by its first choice again.
    """
    found = []
    for b, state in states.items():
        if state is None or (processes is not None and processes.get(b) != "running"):
            found.append(f"broker {b} is down")
    found += network
    for name in partitions:
        leader = leader_of(states, name)
        if leader is None:
            found.append(f"{name} has no leader")
            continue
        if preference is not None and leader[0] != preference[name][0]:
            found.append(f"{name} is led by broker {leader[0]}, not broker {preference[name][0]} yet")
        for b, state in states.items():
            if state is None:
                continue
            copy = state["partitions"][name]
            if b != leader[0] and (copy["leader"] != leader[0] or copy["epoch"] != leader[1]):
                found.append(f"broker {b} doesn't follow the {name} leader yet")
            elif leader[2] - copy["length"] > IN_SYNC:
                found.append(f"broker {b} is {leader[2] - copy['length']} lines behind on {name}")
            elif not copy.get("caught_up", True):
                found.append(f"broker {b} is still rejoining {name}")
    for service, status in producers.items():
        if status and not status.get("stale") and status.get("waiting"):
            found.append(f"the {service} producer has {status['waiting']} lines waiting")
    return found


def lost_lines(states, producers, partitions):
    """Partitions whose leader has committed fewer lines than its producer had acknowledged.

    Returns {partition: (acknowledged, committed)}; empty when nothing was lost.
    A producer counts a line as acknowledged only after it is committed, so
    a leader can be ahead of its producer's count, never behind. New leaders'
    markers are committed entries too, but no producer sent them, so they are
    left out of the count: otherwise a marker could hide a lost line.
    """
    lost = {}
    for name in partitions:
        status = producers.get(name)
        leader = leader_of(states, name)
        if not status or status.get("stale") or leader is None:
            continue
        partition = states[leader[0]]["partitions"][name]
        markers = [m for m in partition.get("markers", []) if m <= partition["commit_index"]]
        committed = partition["commit_index"] + 1 - len(markers)
        if committed < status["acked"]:
            lost[name] = (status["acked"], committed)
    return lost


def archive_problems(name, archived, committed):
    """What's wrong with one partition's archive file; empty when nothing is.

    `archived` is the file's entries in file order; `committed` is the
    (offset, msg_id) of every log line the leader has committed, in offset
    order, leaving out new leaders' markers. The file must hold those lines,
    in that order, with no gaps or repeats, and must have caught up with
    `committed`. It may hold more, committed since `committed` was read.
    """
    found = []
    seen = set()
    for i, entry in enumerate(archived):
        msg_id = entry["line"]["msg_id"]
        if msg_id in seen:
            found.append(f"the {name} archive holds line {msg_id} twice")
            break
        seen.add(msg_id)
        if i >= len(committed):
            break
        offset, expected = committed[i]
        if entry["offset"] != offset:
            found.append(f"the {name} archive has offset {entry['offset']} where offset {offset} belongs")
            break
        if msg_id != expected:
            found.append(f"the {name} archive has a different line at offset {offset} than the cluster")
            break
    if len(archived) < len(committed):
        found.append(f"the {name} archive is missing {len(committed) - len(archived)} committed lines")
    return found


class Storm:
    def __init__(self, ops, scenarios=SCENARIOS, recovery_limit=RECOVERY_LIMIT, check_every=1.0,
                 clock=time.time, rng=None):
        """`ops` is what the storm can do to the cluster (see the end of server.py)."""
        self.ops = ops
        self.scenarios = scenarios
        self.recovery_limit = recovery_limit
        self.check_every = check_every
        self.clock = clock
        self.rng = rng or random.Random()
        self.task = None
        self.scenario = None
        self.plan = []
        self.phase = "idle"  # idle, chaos, recovering, normal, not_recovered, stopped
        self.started = self.healed = self.finished = None
        self.steps = []
        self.result = None
        self.issues = []  # what still keeps the cluster from being back to normal, while recovering
        self.samples = []
        self.peak = {}
        self.killed = None  # the broker it killed, until it restarts it
        self.broken = set()  # brokers whose network it broke, until it reconnects them
        self.restarted = None  # the broker it restarted empty

    @property
    def running(self):
        return self.phase in ("chaos", "recovering")

    def start(self, scenario="crashes"):
        """Start a chaos test in the background. Returns False if one is already running."""
        if self.running:
            return False
        self.scenario = scenario
        self.plan = self.scenarios[scenario]["plan"]
        self.phase = "chaos"
        self.started = self.clock()
        self.healed = self.finished = self.result = None
        self.issues = []
        self.steps = [{"at": at, "plan": text, "did": None, "time": None} for at, _, text in self.plan]
        self.samples = []
        self.peak = {}
        self.killed = self.restarted = None
        self.broken = set()
        self.task = asyncio.create_task(self._run())
        return True

    async def stop(self):
        """Stop a running chaos test: heal the network and restart a broker it killed."""
        if not self.running:
            return False
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        await self._undo()
        self.phase = "stopped"
        self.finished = self.clock()
        self.result = "Stopped early; the network was healed"
        self.ops.event("action", "stopped the chaos test")
        return True

    async def _undo(self):
        await self.ops.heal()
        if self.killed is not None:
            await self.ops.restart(self.killed)
            self.killed = None
        self.broken = set()

    def sample(self, states, partitions):
        """Record how far behind each copy is, while the chaos test runs."""
        if not self.running:
            return
        current = lags(states, partitions)
        self.samples.append({"t": round(self.clock() - self.started, 1), "lag": current})
        del self.samples[:-SAMPLES]
        for name, copies in current.items():
            peaks = self.peak.setdefault(name, {})
            for b, lag in copies.items():
                if lag is not None:
                    peaks[b] = max(peaks.get(b, 0), lag)

    def view(self):
        return {
            "scenario": self.scenario,
            "title": self.scenarios[self.scenario]["title"] if self.scenario else None,
            "scenarios": {key: s["title"] for key, s in self.scenarios.items()},
            "phase": self.phase,
            "started": self.started,
            "healed": self.healed,
            "finished": self.finished,
            "steps": self.steps,
            "result": self.result,
            "issues": self.issues if self.phase == "recovering" else [],
            "samples": self.samples,
            "peak": self.peak,
            "recovery_limit": self.recovery_limit,
        }

    async def _run(self):
        try:
            for i, (step, (at, action, _)) in enumerate(zip(self.steps, self.plan)):
                await asyncio.sleep(max(0.0, self.started + at - self.clock()))
                # A step may last until the next one is due (flapping does).
                until = self.started + self.plan[i + 1][0] if i + 1 < len(self.plan) else self.clock()
                step["did"] = await self._do(action, until)
                step["time"] = self.clock()
            self.phase = "recovering"
            self.healed = self.clock()
            await self._wait_for_normal()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # report it on the page rather than die silently
            self.phase = "not_recovered"
            self.finished = self.clock()
            self.result = f"The chaos test failed to run: {exc!r}"
            await self._undo()

    async def _do(self, action, until):
        """Carry out one step; return what was done, for the page."""
        ops = self.ops
        if action in NOISE:
            settings = NOISE[action]
            await ops.network(**settings)
            return f"Brokers now lose {settings['drop_rate']:.0%} of their messages and delay " \
                   f"{settings['delay_rate']:.0%} by up to {settings['max_delay']:.0f} s"
        if action in ("cut_leader", "cut_other"):
            states = await ops.states()
            names = ["login"] if action == "cut_leader" else ["upload", "login", "search"]
            target, why = self._pick(states, names, avoid={self.restarted})
            if target is None:
                return "Skipped the cut-off: no broker could be cut off"
            await ops.cut_off(target)
            self.broken.add(target)
            return f"Cut off broker {target} ({why})"
        if action == "reconnect":
            if not self.broken:
                return "Nothing to reconnect"
            restored = await self._reconnect_all()
            return f"Reconnected broker {restored}"
        if action == "kill":
            states = await ops.states()
            target, why = self._pick(states, ["search"])
            if target is None:
                return "Skipped the kill: no broker is up"
            await ops.kill(target)
            self.killed = target
            return f"Killed broker {target} ({why})"
        if action == "restart":
            if self.killed is None:
                return "Nothing to restart"
            target, self.killed = self.killed, None
            await ops.restart(target)
            self.restarted = target
            return f"Restarted broker {target} with an empty log"
        if action == "deaf_leader":
            states = await ops.states()
            target, why = self._pick(states, ["login"])
            if target is None:
                return "Skipped: no broker is up"
            await ops.one_way(target, "deaf")
            self.broken.add(target)
            return f"Broker {target} ({why}) went deaf: what it sends gets through, it hears nothing back"
        if action == "cut_search":
            restored = await self._reconnect_all()
            states = await ops.states()
            target, why = self._pick(states, ["search"])
            if target is None:
                return "Skipped the cut-off: no broker is up"
            await ops.cut_off(target)
            self.broken.add(target)
            done = f"Cut off broker {target} ({why}); producers can still reach it"
            return (f"Restored broker {restored}. " if restored else "") + done
        if action == "partial":
            if not self.broken:
                return "Skipped: no broker is cut off"
            cut = next(iter(self.broken))
            states = await ops.states()
            other, _ = self._pick(states, ["login", "upload", "search"], avoid={cut})
            if other is None:
                return "Skipped: no other broker is up"
            await ops.reconnect(cut)
            await ops.cut_link(cut, other)
            return f"Broker {cut} can now reach every broker but {other}, and {other} can't reach it"
        if action == "flap":
            await self._reconnect_all()
            return await self._flap(until)
        if action == "heal":
            await ops.heal()
            self.broken = set()
            return "Healed the network: no more lost or delayed messages (late ones still arrive)"
        raise ValueError(f"unknown step {action}")

    async def _reconnect_all(self):
        """Undo every network break this test made; return the brokers, in words ("" if none)."""
        restored = sorted(self.broken)
        for b in restored:
            await self.ops.reconnect(b)
        self.broken = set()
        return ", ".join(map(str, restored))

    async def _flap(self, until):
        """Break a random broker's network for a while, then restore it, FLAP_ROUNDS times before `until`."""
        rounds = max(1, FLAP_ROUNDS)
        each = max(0.0, until - self.clock()) / rounds
        done = []
        for _ in range(rounds):
            states = await self.ops.states()
            up = [b for b, s in states.items() if s is not None]
            if not up:
                await asyncio.sleep(each)
                continue
            target = self.rng.choice(up)
            kind = self.rng.choice(list(BREAKS))
            if kind == "cut":
                await self.ops.cut_off(target)
            else:
                await self.ops.one_way(target, kind)
            self.broken.add(target)
            done.append(f"{target} {kind}")
            await asyncio.sleep(each / 2)
            await self._reconnect_all()
            await asyncio.sleep(each / 2)
        return "Flapped, each for a few seconds: broker " + ", broker ".join(done)

    def _pick(self, states, names, avoid=()):
        """The leader of the first of `names` that has one outside `avoid`, or else any other broker that is up.

        Returns (broker ID, why it was picked), or (None, None) if no broker fits.
        """
        for name in names:
            leader = leader_of(states, name)
            if leader and leader[0] not in avoid:
                return leader[0], f"the {name} leader"
        others = [b for b, s in states.items() if s is not None and b not in avoid]
        return (others[0], "a follower") if others else (None, None)

    async def _wait_for_normal(self):
        ops = self.ops
        good = 0
        while True:
            # Producers first: a line they count as acknowledged is committed
            # by the time the brokers are asked, so a leader that has fewer
            # really lost some.
            producers = ops.producers()
            states = await ops.states()
            issues = problems(states, ops.processes(), ops.network_trouble(), producers, ops.partitions,
                              getattr(ops, "preference", None))
            self.issues = issues
            good = good + 1 if not issues else 0
            waited = self.clock() - self.healed
            if good >= NORMAL_FOR:
                self.finished = self.clock()
                lost = lost_lines(states, producers, ops.partitions)
                if lost:
                    self.phase = "not_recovered"
                    self.result = "Lost acknowledged lines: " + "; ".join(
                        f"{name} acknowledged {acked} but stored {stored}" for name, (acked, stored) in lost.items())
                    ops.event("down", f"chaos test failed: {self.result[0].lower()}{self.result[1:]}")
                    return
                check_archive = getattr(ops, "check_archive", None)
                archive = await check_archive() if check_archive else None
                if archive:
                    self.phase = "not_recovered"
                    self.result = "The archive doesn't match the cluster: " + "; ".join(archive[:3])
                    ops.event("down", f"chaos test failed: {self.result[0].lower()}{self.result[1:]}")
                    return
                late = sum((s or {}).get("messages", {}).get("late_in_flight", 0) for s in states.values())
                self.phase = "normal"
                # Short, for one line on the dashboard: how long recovery took after
                # the heal, that every acknowledged line is stored, and that the
                # archive holds each committed line exactly once.
                self.result = f"Recovered in {waited:.0f} s"
                if late:
                    self.result += f" · {late} late messages still on their way"
                acked = sum(p["acked"] for p in producers.values() if p and not p.get("stale"))
                if acked:
                    self.result += f" · all {acked:,} lines kept"
                if archive == []:
                    self.result += " · archived once each"
                ops.event("sync", f"chaos test passed: {self.result[0].lower()}{self.result[1:]}")
                return
            if waited > self.recovery_limit:
                self.phase = "not_recovered"
                self.finished = self.clock()
                self.result = f"Not back to normal {self.recovery_limit:.0f} s after the chaos stopped: " \
                              + "; ".join(issues[:3])
                ops.event("down", f"chaos test failed: {self.result[0].lower()}{self.result[1:]}")
                return
            await asyncio.sleep(self.check_every)
