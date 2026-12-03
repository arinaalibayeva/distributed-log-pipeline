"""Measures how the cluster behaves under failures, and draws graphs for the report.

    pip install -r requirements-measure.txt   # matplotlib, for the graphs
    python scripts/measure.py                 # every experiment, then the graphs (about 45 minutes)
    python scripts/measure.py takeover        # just one: takeover, loss or plots
    python scripts/measure.py --quick         # fewer and shorter runs, to check it works

It starts its own three brokers on the usual ports (stop the demo first),
the same way the dashboard does, and sends lines to them like the
producers do. Everything lands in results/:

- takeover.csv: one row per crash of the login leader. How long until
  another broker leads, how long until a line is accepted again, how many
  lines piled up, and how long until the crashed broker got login back and
  the backlog was gone.
- takeover_backlog.csv: lines waiting at the login and search producers,
  ten times a second, through every crash.
- loss.csv: one row per run at 0%, 10%, 30% and 50% message loss between
  brokers, with and without the capacity limit: lines acknowledged a
  second, acknowledgement latency, and how often leadership changed.
- *.png: the graphs, and summary.md: the numbers in words.

Message loss here is only between brokers (see broker/chaos.py): producers
always reach the brokers.
"""

import argparse
import csv
import json
import statistics
import sys
import threading
import time
import uuid
from collections import deque
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from broker import config  # noqa: E402
from broker.client import ClusterClient, NoLeaderAvailable  # noqa: E402
from dashboard.server import BrokerProcesses  # noqa: E402

RESULTS = Path("results")
LOSS_RATES = [0.0, 0.1, 0.3, 0.5]
PRODUCER_RATE = 5.0  # lines a second each service makes, as in the demo


# ----- The cluster -----

class Cluster:
    """Three real broker processes, started and killed like the dashboard does."""

    def __init__(self, capacity=config.CAPACITY, log_dir=RESULTS / "logs"):
        extra = ["--capacity", str(capacity or 0)]
        self.processes = BrokerProcesses(command=lambda b: [sys.executable, "-m", "broker.server", str(b)] + extra,
                                         log_dir=log_dir)
        self.http = httpx.Client(timeout=0.5)

    def start(self):
        for url in config.BROKERS.values():
            try:
                self.http.get(f"{url}/state")
            except httpx.TransportError:
                continue
            sys.exit(f"a broker already answers at {url}; stop the demo cluster first")
        self.processes.start_all()
        self.wait_until(self.settled, 60, "the cluster to start")

    def stop(self):
        self.processes.kill_all()
        self.http.close()

    def states(self):
        states = {}
        for b, url in config.BROKERS.items():
            try:
                states[b] = self.http.get(f"{url}/state").json()
            except (httpx.HTTPError, ValueError):
                states[b] = None
        return states

    def leader(self, name, states=None):
        """(broker, epoch) that leads `name` in the newest epoch, or None."""
        states = states or self.states()
        leading = [(s["partitions"][name]["epoch"], b) for b, s in states.items()
                   if s and s["partitions"][name]["role"] == "leader"]
        return (max(leading)[1], max(leading)[0]) if leading else None

    def epochs(self):
        """{partition: newest epoch any broker knows}."""
        states = [s for s in self.states().values() if s]
        return {name: max(s["partitions"][name]["epoch"] for s in states) for name in config.PARTITIONS}

    def settled(self):
        """Every broker up, every partition led by its first choice, every copy caught up."""
        states = self.states()
        if any(s is None for s in states.values()):
            return False
        for name in config.PARTITIONS:
            leader = self.leader(name, states)
            if leader is None or leader[0] != config.PREFERENCE[name][0]:
                return False
            length = states[leader[0]]["partitions"][name]["length"]
            for s in states.values():
                copy = s["partitions"][name]
                if not copy["caught_up"] or length - copy["length"] > 2:
                    return False
        return True

    def set_loss(self, rate):
        for url in config.BROKERS.values():
            try:
                self.http.post(f"{url}/admin/chaos", json={"drop_rate": rate})
            except httpx.HTTPError:
                pass

    @staticmethod
    def wait_until(condition, timeout, what):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if condition():
                return True
            time.sleep(0.05)
        print(f"  gave up waiting for {what} after {timeout:.0f} s", flush=True)
        return False


# ----- Load -----

class Sender(threading.Thread):
    """Sends one service's lines in order, like a producer.

    With a `rate`, it makes that many lines a second whatever happens, and
    lines it can't send yet wait in `pending` (open loop, like the demo's
    producers). Without one, it sends the next line as soon as the last is
    acknowledged, to find out how fast the cluster can go (closed loop).
    Every acknowledgement is recorded as (when, seconds since the line was made).
    """

    def __init__(self, service, rate=None):
        super().__init__(daemon=True)
        self.service = service
        self.rate = rate
        self.client = ClusterClient()
        self.pending = deque()  # (made at, line)
        self.acks = []  # (acked at, latency)
        self.stopping = threading.Event()

    def make_line(self):
        line = {"msg_id": f"{self.service}-{uuid.uuid4()}", "service": self.service, "level": "INFO",
                "text": "measurement line", "ts": time.time()}
        self.pending.append((time.monotonic(), line))

    def run(self):
        due, last = 0.0, time.monotonic()
        path = f"/partitions/{self.service}/append"
        while not self.stopping.is_set():
            now = time.monotonic()
            if self.rate:
                due += (now - last) * self.rate
                while due >= 1:
                    self.make_line()
                    due -= 1
            elif not self.pending:
                self.make_line()
            last = now
            if not self.pending:
                time.sleep(0.005)
                continue
            made, line = self.pending[0]
            try:
                self.client.call(self.service, "POST", path, json=line)
            except NoLeaderAvailable:
                time.sleep(0.05)
                continue
            except httpx.HTTPError:
                time.sleep(0.05)
                continue
            done = time.monotonic()
            self.pending.popleft()
            self.acks.append((done, done - made))

    def stop(self):
        self.stopping.set()
        self.join(timeout=5)
        self.client.http.close()


def start_senders(services, rate=None, per_service=1):
    senders = [Sender(s, rate) for s in services for _ in range(per_service)]
    for sender in senders:
        sender.start()
    return senders


# ----- Experiment 1: a leader crashes -----

def takeover(trials, outage=10.0):
    """Crash the login leader `trials` times while producers send 5 lines a second each.

    Each trial kills broker 1 (login's first choice), keeps it down for
    `outage` seconds, restarts it empty, and waits until it has login back
    and the producers' backlogs are gone.
    """
    print(f"takeover: {trials} crashes of the login leader", flush=True)
    cluster = Cluster()
    cluster.start()
    senders = start_senders(config.PARTITIONS, rate=PRODUCER_RATE)
    by_service = {s.service: s for s in senders}
    rows, samples = [], []
    try:
        time.sleep(5)
        for trial in range(1, trials + 1):
            cluster.wait_until(lambda: cluster.settled() and all(len(s.pending) < 3 for s in senders), 120,
                               "the cluster to settle")
            row = run_crash(cluster, by_service, trial, outage, samples)
            rows.append(row)
            print("  trial {trial}: new leader {leader_s} s, writes again {writes_s} s, peak backlog {peak_login} "
                  "login / {peak_search} search, handback {handback_s} s after restart, drained {drained_s} s "
                  "after restart".format(**row), flush=True)
    finally:
        for sender in senders:
            sender.stop()
        cluster.stop()
    write_csv("takeover.csv", rows)
    write_csv("takeover_backlog.csv", samples)


def run_crash(cluster, senders, trial, outage, samples):
    login, search = senders["login"], senders["search"]
    old = cluster.leader("login")
    start = time.monotonic()
    marks = {}
    peak = {"login": 0, "search": 0}

    def sample():
        t = time.monotonic() - start
        for name in ("login", "search"):
            waiting = len(senders[name].pending)
            peak[name] = max(peak[name], waiting)
            samples.append({"trial": trial, "t": round(t, 2), "service": name, "waiting": waiting})

    def watch(until, timeout):
        """Sample until `until()` is true; return seconds since the kill, or None after `timeout`."""
        deadline = time.monotonic() + timeout
        next_sample = time.monotonic()
        while time.monotonic() < deadline:
            if time.monotonic() >= next_sample:
                sample()
                next_sample += 0.1
            if until():
                return round(time.monotonic() - start, 2)
            time.sleep(0.02)
        return None

    acked_before = len(login.acks)
    cluster.processes.kill(old[0])
    marks["leader"] = watch(lambda: (lambda l: l is not None and l[1] > old[1])(cluster.leader("login")), 30)
    marks["writes"] = watch(lambda: any(t > start + 0.02 for t, _ in login.acks[acked_before:]), 30)
    watch(lambda: False, max(0.0, outage - (time.monotonic() - start)))
    restart = round(time.monotonic() - start, 2)
    cluster.processes.start(old[0], rejoin=True)
    marks["handback"] = watch(lambda: (cluster.leader("login") or (None,))[0] == old[0], 60)
    marks["drained"] = watch(lambda: len(login.pending) < 3 and len(search.pending) < 3, 120)
    watch(lambda: False, 2)  # a little of the calm after, for the graph

    def since_restart(t):
        return None if t is None else round(t - restart, 2)

    return {
        "trial": trial,
        "leader_s": marks["leader"],
        "writes_s": marks["writes"],
        "restart_s": restart,
        "peak_login": peak["login"],
        "peak_search": peak["search"],
        "handback_s": since_restart(marks["handback"]),
        "drained_s": since_restart(marks["drained"]),
    }


# ----- Experiment 2: message loss -----

def loss(runs, seconds):
    """Throughput and latency at each loss rate, with and without the capacity limit.

    Two senders per service send as fast as their lines are acknowledged,
    so the numbers show what the cluster can do, not what the producers ask.
    """
    rows = []
    for label, capacity in (("capacity limit (8 lines/s per broker)", config.CAPACITY), ("no capacity limit", None)):
        print(f"loss: {label}", flush=True)
        cluster = Cluster(capacity=capacity)
        cluster.start()
        try:
            for rate in LOSS_RATES:
                for run in range(1, runs + 1):
                    cluster.set_loss(0.0)
                    cluster.wait_until(cluster.settled, 90, "the cluster to settle")
                    row = run_loss(cluster, rate, seconds)
                    row.update({"capacity": "on" if capacity else "off", "loss": rate, "run": run})
                    rows.append(row)
                    print(f"  {rate:.0%} loss, run {run}: {row['lines_per_s']} lines/s, latency median "
                          f"{row['p50_ms']} ms, 95th {row['p95_ms']} ms, 99th {row['p99_ms']} ms, "
                          f"{row['leader_changes']} leader changes", flush=True)
        finally:
            cluster.stop()
    write_csv("loss.csv", rows)


def run_loss(cluster, rate, seconds, warmup=3.0):
    cluster.set_loss(rate)
    epochs = cluster.epochs()
    senders = start_senders(config.PARTITIONS, per_service=2)
    try:
        time.sleep(warmup)
        begin = time.monotonic()
        time.sleep(seconds)
        end = time.monotonic()
    finally:
        for sender in senders:
            sender.stop()
    cluster.set_loss(0.0)
    latencies = sorted(lat for s in senders for t, lat in s.acks if begin <= t < end)
    after = cluster.epochs()
    # The longest any partition went without an acknowledgement.
    gaps = []
    for name in config.PARTITIONS:
        times = sorted(t for s in senders if s.service == name for t, _ in s.acks if begin <= t < end)
        edges = [begin] + times + [end]
        gaps.append(max(b - a for a, b in zip(edges, edges[1:])))
    return {
        "lines_per_s": round(len(latencies) / (end - begin), 1),
        "p50_ms": percentile_ms(latencies, 50),
        "p95_ms": percentile_ms(latencies, 95),
        "p99_ms": percentile_ms(latencies, 99),
        "longest_gap_s": round(max(gaps), 2),
        "leader_changes": sum(after[n] - epochs[n] for n in config.PARTITIONS),
    }


def percentile_ms(sorted_values, p):
    """The p-th percentile of `sorted_values` (seconds), in milliseconds; None if there are none."""
    if not sorted_values:
        return None
    index = min(len(sorted_values) - 1, max(0, round(p / 100 * (len(sorted_values) - 1))))
    return round(sorted_values[index] * 1000, 1)


# ----- Files -----

def write_csv(name, rows):
    RESULTS.mkdir(exist_ok=True)
    if not rows:
        return
    with (RESULTS / name).open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {RESULTS / name}", flush=True)


def read_csv(name):
    path = RESULTS / name
    if not path.exists():
        return []
    with path.open() as f:
        return [{k: _number(v) for k, v in row.items()} for row in csv.DictReader(f)]


def _number(text):
    if text in ("", "None"):
        return None
    try:
        return int(text)
    except ValueError:
        try:
            return float(text)
        except ValueError:
            return text


# ----- Graphs -----

# The reference palette's first three categorical slots, on a light surface.
BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"
INK, INK_2, MUTED, GRID, SURFACE = "#0b0b0b", "#52514e", "#8a8984", "#e4e3df", "#fcfcfb"


def plots():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "font.size": 10, "text.color": INK, "axes.labelcolor": INK_2, "axes.edgecolor": GRID,
        "xtick.color": INK_2, "ytick.color": INK_2, "axes.grid": True, "grid.color": GRID,
        "grid.linewidth": 0.8, "axes.spines.top": False, "axes.spines.right": False,
        "axes.titlesize": 12, "axes.titleweight": "bold", "axes.titlelocation": "left",
        "legend.frameon": False,
    })
    takeovers = read_csv("takeover.csv")
    backlog = read_csv("takeover_backlog.csv")
    losses = read_csv("loss.csv")
    if takeovers:
        plot_takeover_times(plt, takeovers)
    if takeovers and backlog:
        plot_backlog(plt, takeovers, backlog)
    if losses:
        plot_throughput(plt, losses)
        plot_latency(plt, losses)
    write_summary(takeovers, losses)


def _save(plt, fig, name):
    fig.tight_layout()
    fig.savefig(RESULTS / name, dpi=200)
    plt.close(fig)
    print(f"wrote {RESULTS / name}", flush=True)


def plot_takeover_times(plt, rows):
    """Each crash as a dot: seconds until a new leader, and until a line was accepted again."""
    fig, ax = plt.subplots(figsize=(7, 2.8))
    measures = [("writes_s", "a line is accepted again", ORANGE), ("leader_s", "another broker leads", BLUE)]
    for y, (key, label, color) in enumerate(measures):
        values = [r[key] for r in rows if r[key] is not None]
        jitter = [y + ((i % 5) - 2) * 0.06 for i in range(len(values))]
        ax.scatter(values, jitter, s=36, color=color, edgecolors=SURFACE, linewidths=1.5, zorder=3)
        median = statistics.median(values)
        ax.plot([median, median], [y - 0.3, y + 0.3], color=INK, linewidth=2, zorder=4)
        ax.annotate(f"median {median:.2f} s", (median, y + 0.32), ha="center", va="bottom", fontsize=9, color=INK)
    ax.set_yticks(range(len(measures)), [label for _, label, _ in measures])
    ax.set_ylim(-0.6, len(measures) - 0.2)
    ax.set_xlim(left=0)
    ax.set_xlabel("seconds after the login leader was killed")
    ax.grid(axis="y", visible=False)
    ax.set_title(f"Leader takeover after a crash ({len(rows)} crashes)")
    _save(plt, fig, "takeover_times.png")


def plot_backlog(plt, takeovers, backlog):
    """Lines waiting at the login and search producers through one typical crash."""
    # The crash whose time to a new leader is the median one.
    ordered = sorted((r for r in takeovers if r["leader_s"] is not None), key=lambda r: r["leader_s"])
    typical = ordered[len(ordered) // 2]
    fig, ax = plt.subplots(figsize=(8, 4.2))
    highest = 0
    for name, color in (("login", BLUE), ("search", ORANGE)):
        points = [(r["t"], r["waiting"]) for r in backlog if r["trial"] == typical["trial"] and r["service"] == name]
        ax.plot([t for t, _ in points], [w for _, w in points], color=color, linewidth=2, label=f"{name} producer")
        peak = max(points, key=lambda p: p[1])
        highest = max(highest, peak[1])
        left = name == "search"  # left of its peak, clear of the login line
        ax.annotate(f"{name}: {peak[1]} waiting", peak, xytext=(-10 if left else 10, 6 if left else -2),
                    textcoords="offset points", ha="right" if left else "left", va="center", fontsize=9,
                    color=INK)
    # Room above the lines for the event labels.
    ax.set_ylim(0, highest * 1.55)
    marks = [(0, "leader killed"), (typical["leader_s"], "new leader"), (typical["restart_s"], "restarted")]
    if typical["handback_s"] is not None:
        marks.append((typical["restart_s"] + typical["handback_s"], "handed back"))
    if typical["drained_s"] is not None:
        marks.append((typical["restart_s"] + typical["drained_s"], "backlog gone"))
    top = ax.get_ylim()[1]
    for t, label in marks:
        if t is None:
            continue
        ax.axvline(t, color=MUTED, linewidth=1, linestyle=(0, (2, 3)), zorder=1)
        ax.annotate(label, (t, top), xytext=(3, -2), textcoords="offset points", rotation=90,
                    va="top", ha="left", fontsize=8, color=INK_2)
    ax.set_xlabel("seconds after the login leader was killed")
    ax.set_ylabel("lines waiting to be sent")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.2), ncol=2)
    ax.set_title(f"Producer backlog through a crash (crash {typical['trial']}, the median takeover)")
    _save(plt, fig, "takeover_backlog.png")


def _by_loss(rows, capacity, key):
    """{loss rate: [values of `key`]} for one capacity setting."""
    found = {}
    for r in rows:
        if r["capacity"] == capacity and r[key] is not None:
            found.setdefault(r["loss"], []).append(r[key])
    return dict(sorted(found.items()))


def plot_throughput(plt, rows):
    """Throughput at each loss rate as a share of the same setting's throughput without loss."""
    fig, ax = plt.subplots(figsize=(7, 3.6))
    for capacity, label, color in (("off", "no capacity limit", BLUE), ("on", "capacity limit", ORANGE)):
        series = _by_loss(rows, capacity, "lines_per_s")
        if 0.0 not in series:
            continue
        base = statistics.mean(series[0.0])
        rates = list(series)
        means = [100 * statistics.mean(v) / base for v in series.values()]
        lows = [100 * min(v) / base for v in series.values()]
        highs = [100 * max(v) / base for v in series.values()]
        xs = [100 * r for r in rates]
        ax.fill_between(xs, lows, highs, color=color, alpha=0.15, linewidth=0)
        ax.plot(xs, means, color=color, linewidth=2, marker="o", markersize=6,
                label=f"{label} ({base:.0f} lines/s with no loss)")
        ax.annotate(label, (xs[-1], means[-1]), xytext=(8, 0), textcoords="offset points", va="center",
                    fontsize=9, color=INK)
    ax.set_xticks([100 * r for r in LOSS_RATES], [f"{100 * r:.0f}%" for r in LOSS_RATES])
    ax.set_xlabel("messages lost between brokers")
    ax.set_ylabel("throughput, % of no loss")
    ax.set_ylim(0, 110)
    ax.set_xlim(-3, 78)
    ax.legend(loc="lower left")
    ax.set_title("Throughput as messages between brokers are lost")
    _save(plt, fig, "throughput_vs_loss.png")


def plot_latency(plt, rows):
    """Acknowledgement latency percentiles at each loss rate, without the capacity limit."""
    fig, ax = plt.subplots(figsize=(7, 3.6))
    for key, label, color in (("p50_ms", "median", BLUE), ("p95_ms", "95th percentile", ORANGE),
                              ("p99_ms", "99th percentile", AQUA)):
        series = _by_loss(rows, "off", key)
        xs = [100 * r for r in series]
        ys = [statistics.mean(v) for v in series.values()]
        ax.plot(xs, ys, color=color, linewidth=2, marker="o", markersize=6, label=label)
        ax.annotate(f"{label}: {ys[-1]:.0f} ms", (xs[-1], ys[-1]), xytext=(6, 0), textcoords="offset points",
                    va="center", fontsize=9, color=INK)
    ax.set_yscale("log")
    from matplotlib.ticker import FuncFormatter
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.set_xticks([100 * r for r in LOSS_RATES], [f"{100 * r:.0f}%" for r in LOSS_RATES])
    ax.set_xlim(-3, 78)
    ax.set_xlabel("messages lost between brokers")
    ax.set_ylabel("milliseconds (log scale)")
    ax.legend(loc="upper left")
    ax.set_title("Time to acknowledge a line as messages are lost", pad=22)
    ax.text(0, 1.02, "no capacity limit, mean of each percentile over the runs", transform=ax.transAxes,
            fontsize=9, color=INK_2, va="bottom")
    _save(plt, fig, "latency_vs_loss.png")


def write_summary(takeovers, losses):
    lines = ["# Measurements", ""]
    if takeovers:
        def median(key):
            values = [r[key] for r in takeovers if r[key] is not None]
            return statistics.median(values) if values else None
        failed = {key: sum(r[key] is None for r in takeovers) for key in ("leader_s", "writes_s", "handback_s",
                                                                          "drained_s")}
        lines += [
            f"## A leader crashes ({len(takeovers)} crashes of the login leader, producers at 5 lines/s each)",
            "",
            "| | median | fastest | slowest |",
            "|---|---|---|---|",
        ]
        for key, label in (("leader_s", "another broker leads (s after the kill)"),
                           ("writes_s", "a line is accepted again (s after the kill)"),
                           ("peak_login", "login lines waiting at the peak"),
                           ("peak_search", "search lines waiting at the peak"),
                           ("handback_s", "login handed back (s after the restart)"),
                           ("drained_s", "both backlogs gone (s after the restart)")):
            values = [r[key] for r in takeovers if r[key] is not None]
            if values:
                lines.append(f"| {label} | {statistics.median(values):g} | {min(values):g} | {max(values):g} |")
        if any(failed.values()):
            lines += ["", "Didn't happen within the time limit: "
                      + ", ".join(f"{k} in {n} crashes" for k, n in failed.items() if n)]
        lines.append("")
    if losses:
        lines += ["## Message loss between brokers", "",
                  "| capacity | loss | lines/s | median ms | 95th ms | 99th ms | longest gap s | leader changes |",
                  "|---|---|---|---|---|---|---|---|"]
        for capacity in ("on", "off"):
            for rate in LOSS_RATES:
                group = [r for r in losses if r["capacity"] == capacity and r["loss"] == rate]
                if not group:
                    continue

                def mean(key):
                    values = [r[key] for r in group if r[key] is not None]
                    return f"{statistics.mean(values):.1f}" if values else "-"
                lines.append(f"| {capacity} | {rate:.0%} | {mean('lines_per_s')} | {mean('p50_ms')} | "
                             f"{mean('p95_ms')} | {mean('p99_ms')} | {mean('longest_gap_s')} | "
                             f"{sum(r['leader_changes'] for r in group)} over {len(group)} runs |")
        lines.append("")
    (RESULTS / "summary.md").write_text("\n".join(lines))
    print(f"wrote {RESULTS / 'summary.md'}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Measure the cluster under failures and draw graphs.")
    parser.add_argument("what", nargs="?", choices=("all", "takeover", "loss", "plots"), default="all")
    parser.add_argument("--quick", action="store_true", help="fewer and shorter runs, to check it works")
    args = parser.parse_args()
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "settings.json").write_text(json.dumps({"quick": args.quick, "capacity": config.CAPACITY,
                                                       "handback_after": config.HANDBACK_AFTER}))
    if args.what in ("all", "takeover"):
        takeover(trials=3 if args.quick else 20)
    if args.what in ("all", "loss"):
        loss(runs=1 if args.quick else 3, seconds=8 if args.quick else 30)
    if args.what in ("all", "plots"):
        plots()


if __name__ == "__main__":
    main()
