# Distributed Log Pipeline

**Write-up:** [How it works, and how it connects to distributed systems concepts](https://arinaalibayeva.github.io/distributed-log-pipeline/)

A small Kafka-style log pipeline in Python. Three fake services (`login`, `search`, `upload`) send log lines to a cluster of three brokers. Consumers read the stored lines to print alerts and archive them.

## What it does

- Each service has its own partition: an append-only log with offsets.
- Every partition is copied to all three brokers. A line is only acknowledged once 2 of the 3 brokers have it, so one broker can crash without losing acknowledged lines.
- Each partition has one leader. If the leader stops sending heartbeats for about 2 seconds, another broker takes over with a higher epoch. A leader that can't reach the others steps down, so an old leader can't overwrite anything.
- A new leader that inherits lines nobody has confirmed as committed writes one marker entry in its own epoch, like Raft's no-op entry. Once a majority has the marker, the lines before it are committed too. Lines keep the epoch they were written in, so every copy of a committed line is identical, epoch included. Consumers and the archive skip markers; the dashboard shows them as "broker N took over".
- Each partition has a first-choice leader (login on broker 1, search on 2, upload on 3). Once that broker is back and has been caught up for 5 seconds, the stand-in leader hands the partition back. It stops taking new lines, waits until the first choice has every line, then tells it to take over at once.
- A broker can store 8 lines a second, one at a time. Each producer sends 5 a second, so a broker leading one partition is about 60% busy, and one leading two after a takeover can't keep up until it hands one back.
- A crashed broker comes back empty and copies what it missed from the leader. Until it has caught up, it doesn't vote in takeovers, because it no longer holds the lines it had acknowledged before the crash.
- Producers make their lines on a schedule, whatever the cluster is doing, and keep retrying until each one is acknowledged. Lines they can't send yet wait in a buffer. Retries reuse the same `msg_id`, so a line is never stored twice.
- The alert consumer prints an alert when one service logs 3 errors within 5 seconds. The archive consumer writes every line to a file.
- A dashboard shows the whole cluster live and lets you cause failures with buttons, including two chaos tests that cause many of them at once.

## Running it

Needs Python 3.10 or newer. One command does everything:

```bash
./scripts/start_cluster.sh   # Ctrl-C stops everything
```

The first time, it creates a virtualenv in `.venv` and installs the requirements (and again whenever `requirements.txt` changes). Then it starts the brokers, producers and consumers, and opens the dashboard at http://127.0.0.1:8000 in your browser. Give it a couple of seconds to pick the first leaders. Set `NO_BROWSER=1` to skip opening the browser.

To run the terminal commands and tests below, activate the virtualenv first: `source .venv/bin/activate`.

Alerts print in the terminal. Logs go to `data/logs/` and archived lines to `data/archive/`.

## The dashboard

Each cell is one broker's copy of a partition. The leader has a blue border and shows its latest lines. Followers show whether they are in sync or how many lines behind they are. Each partition's first-choice broker is labelled "first choice", and a leader standing in for it says so. Each broker's header shows how many partitions it leads and how busy it is.

On the right, each producer shows how many lines a second get through (out of the 5 it makes) and, when lines are waiting, how old the oldest one is. Below that, a timeline of what happened, including when a partition is handed back. The badge at the top says "healthy", how many problems there are, or that a chaos test is running. Hover over it for the list: brokers down, partitions without a leader, network problems, overloaded brokers, stand-in leaders and producers falling behind.

Things to try:

- **Kill a follower.** The partition keeps going on the other two. **Restart** it and it catches up.
- **Kill a leader.** Another broker takes over in about 2 seconds and the epoch goes up. That broker now leads two partitions: it runs at full capacity and both producers fall behind. **Restart** the killed broker and about 5 seconds after it has caught up, it gets its partition back and the backlogs clear.
- **Cut off a leader.** It steps down and the other two carry on. **Heal network** and it comes back as a follower, then gets its partition back about 5 seconds after it has caught up.
- **Drop 30%** of the messages between brokers. All copies still end up the same.
- **Delay 30%** of the messages between brokers, by up to 60 seconds each. A message delayed longer than half a second looks lost to its sender, but still arrives later, sometimes from a leader that has since been replaced. Brokers ignore what is out of date.
- **Kill one broker and cut off another.** No partition has a majority, so producers show lines waiting instead of losing them. Heal and restart, and they go through. Each partition then returns to its first-choice broker.

## The chaos tests

Each one breaks the cluster in many ways at once for about a minute, then checks that it recovers. Only one broker is ever fully cut off or down at a time, so a majority can always form somewhere.

**Crash and rejoin** is about brokers losing their logs:

| Time | What happens |
|------|--------------|
| 0 s  | Brokers start losing 20% of the messages they send each other and delaying 30%, by anything from 50 ms to 60 s |
| 8 s  | The login leader is cut off |
| 20 s | It is reconnected |
| 26 s | The search leader is killed, losing its log |
| 34 s | It is restarted empty |
| 42 s | Another leader is cut off, while the restarted broker is still catching up |
| 54 s | It is reconnected |
| 64 s | The chaos stops: no more lost or delayed messages |

**Shifting partitions** is about the network splitting in confusing ways while nobody crashes:

| Time | What happens |
|------|--------------|
| 0 s  | Brokers start losing 15% of the messages they send each other and delaying 30%, by anything from 50 ms to 60 s |
| 6 s  | The login leader goes deaf: what it sends gets through, but it hears nothing back. Its followers still hear its heartbeats while it sees no replies and steps down |
| 18 s | It is restored, and the search leader is cut off. Producers can still reach it, and it must not acknowledge their lines |
| 30 s | The cut-off broker can now reach one of the other two, but not the other |
| 42 s | Flapping: four times, a random broker is cut off, made deaf, or made mute (it hears everything but nobody hears it) for a few seconds |
| 58 s | The chaos stops |

While a test runs, the panel charts how many lines behind its leader each broker's copy of each partition is, and the network bar counts lost, delayed and still-arriving messages. Delayed messages keep arriving for up to a minute after the chaos stops. The test then waits until the cluster is back to normal: every broker up and following the same leaders, each partition led by its first-choice broker again, every copy caught up, and no producer holding lines it couldn't send. Producers keep making lines through the chaos, so they usually have a few hundred waiting at the end, and most of the recovery time (about 2 minutes) goes on sending those. Meanwhile the panel lists what the test is still waiting for. Last, it checks that each leader has committed every line its producer was told is stored, and that the archive files hold every committed line exactly once and in order, so nothing is lost or doubled anywhere from producer to archive. It reports how long recovery took, or what was still wrong after 5 minutes.

## From the terminal

The same controls without the dashboard:

```bash
python scripts/chaos.py status
python scripts/chaos.py kill 2        # or: restart 2
python scripts/chaos.py cut-off 1     # or: reconnect 1
python scripts/chaos.py drop 30%
python scripts/chaos.py delay 30% 60  # delay 30% of messages by up to 60 s
python scripts/chaos.py heal
python scripts/chaos.py pause login   # stop a producer making new lines (or: resume login)
python scripts/chaos.py one-way 1 deaf   # broker 1 sends but hears nothing back (or: mute)
python scripts/chaos.py storm         # the crash-and-rejoin chaos test; `storm stop` ends it early
python scripts/chaos.py storm partitions  # the shifting-partitions chaos test
```

`python scripts/watch.py` shows the cluster in a second terminal instead of the browser. Both it and `chaos.py status` also show how busy each broker is and which leaders are standing in for a partition's first-choice broker.

## Measurements

`scripts/measure.py` measures how the cluster behaves under failures and draws graphs for a report. It starts its own brokers, so stop the demo first:

```bash
pip install -r requirements-measure.txt   # matplotlib, for the graphs
python scripts/measure.py                 # about 30-45 minutes; --quick for a short check
```

It crashes the login leader 20 times while producers send 5 lines a second each, timing how long until another broker leads and until a line is accepted again, and recording how many lines pile up and when the backlog is gone. Then it runs 30 seconds at 0%, 10%, 30% and 50% message loss between brokers, with and without the capacity limit, recording throughput, acknowledgement latency and leader changes. Results, graphs and a summary land in `results/`.

## Limitations

- **Logs live in memory.** A crashed broker comes back empty on purpose and copies what it missed, but if all three brokers stop, every line is gone. Only the archive files on disk remain, and `start_cluster.sh` clears them on the next start.
- **If two brokers crash before either has caught up again, a partition waits for an operator.** It doesn't guess which lines were lost, like Kafka with unclean leader election turned off.
- **The cluster is fixed at three brokers.** The broker addresses and each partition's preferred leaders are set in `broker/config.py`, and brokers can't be added or removed while it runs.
- **Everything runs on one machine.** The brokers are separate processes talking over HTTP on localhost, so network failures are simulated: the chaos commands drop or delay messages inside the brokers rather than on a real network.
- **Injected message loss and delay only affect messages between brokers.** Producers and consumers always reach the brokers that are up.
- **Broker capacity is simulated** with a fixed wait per line (8 lines a second), so the cluster overloads at demo speeds. The measurements also run without the limit.
- **Producers keep unsent lines in memory.** A producer that crashes loses the lines it hadn't sent yet, and the alert consumer starts from the beginning of each log when it restarts.
- **There is no authentication.** Anyone who can reach the ports can send lines or use the chaos commands.

## Tests

```bash
pytest
```

The tests start three real brokers, cut them off from each other, drop and delay messages and crash leaders while writing, then check that every acknowledged line is stored exactly once and all copies hold the same lines. One test recreates the sequence of two takeovers that used to leave copies of a committed line with different epochs.

## Layout

```
broker/      partition log, replication, leader takeover, failure injection, server
producer/    fake service that sends log lines
consumers/   alert and archive consumers
dashboard/   the web page and its server (it also starts the brokers), and the chaos tests
scripts/     start_cluster.sh, chaos.py, watch.py, measure.py (measurements and graphs),
             preview_writeup.py (local preview of the write-up page)
results/     measurement results: CSV files, graphs and summary.md
docs/        the write-up page, published with GitHub Pages
tests/       unit tests and tests against three real brokers
```
