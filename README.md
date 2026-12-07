# Distributed Log Pipeline

**To learn more**, read [how it works, what I measured, and how it connects to distributed systems concepts](https://arinaalibayeva.github.io/distributed-log-pipeline/).

A small Kafka-style log pipeline in Python. Three producers (`login`, `search`, `upload`) send log lines to a cluster of three brokers, and two consumers read them to raise alerts and archive them to disk.

## How it works

- **Partitions and replication.** Each service has its own partition, an append-only log copied to all three brokers. A line is committed and acknowledged once 2 of the 3 brokers have it, so one broker can crash without losing anything acknowledged.
- **Leader takeover.** Each partition has one leader. If its heartbeats stop for about 2 seconds, the next broker in the partition's preference order takes over with a higher epoch, after a dry-run vote. A leader that can't reach a majority steps down, so an old leader can't overwrite anything.
- **Marker entries.** A new leader that inherits uncommitted lines writes one marker in its own epoch, like Raft's no-op entry. Every line keeps the epoch it was written in, so all copies of a committed line are identical.
- **Restarted brokers.** Logs live in memory, so a crashed broker comes back empty and copies what it missed. It doesn't vote until it has caught up.
- **Handback.** Once a partition's first-choice broker has been caught up for 5 seconds, the stand-in leader hands the partition back.
- **No duplicates.** Producers buffer lines they can't send yet and retry with the same `msg_id`, so every line is stored exactly once.
- **Limited capacity.** Each broker stores 8 lines a second and each producer sends 5, so a broker leading two partitions after a takeover falls behind until it hands one back.

## Running it

Needs Python 3.10 or newer.

```bash
./scripts/start_cluster.sh
```

The first run creates a virtualenv in `.venv` and installs the requirements. Then it starts the brokers, producers and consumers and opens the dashboard at http://127.0.0.1:8000 (set `NO_BROWSER=1` to skip opening it). Alerts print in the terminal, and archived lines go to `data/archive/`.

## The dashboard

Each cell is one broker's copy of a partition, and leaders are framed in blue. On the right are the producers and a timeline of what happened. The badge at the top says "healthy" or how many problems there are, and hovering over it shows the list.

Things to try:

- **Kill a leader.** Another broker takes over in about 2 seconds. **Restart** it and it gets its partition back about 5 seconds after catching up.
- **Cut off a leader.** It steps down and the other two carry on. **Heal network** and it rejoins as a follower.
- **Drop or delay 30%** of the messages between brokers. All copies still end up the same.
- **Kill one broker and cut off another.** With no majority, producers hold on to their lines and send them once you heal and restart.

## Chaos tests

Two buttons run about a minute of overlapping failures on top of 15–20% message loss and 30% delays of up to 60 seconds:

- **Crash and rejoin** cuts off the login leader, kills the search leader and restarts it with an empty log, then cuts off another leader while that broker is still catching up.
- **Shifting partitions** makes leaders deaf, mute or partly reachable without crashing anything.

Afterwards each test waits for the cluster to recover, then checks that no acknowledged line was lost and that the archive holds every committed line exactly once and in order. Recovery usually takes about 2 minutes, mostly spent clearing the producers' backlog. The test fails if the cluster hasn't recovered within 5 minutes.

## From the terminal

```bash
source .venv/bin/activate
python scripts/chaos.py status
python scripts/chaos.py kill 2           # or: restart 2
python scripts/chaos.py cut-off 1        # or: reconnect 1
python scripts/chaos.py drop 30%         # or: delay 30% 60
python scripts/chaos.py heal
python scripts/chaos.py storm            # crash and rejoin; `storm partitions` for the other test
python scripts/watch.py                  # live cluster view in the terminal
```

## Tests and measurements

```bash
source .venv/bin/activate
pytest                                       # 279 tests, about a minute and a half
pip install -r requirements-measure.txt
python scripts/measure.py                    # about 30-45 minutes; --quick for a short check
```

The tests start three real brokers, crash them, cut them off and drop and delay their messages while writing, then check that every acknowledged line is stored exactly once and all copies agree. `measure.py` crashes the login leader 20 times and runs the cluster at 0–50% message loss, then writes CSV files, graphs and a summary to `results/`. Stop the demo first, since it starts its own brokers.

## Limitations

- Logs live in memory. If two brokers crash before either has caught up, a partition waits for an operator.
- Everything runs on one machine, and network failures are simulated inside the brokers.
- The cluster is fixed at three brokers.
- A leader that was just cut off can serve out-of-date reads for up to 1.5 seconds before it steps down.
- There is no authentication.

## Layout

```
broker/      partition log, replication, leader takeover, failure injection, server
producer/    fake service that sends log lines
consumers/   alert and archive consumers
dashboard/   the web page, its server and the chaos tests
scripts/     start_cluster.sh, chaos.py, watch.py, measure.py, preview_writeup.py
results/     measurement results: CSV files, graphs and summary.md
docs/        the GitHub Pages site
tests/       unit tests and tests against three real brokers
```
