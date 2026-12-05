# Building a Distributed Log Pipeline

## Introduction

### The problem

Almost every app keeps a log, which is a running record of what it's doing. Every time someone logs in, searches for something or uploads a file, the app writes down a line about it. These lines are how engineers find out what went wrong after a bug or an outage, how they notice that something is starting to break, and sometimes how they prove what happened. Big companies collect billions of these lines a day from hundreds of services and send them all to one place, so other programs can read them, raise alerts and store them for later.

The simplest way to collect logs is to send them all to one server. That works until the server crashes. Then every line sent to it is lost, and the services have nowhere to send new ones. The obvious fix is to keep copies on several servers, but that brings its own problems. The copies can drift apart, so two servers disagree about what was logged. A service that doesn't hear back might send the same line again, so it gets stored twice. And when a server goes quiet, the others can't tell whether it has crashed or is just slow, so they have to decide what to do without knowing for sure.

Tools like Apache Kafka exist to solve exactly this, and many large companies run on them. I wanted to understand how they do it, so I built a small version myself.

### A few terms first

This project is a small version of an event streaming system, the kind of system Apache Kafka is. Event streaming has its own vocabulary, so here are the words that come up most in the rest of this post.

| Term | What it means |
|---|---|
| Producer | A program that creates log lines and sends them to the cluster. In my project there are three, one each for the login, search and upload services. |
| Broker | A server that receives log lines, stores them and serves them to readers. My cluster has three brokers. |
| Consumer | A program that reads stored log lines and does something with them, like raising an alert or saving them to an archive. |
| Partition | One ordered, append-only list of log lines. New lines only ever go on the end. Each service in my project gets its own partition. |
| Offset | A line's position in a partition, counting from 0. Consumers use offsets to remember how far they have read. |
| Replication | Keeping a copy of every partition on more than one broker, so the data survives when a broker crashes. |
| Leader and follower | For each partition, one broker is the leader. It accepts new lines and sends them to the other brokers, the followers, which keep copies. |
| Commit | A line is committed once enough brokers have stored it that it can survive a crash. In my cluster that means two of the three. Only then is the producer told the line is safe, which is called an acknowledgement. |
| Epoch | A number that goes up every time a partition gets a new leader. Brokers use it to tell the current leader apart from an old one that has been replaced. |

### The goal

I wanted to build a small, Kafka-style log pipeline that replicates every log line across a cluster of servers and keeps accepting writes when one of them crashes, gets cut off from the others, or starts losing and delaying messages. I also wanted to prove it holds up by injecting those failures on purpose and checking that every acknowledged line survives, every copy of the log ends up identical, and no line is ever stored twice.

### The outcome

The finished system is a cluster of three brokers. Each service (login, search and upload) writes to its own partition, an append-only log, and every partition is replicated to all three brokers. One broker leads each partition and copies new lines to the other two. A line is committed once a majority, two of the three brokers, has stored it, and only then does the producer get an acknowledgement. That way any single broker can crash without losing a committed line.

Brokers send each other heartbeats. If a leader goes quiet for about 1.5 seconds, another broker holds an election and takes over with a higher epoch, which stops the old leader from overwriting anything if it comes back. Across 20 measured crashes, a new leader was in place after about 2 seconds every time. A broker that gets cut off from the other two stops accepting writes, so the system picks consistency over availability. Producers buffer their lines and retry with the same message ID until they are acknowledged, so the leader recognises a retried line and every line is stored exactly once.

To test all of this, I wrote chaos tests that crash brokers, split the network, make links work in one direction only, drop up to 20% of messages and delay others by up to a minute. After each run the system checks itself. Every acknowledged line has to be committed, all three copies of each partition have to be identical, and the archive has to hold every line exactly once and in order. A live dashboard shows the state of the cluster and has buttons for causing these failures yourself.

## What I Built

Coming soon.

<!-- Notes for this section

- The parts are producers (login, search, upload), 3 brokers, consumers (alerts and archive), and a dashboard.
- The life of a line. A producer sends it, the leader stores it, followers copy it, a majority has it, it is committed and acknowledged, and consumers read it.
- A screenshot of the dashboard.
-->

## Architecture

Coming soon.

<!-- Notes for this section

- A diagram of 3 brokers, each holding a copy of all 3 partitions, with leaders spread across them (login on broker 1, search on 2, upload on 3).
- Why one partition per service, and why the leaders are spread out (load balancing).
- Brokers talk over HTTP. Each broker's state logic is separate from its networking, so the rules can be unit-tested on their own.
-->

## Replication and Commit

Coming soon.

<!-- Notes for this section

- The leader appends a line and sends it to the followers. Each message carries the previous entry's ID and epoch, so a follower can check that its log matches (Raft's log matching).
- A line is committed once 2 of 3 brokers have it, and only then is the producer acknowledged.
- Retries reuse the same `msg_id`, so a line is stored at most once. Combined with retrying until acknowledged, every line ends up stored exactly once (Kafka's idempotent producer).
- A follower that crashes comes back empty and catches up from the leader.
- A subtle point. A broker that comes back empty breaks the overlap between majorities, because it no longer has the lines it confirmed before. It can't vote until it has caught up. This was a real data-loss bug, found and fixed.
-->

## Leader Election and Takeover

Coming soon.

<!-- Notes for this section

- Failure detection uses heartbeats and a timeout of about 1.5 s. A timeout only ever guesses that a node is dead.
- Epochs, Raft's terms, act as a logical clock. A higher epoch always wins, an old leader's messages are rejected, and there is at most one leader per epoch.
- Taking over starts with a dry run (Raft's PreVote) so a cut-off broker doesn't keep raising epochs, then votes from a majority. The new leader keeps the most up-to-date log.
- Raft uses random timeouts. I used a preference order with a stagger, so the next broker in line goes first.
- Marker entries, the edge case I fixed. A leader only commits entries from its own term (as in Raft). Before the fix, two copies of the same committed line could have different epochs. After the fix, the copies are identical. Show a before/after table.
- Handing a partition back to its first-choice broker (Raft's leadership transfer, or Kafka's preferred leader election).
-->

## Choosing Consistency Under the CAP Theorem

Coming soon.

<!-- Notes for this section

- During a partition, the minority side refuses writes. Producers hold on to their lines and send them once a majority is reachable again, choosing consistency over availability. Show the cut-off scenario on the dashboard.
- The measured cost is about 2 s with no leader after each crash, backlogs of about 25 lines, and latency growing under message loss.
- Linearizability, honestly
  - Writes are acknowledged only after they are committed, and reads go to the leader and return only committed lines.
  - But a leader doesn't confirm it is still the leader before answering a read. A cut-off leader can serve reads for up to about 1.5 s before it steps down.
  - Those reads can be out of date, but the reader still gets an older prefix of the log, so every line in it is correct.
  - The fix would be read leases, or checking with a majority before each read.
- Eventual consistency, as a contrast. Followers lag behind and converge, so inside the cluster the copies are eventually consistent. Clients only read from leaders, which hides this lag from them. An AP design would accept writes on both sides of a partition and merge them later.
-->

## Breaking It on Purpose with Chaos Testing

Coming soon.

<!-- Notes for this section

- The failure model covers
  - crashes where the broker restarts with an empty log (crash-recovery with amnesia)
  - network partitions
  - one-way links (deaf or mute)
  - lost messages
  - messages delayed by up to 60 s
- Byzantine faults are not covered, because nodes are trusted.
- The two chaos scenarios (crashes, and shifting partitions), and how each test checks itself at the end
  - every acknowledged line is stored
  - all copies are identical
  - the archive holds every line exactly once
  - each partition is back on its first-choice leader
- Bugs that the chaos tests found (the most interesting part for readers).
-->

## Results

Coming soon.

<!-- Notes for this section

- Graph of takeover time. Median 1.97 s, which matches the 1.5 s timeout plus the 0.5 s stagger.
- Graph of the backlog through a crash. The stand-in leader is overloaded until it hands the partition back (sharding and load balance).
- Graphs of throughput and latency under message loss.
  - 10% loss has no effect, because the quorum only needs one of the two followers.
  - At 30% loss, the 99th percentile latency is about 200 ms, one replication round.
  - Leadership never changed, even at 50% loss.
- Chaos test outcome. Back to normal about 2 minutes after the chaos stops, with every line archived exactly once.
-->

## What I Learned

Coming soon.

## What I'd Do Next

Coming soon.

## Try It Yourself

Coming soon.

<!-- Notes for this section

- Clone the repo, run `./scripts/start_cluster.sh`, and open the dashboard.
- Three things to try are killing a leader, cutting one off, and running a chaos test.
- Run `pytest` and `scripts/measure.py`.
-->

---
