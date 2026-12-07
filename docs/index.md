# Building a Distributed Log Pipeline

## Introduction

### The problem

Almost every app keeps a log, which is a running record of what it's doing. Every time someone logs in, searches for something or uploads a file, the app writes down a line about it. These lines are how engineers find out what went wrong after a bug or an outage, how they notice that something is starting to break, and sometimes how they prove what happened. Big companies collect billions of these lines a day from hundreds of services and send them all to one place, so other programs can read them, raise alerts and store them for later.

The simplest way to collect logs is to send them all to one server. That works until the server crashes. Then every line sent to it is lost, and the services have nowhere to send new ones. The obvious fix is to keep copies on several servers, but that brings its own problems. The copies can drift apart, so two servers disagree about what was logged. A service that doesn't hear back might send the same line again, so it gets stored twice. And when a server goes quiet, the others can't tell whether it has crashed or is just slow, so they have to decide what to do without knowing for sure.

Event streaming systems like Apache Kafka exist to solve exactly this, and many large companies run on them. I wanted to understand how they work, so I built a small version myself.

### A few terms first

Event streaming has its own vocabulary, so here are the words that come up most in the rest of this post.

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

The finished system is a cluster of three brokers, and it does three things.

- Majority-quorum replication. Every partition is replicated to all three brokers, and a line is committed and acknowledged once two of them have stored it. Producers retry with the same message ID, so each line is stored exactly once.
- Leader election with epochs. When a leader stops sending heartbeats, another broker takes over with a higher epoch, which fences off the old leader. Across 20 measured crashes the median takeover took 1.97 seconds.
- Self-checking chaos tests. The tests crash brokers, split the network, cut links in one direction and drop or delay messages by up to 60 seconds. Afterwards they verify that every acknowledged line was committed, all copies match, and the archive holds every line exactly once and in order.

## What I Built

Every part of the system runs as its own process on one machine, and they talk to each other over HTTP.

- Three producers, one each for a login, search and upload service. Each one generates 5 log lines a second and sends them to the leader of its partition. Lines it can't send yet wait in a buffer, and it keeps retrying until each one is acknowledged.
- Three brokers. Each one stores a copy of all three partitions and leads one of them.
- An alert consumer, which reads committed lines and raises an alert when a service logs 3 errors within 5 seconds.
- An archive consumer, which writes every committed line to a file on disk, in order.
- A dashboard, which shows the state of every broker live and has buttons for crashing brokers, cutting them off and running chaos tests.

[![The dashboard: each broker's copy of each partition, with the leaders framed in blue, and the producers on the right](images/dashboard.png)](images/dashboard.png)

*Figure 1. The live dashboard. Each cell is one broker's copy of a partition, leaders are framed in blue, and the producers are on the right.*

A single log line goes through these steps.

1. The login producer creates the line and sends it to the login leader.
2. The leader appends it to its log and sends it to the two followers.
3. As soon as one follower confirms, two of the three brokers have the line, so it is committed.
4. The leader acknowledges the line to the producer.
5. The consumers read the line at their next offset and alert on it or archive it.

## Architecture

The diagram below shows how the producers, brokers and consumers fit together when all three brokers are running normally.

![Three brokers, each holding a copy of the login, search and upload partitions, with one leader per broker](images/architecture.svg)

*Figure 2. The three brokers. Each stores a copy of every partition and leads one of them.*

This layout only holds while every broker is healthy, because leadership moves to another broker whenever a leader crashes or gets cut off from the others. For that reason the producers and consumers keep no fixed list of who leads each partition. Each one sends its request to the broker it last saw leading, and if that broker has lost the job in the meantime, it answers with the name of the new leader so the client can retry there straight away.

Five design decisions shaped this layout, and each one solved a problem while creating a smaller one.

| Decision | How it works here | Why | Trade-off |
|---|---|---|---|
| The service name is the partition key. | Each service writes to its own partition, so there are three partitions in total. | Lines from one service keep the order they were written in, which the alert consumer needs to count errors per service. | Lines from different services have no shared order, and one busy service can never be spread over more than one leader. |
| Full replication. | Every broker stores all three partitions, and a line is committed once two of the three have it. | Any one broker can crash, and any broker can take over any partition. | Every line is stored three times. A second failure stops writes until a broker comes back. |
| A preference order for each partition. | Login goes to broker 1, then 2, then 3. Search goes to 2, then 3, then 1. Upload goes to 3, then 1, then 2. | Each broker leads one partition and is the backup for one other, so the work and the backup duty are both spread evenly. | A broker can store 8 lines a second and each service sends 5. After a takeover, one broker gets 10 a second and falls behind until it hands a partition back. |
| Rules kept apart from networking. | The logs, epochs and voting rules live in code with no networking at all, and a separate layer handles HTTP. | The rules can be unit-tested without starting servers, and every message between brokers passes through one place where the chaos tests lose or delay it. | An extra layer of code between a broker's state and the network. |
| Plain HTTP between brokers. | Replication, heartbeats and votes are ordinary web requests. | Everything can be inspected with a browser or curl, which makes debugging easier. | Each message costs more than it would in Kafka's binary protocol, which matters at scale and is invisible at this project's 15 lines a second. |

## Replication and Commit

A line goes through two steps. First the leader stores it. Then, once a majority of brokers have a copy, it is committed, and the cluster promises to keep it.

### Copying a line to the followers

The leader sends new lines to both followers every replication round. Each message also carries the ID and epoch of the entry just before the new ones, and the follower checks that its own log has that entry (`Partition.replicate` in `broker/partition.py`):

```python
if start > len(self.entries):
    raise GapError(f"log ends at offset {len(self.entries)}, entries start at {start}")
if start > 0 and not self._matches(start - 1, prev_msg_id, prev_epoch):
    raise GapError(f"entry at offset {start - 1} isn't the leader's")
```

If either check fails, the follower stores nothing and the leader resends from an earlier offset. Where the two logs disagree, the leader's wins and the follower deletes its uncommitted lines from that point. So two copies that agree at one offset agree on everything before it, which Raft calls log matching. Until a line is committed, it can still be thrown away.

### When a line counts as committed

After every reply, the leader works out the highest offset a majority of brokers have stored (`commit_index_from_lengths`):

```python
def commit_index_from_lengths(lengths):
    majority = len(lengths) // 2 + 1
    return sorted(lengths, reverse=True)[majority - 1] - 1
```

With three brokers, this is the second largest log length. If the logs have 44, 43 and 41 lines, offsets up to 42 are committed. The producer gets its acknowledgement only once its line is committed, and consumers only read up to that point.

Waiting for one follower is enough because any two majorities of three brokers share at least one broker. A new leader needs votes from a majority and takes the most complete log among them, so it always starts with every committed line.

### Retries without duplicates

A producer that gets no reply can't tell whether its line or only the reply was lost, so it keeps resending until it gets an acknowledgement. Every retry reuses the line's random `msg_id`, and the leader checks it in `Partition.append`:

```python
msg_id = line["msg_id"]
if msg_id in self.msg_ids:
    return self.msg_ids[msg_id]
offset = len(self.entries)
self._add({"offset": offset, "epoch": epoch, "line": line})
return offset
```

A retry of a line that is already stored gets its existing offset back and adds nothing, so every line ends up in the log exactly once. Kafka's idempotent producer does the same with sequence numbers.

### The bug with restarted brokers

My brokers keep their logs in memory, so a crashed broker comes back empty. That breaks the majority argument, which assumes a broker remembers every line it confirmed. Say a line is committed on brokers 1 and 2. Broker 2 restarts empty, and then broker 1 crashes. Brokers 2 and 3 now make a majority, and neither has the line.

The fix is one check in `BrokerNode.grant` in `broker/node.py`, where a broker decides whether to vote:

```python
elif not self.caught_up[name]:
    reason = "catching_up"
```

A restarted broker has `caught_up` set to `False` until it has copied the leader's whole log, and until then it neither votes nor tries to become leader. If two brokers crash before either has caught up, the partition waits for an operator, like Kafka with unclean leader election turned off.

## Leader Election and Takeover

When a leader crashes, the other two brokers have to notice, agree on one replacement, and make sure it has every committed line, all without knowing for sure that the old leader is dead.

### Noticing that the leader is gone

When the leader has nothing new to copy, its replication messages are empty and work as heartbeats. A follower that stops hearing them takes over after a timeout (`should_take_over` in `broker/node.py`):

```python
heard = self.last_heard[name]
waited = _now(now) - (self.started if heard is None else heard)
return not self.is_leader(name) and self.caught_up[name] and waited >= self.leader_timeout + self.rank(name) * self.stagger
```

The timeout is 1.5 seconds, plus 0.5 seconds for each place down the partition's preference order. For login, broker 2 waits 2 seconds and broker 3 waits 2.5, which is why the median takeover in my measurements was 1.97 seconds. Raft uses random timeouts so that two brokers rarely start at once, and the fixed order does the same while also deciding who goes first. Still, a slow leader looks exactly like a dead one, so the rest of the takeover has to be safe when the timeout is wrong.

### Epochs and votes

A broker that wants to take over asks for a new epoch, one higher than any it has seen, and needs a majority to agree. It first does a dry run that changes nothing, so a cut-off broker gets no answers and doesn't push everyone's epoch up (Raft calls this PreVote). Each broker decides how to answer in `BrokerNode.grant`:

```python
if self.is_leader(name) and not handing_over:
    reason = "leader"
elif heard is not None and now - heard < self.leader_timeout and not transfer:
    reason = "leader_alive"
elif now - self.started < self.leader_timeout / 2:
    reason = "just_started"
elif not self.caught_up[name]:
    reason = "catching_up"
elif epoch <= partition.epoch:
    reason = "epoch_taken"
else:
    reason = None
```

The `epoch_taken` check matters most: a broker votes at most once per epoch, so there is at most one leader per epoch. Every message between brokers carries its sender's epoch, and anything from an older epoch is rejected, so an old leader that comes back steps down as soon as it gets a reply. A leader that can't reach a majority for 1.5 seconds steps down on its own.

### Taking over the log

The brokers that vote yes send back the end of their logs, and the new leader keeps the most up-to-date one, comparing the epoch of the last entry first and the length second (`BrokerNode.become_leader`):

```python
best = max(replies, key=lambda r: (r["last_epoch"], r["length"]), default=None)
```

That log has every committed line, but it can also have lines nobody had confirmed as committed. A leader only commits lines from its own epoch by counting copies, because a line from an older epoch can sit on a majority and still be replaced later. For example, broker 1 writes line X in epoch 1 and crashes before copying it. Broker 2 leads epoch 2, writes line Y only to itself, and crashes. Broker 1 comes back, leads epoch 3 and copies X to broker 3, so X is now on a majority. If broker 1 crashes again before anything newer is written, broker 2 can win epoch 4 with broker 3's vote. Broker 2's log ends in epoch 2 and broker 3's in epoch 1, so broker 2 keeps its own log, and Y replaces X. This is Figure 8 in the Raft paper. So the new leader adds one marker entry in its own epoch:

```python
if partition.commit_index < len(partition) - 1:
    partition.append(marker_line(name, epoch, self.id), epoch)
```

Once the marker is committed, so is every line before it, like Raft's no-op entry. In the example, a marker from epoch 3 on brokers 1 and 3 makes their logs newer than broker 2's, so X can no longer be replaced. My first version re-stamped the inherited lines with the new epoch instead, which left copies of the same committed line with different epochs on different brokers. With the marker, every line keeps the epoch it was written in. Consumers and the archive skip markers, and the dashboard shows them as "broker N took over".

### Handing the partition back

After a takeover, one broker leads two partitions and can't keep up. So once the first-choice broker is back and has been caught up for 5 seconds, the stand-in leader stops accepting new lines, waits until the first choice has every line, and tells it to take over at once, through the same vote. Raft calls this leadership transfer, and Kafka has the same idea as preferred leader election. In my measurements the handback came about 5.7 seconds after the crashed broker restarted.

All of this keeps the cluster consistent, and the next section looks at what that costs.

## Choosing Consistency Under the CAP Theorem

The CAP theorem says that when the network splits, a system has to choose between consistency and availability. My cluster chooses consistency. A broker that can't reach a majority stops accepting writes, and producers hold on to their lines and retry until a majority is back, so nothing is ever written on both sides of a split. The cost shows up in the measurements. After a leader crashes, nobody leads for about 2 seconds and about 25 login lines pile up, and with half of all messages between brokers lost, the slowest 1% of acknowledgements take about 0.7 seconds. Through all of it, every acknowledged line stays stored.

The cluster is close to linearizable, meaning it behaves like a single machine. Writes are only acknowledged once committed, and reads go to the leader. The one gap is that a leader doesn't check it is still the leader before answering a read, so a leader that was just cut off can serve out-of-date reads for up to 1.5 seconds before stepping down. A read lease or a quick majority check before each read would close it.

## Breaking It on Purpose with Chaos Testing

Unit tests check one rule at a time, but in a real cluster failures overlap. A leader gets cut off while a restarted broker is still catching up, or a message delayed by half a minute arrives from a leader that has since been replaced. Chaos testing causes many failures at once on purpose and then checks that the system still keeps its promises.

### Injecting failures

Every message between brokers goes through the transport in `broker/chaos.py`, where `Chaos.fate` decides what happens to it:

```python
if target in self.blocked:
    return "drop_request"
if target in self.no_reply:
    return "drop_reply"
if self.drop_rate and self.rng.random() < self.drop_rate:
    return self.rng.choice(["drop_request", "drop_reply"])
return "send"
```

A message can be lost on the way there, or arrive and have its reply lost, and the sender can't tell which. Messages can also be delayed by up to a minute, so they arrive long after the sender gave up. Blocking all of a broker's links cuts it off, blocking only one direction makes it deaf or mute, and blocking one link leaves two brokers unable to reach each other while both reach the third. Producers can always reach the brokers, so a cut-off leader still gets lines and must not acknowledge them.

### Two scenarios

Each chaos test runs about a minute of failures, while brokers lose 15 to 20% of their messages to each other and delay 30%.

- **Crash and rejoin** cuts off the login leader and reconnects it, kills the search leader and restarts it empty, then cuts off another leader while the restarted broker is still catching up.
- **Shifting partitions** has no crashes. A leader goes deaf, another is cut off while its producer can still reach it, then it can reach only one of the other two, and at the end random brokers are cut off, made deaf or made mute for a few seconds at a time.

Only one broker is ever fully down or cut off at once. With two down there is no majority, so the cluster stops accepting writes and the producers wait, which is the cost of choosing consistency rather than something a test needs to prove again.

### What counts as passing

After the chaos, the test heals the network and waits until the cluster is back to normal: every broker up and following the same leaders, each partition back with its first-choice broker, every copy caught up, and no producer holding unsent lines. Once that holds for 3 checks in a row, it checks two promises:

- **Nothing acknowledged was lost.** Each leader has committed at least as many lines as its producer was told are stored.
- **The archive is exact.** The archive files hold every committed line exactly once and in order.

If the cluster isn't back to normal within 5 minutes, the test fails and says what is still wrong.

[![A crash and rejoin chaos test: the steps on the left, and how far behind each copy of each partition was](images/chaos_test.png)](images/chaos_test.png)

*Figure 3. One crash and rejoin chaos test. The charts show how many lines behind its leader each copy was.*

Broker 2 was killed at 26 seconds and restarted empty at 34, which is the orange spike in the login and search charts, and it caught up a few seconds later. In my final runs the cluster was back to normal 115 to 156 seconds after the heal, and every run kept every acknowledged line and archived each one exactly once. Most of that time goes on the backlog: producers keep making 5 lines a second through the chaos, and a broker only has about 3 a second to spare for clearing it (it can store 8, and its own producer already sends 5).

### Automated tests

The project also has 279 automated tests that run with `pytest`. Most check one rule at a time, such as the voting rules in `BrokerNode.grant`. The rest start three real brokers, crash them, cut them off and drop and delay their messages while lines are written, then check that every acknowledged line is stored exactly once and all copies agree. One recreates the sequence of two takeovers that used to leave copies of a committed line with different epochs, the bug the marker entries fixed.

## Results

To put numbers on all this, `scripts/measure.py` starts its own cluster and runs two experiments. In the first, it kills the login leader 20 times while the producers send 5 lines a second each, restarts it 10 seconds later, and times what follows. In the second, it runs the cluster for 30 seconds at 0%, 10%, 30% and 50% message loss between brokers, three times each, with and without the capacity limit of 8 lines a second per broker. In these runs the senders send a new line as soon as the last one is acknowledged.

### How long a takeover takes

![Time until another broker leads after a leader crash](images/takeover_times.png)

*Figure 4. Time until another broker leads, and until a line is accepted again, over 20 crashes of the login leader.*

Across the 20 crashes, another broker was leading after 1.97 seconds at the median, and all 20 fell between 1.93 and 2.02 seconds. The spread is so small because the wait is fixed rather than random: broker 2 always waits 2 seconds, as described in the takeover section. A line was accepted again about a quarter of a second later, at 2.22 seconds. That gap is the two voting rounds, the new leader taking over the log, and the producer finding out where the new leader is.

### What the crash costs the producers

![Lines waiting before, during and after a leader crash](images/takeover_backlog.png)

*Figure 5. Lines waiting at the login and search producers during the crash with the median takeover.*

While nobody leads login, its lines pile up, about 10 in 2 seconds. They keep piling up after broker 2 takes over, because broker 2 now leads both login and search, which is 10 lines a second for a broker that can store 8. So the search producer starts falling behind too, even though nothing happened to search. The backlog only turns around when broker 1 is back and takes login back, 5.7 seconds after its restart at the median, and both backlogs were gone about 17 seconds after the restart. At the peak 25 login lines and 14 search lines were waiting, and none of them were lost. A takeover keeps every line, but the cluster runs short of capacity until the partition is handed back, which is the trade-off of the preference order from the Architecture section.

### Throughput when messages are lost

![Throughput at different levels of message loss](images/throughput_vs_loss.png)

*Figure 6. Throughput as messages between brokers are lost, with and without the capacity limit.*

With the capacity limit on, the cluster handled 23.7 lines a second with no loss, just under its limit of 24, three brokers at 8 lines a second each. At 50% loss it still managed 21.6, about 91% of that. The brokers' own work is the bottleneck here, and retrying lost messages fits into the time a line spends waiting its turn anyway. Without the limit the cluster handled 969 lines a second, and message loss shows up much more. Throughput was unchanged at 10% loss, fell to about 65% at 30% and to 15% at 50%. The senders wait for each acknowledgement before sending the next line, so every line that is slowed down by a lost message holds back the lines behind it.

### Acknowledgement time when messages are lost

![Acknowledgement latency at different levels of message loss](images/latency_vs_loss.png)

*Figure 7. Acknowledgement time as messages between brokers are lost, without the capacity limit (log scale).*

This graph is for the cluster without the capacity limit, where the network is the only thing that slows a line down. The median stayed at about 6 milliseconds even at 50% loss, and that comes from majority commit. A line only needs one of its two followers to confirm it, so losing the messages to one of them costs nothing. A line is only held up when the exchanges with both followers fail. Then it waits until the leader sends again, either when the next line arrives or at the next 200-millisecond round, whichever comes first. That is why the slowest lines are slower in steps of roughly one round. The 95th percentile was 213 milliseconds at 50% loss, and the 99th was 481. With the capacity limit on, every line also waits its turn in the broker's queue, so the median is about 250 milliseconds and the 99th percentile at 50% loss is about 0.7 seconds.

In none of these runs did leadership change, even at 50% loss. A follower only gives up on its leader after hearing nothing from it for 1.5 seconds, which is unlikely when only half the messages are lost and the leader sends many of them a second.

## What I Learned

The biggest lesson was that a timeout is a guess. A broker can't tell a crashed leader from a slow one, so the takeover has to stay safe when the guess is wrong. Epochs, voting once per epoch and stepping down without a majority all exist for the case where the old leader is still alive.

Second, a correct argument can rest on an assumption I hadn't noticed. Majority commit only works if a broker remembers what it confirmed, and my restarted brokers didn't. Re-stamping inherited lines with the new epoch also looked harmless until two takeovers in a row left copies of a committed line different. I understood Raft's rule that a leader only commits entries from its own epoch much better after running into this myself.

Third, checking promises found more than checking steps. Checking that every acknowledged line is stored and archived exactly once says nothing about how the cluster gets there, so it catches problems I didn't think to test for.

Last, some bugs only show up over time. After the demo ran for two days, the brokers became so slow that they kept missing heartbeats. A line I had added for the dashboard scanned the whole log, over 200,000 entries, on every state request. The tests never caught it because their logs are short.

## Limitations

- **Logs live in memory.** A crashed broker comes back empty and copies what it missed. If two brokers crash before either has caught up, a partition waits for an operator, and if all three stop, every line is gone except the archive files.
- **Everything runs on one machine.** The brokers are separate processes talking over HTTP on localhost, and network failures are simulated inside the brokers rather than on a real network.
- **The cluster is fixed at three brokers.** Brokers can't be added or removed while it runs.
- **Reads aren't fully linearizable.** A leader that was just cut off can serve out-of-date reads for up to 1.5 seconds, as explained in the CAP section.

## Try It Yourself

The code is on [GitHub](https://github.com/arinaalibayeva/distributed-log-pipeline). You need Python 3.10 or newer, and one command sets everything up and starts the cluster.

```bash
git clone https://github.com/arinaalibayeva/distributed-log-pipeline.git
cd distributed-log-pipeline
./scripts/start_cluster.sh   # Ctrl-C stops everything
```

The first run creates a virtual environment and installs what it needs. Then the dashboard opens at http://127.0.0.1:8000. Here are a few things to try.

- Kill a leader. Another broker takes over in about 2 seconds and the epoch goes up. Restart the killed broker, and about 5 seconds after it has caught up, it gets its partition back.
- Cut off a leader. It steps down, and the other two carry on without it. Heal the network and it comes back as a follower.
- Kill one broker and cut off another. No partition has a majority, so the producers hold on to their lines instead of losing them. Restart and heal, and the lines go through.
- Run one of the chaos tests and watch it break the cluster and check that it recovers.

To run the automated tests, activate the virtual environment with `source .venv/bin/activate` and run `pytest`. It takes about a minute and a half.

## References

- Diego Ongaro and John Ousterhout. [In Search of an Understandable Consensus Algorithm (Raft)](https://raft.github.io/raft.pdf). USENIX ATC, 2014. Log matching, committing entries from earlier terms (Figure 8) and the no-op entry.
- Diego Ongaro. [Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation). PhD thesis, Stanford University, 2014. PreVote and leadership transfer.
- [Apache Kafka documentation: Replication](https://kafka.apache.org/documentation/#replication). Leaders, followers, unclean leader election and preferred leaders.
- [KIP-98: Exactly Once Delivery and Transactional Messaging](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging). Kafka's idempotent producer.
- Eric Brewer. [CAP Twelve Years Later: How the "Rules" Have Changed](https://www.infoq.com/articles/cap-twelve-years-later-how-the-rules-have-changed/). IEEE Computer, 2012.

---
