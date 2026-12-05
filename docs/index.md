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

- Three producers, one each for a login, search and upload service. Each one generates 5 log lines a second and sends them to the leader of its partition.
- Three brokers. Each one stores a copy of all three partitions and leads one of them.
- An alert consumer, which reads committed lines and raises an alert when a service logs 3 errors within 5 seconds.
- An archive consumer, which writes every committed line to a file on disk, in order.
- A dashboard, which shows the state of every broker live and has buttons for crashing brokers, cutting them off and running chaos tests.

A single log line goes through these steps.

1. The login producer creates the line and sends it to the login leader.
2. The leader appends it to its log and sends it to the two followers.
3. As soon as one follower confirms, two of the three brokers have the line, so it is committed.
4. The leader acknowledges the line to the producer.
5. The consumers read the line at their next offset and alert on it or archive it.


## Architecture

The diagram below shows how the producers, brokers and consumers fit together when all three brokers are running normally.

![Three brokers, each holding a copy of the login, search and upload partitions, with one leader per broker](images/architecture.svg)

This layout only holds while every broker is healthy, because leadership moves to another broker whenever a leader crashes or gets cut off from the others. For that reason the producers and consumers keep no fixed list of who leads each partition. Each one sends its request to the broker it last saw leading, and if that broker has lost the job in the meantime, it answers with the name of the new leader so the client can retry there straight away.

Most of this layout comes from a handful of decisions I made while designing the cluster, and each of them solved one problem while creating a smaller one somewhere else. The table below goes through the five that mattered most, with what each one looks like in my code, why I chose it, and what it costs.

| Decision | How it works here | Why | Trade-off |
|---|---|---|---|
| The service name is the partition key. | Each service writes to its own partition, so there are three partitions in total. | Lines from one service keep the order they were written in, which the alert consumer needs to count errors per service. | Lines from different services have no shared order, and one busy service can never be spread over more than one leader. |
| Full replication. | Every broker stores all three partitions, and a line is committed once two of the three have it. | Any one broker can crash, and any broker can take over any partition. | Every line is stored three times. A second failure stops writes until a broker comes back. |
| A preference order for each partition. | Login goes to broker 1, then 2, then 3. Search goes to 2, then 3, then 1. Upload goes to 3, then 1, then 2. | Each broker leads one partition and is the backup for one other, so the work and the backup duty are both spread evenly. | A broker can store 8 lines a second and each service sends 5. After a takeover, one broker gets 10 a second and falls behind until it hands a partition back. |
| Rules kept apart from networking. | The logs, epochs and voting rules live in code with no networking at all, and a separate layer handles HTTP. | The rules can be unit-tested without starting servers, and every message between brokers passes through one place where the chaos tests lose or delay it. | An extra layer of code between a broker's state and the network. |
| Plain HTTP between brokers. | Replication, heartbeats and votes are ordinary web requests. | Everything can be inspected with a browser or curl, which makes debugging easier. | Each message costs more than it would in Kafka's binary protocol, which matters at scale and is invisible at this project's 15 lines a second. |

Two of these trade-offs come back later in the post. The 8-lines-a-second limit is behind the backlog graph in the Results section. The cost of full replication shows up in the chaos tests, which only ever take down one broker at a time, since with two brokers down the cluster has no majority and the safe thing to do is wait. You can watch this happen on the dashboard, where the producers hold on to their lines until a majority is back and then work through the backlog.

## Replication and Commit

Every line has two moments that matter. The first is when the leader stores it, and the second is when the line is committed, which is the point where the cluster promises to keep it. This section covers what happens between the two, and how that promise holds when a broker crashes.

### Copying a line to the followers

When a producer sends a line, the leader adds it to the end of its log and passes it on to both followers in its next replication round. Along with the new entries, each message carries the ID and epoch of the entry just before them, and a follower only accepts the message if its own log has that same entry at that offset. This is the check in `Partition.replicate` in `broker/partition.py`, which runs on the follower before it stores anything.

```python
if start > len(self.entries):
    raise GapError(f"log ends at offset {len(self.entries)}, entries start at {start}")
if start > 0 and not self._matches(start - 1, prev_msg_id, prev_epoch):
    raise GapError(f"entry at offset {start - 1} isn't the leader's")
```

The first check catches a follower that is missing entries, and the second catches one whose log has drifted from the leader's. In both cases the follower stores nothing and the leader resends from an earlier offset. Where the two logs disagree, the leader's wins, and the follower deletes its own uncommitted lines from that point on. So two copies that agree at one offset also agree on everything before it, which Raft calls log matching. It also means a line can still be thrown away until it is committed, and that is why the commit point matters.

### When a line counts as committed

The leader tracks how far each follower's log matches its own, and after every reply it works out the highest offset a majority of brokers have stored. This is `commit_index_from_lengths` in `broker/partition.py`, with its docstring and input check left out.

```python
def commit_index_from_lengths(lengths):
    majority = len(lengths) // 2 + 1
    return sorted(lengths, reverse=True)[majority - 1] - 1
```

With three brokers the majority is two, so the function sorts the log lengths and takes the second largest. If the leader has 44 lines and the followers have 43 and 41, the second largest is 43, so every offset up to 42 is on at least two brokers and is committed. The producer's request stays open until its line reaches this point, and consumers only read up to it as well. The leader also checks the epoch of the line before committing it, which comes up again in the next section.

### Why two out of three is enough

It might seem risky to acknowledge a line while one broker still lacks it. It's safe because any two majorities of three brokers share at least one broker. A new leader needs votes from a majority and takes the most complete log among its voters, so at least one voter has every committed line and the new leader starts with all of them. That overlap lets the leader commit as soon as one follower confirms, without waiting for the slowest.

### Retries without duplicates

A producer that hears nothing back can't tell whether its line was lost or only the reply was, so it keeps resending the line until it gets an acknowledgement. Each line gets a random `msg_id` when the producer creates it, every retry reuses that ID, and the leader checks it before storing anything, in `Partition.append`.

```python
msg_id = line["msg_id"]
if msg_id in self.msg_ids:
    return self.msg_ids[msg_id]
offset = len(self.entries)
self.entries.append({"offset": offset, "epoch": epoch, "line": line})
self.msg_ids[msg_id] = offset
return offset
```

A retry of a line that is already stored gets its existing offset back and adds nothing. Retrying means no line is lost, and the ID check means none is stored twice, so every line ends up in the log exactly once. Kafka's idempotent producer works on the same idea, using sequence numbers.

### The bug with restarted brokers

The most interesting problem in this part of the project came from brokers that crash and come back. My brokers keep their logs in memory, so a restarted broker starts empty and copies what it missed from the leader. The majority argument assumes a broker remembers every line it has confirmed, and a broker that restarts empty breaks that. Picture a line committed on brokers 1 and 2. Broker 2 crashes and comes back empty, and then broker 1 crashes too. Brokers 2 and 3 now make a majority between them, neither of them has the line, and a line the producer was told is safe is gone.

The fix is one check in `BrokerNode.grant` in `broker/node.py`, the code that decides whether a broker votes for a candidate.

```python
elif not self.caught_up[name]:
    reason = "catching_up"
```

A broker that restarts after a crash starts with `caught_up` set to `False`, and it only flips to `True` once a message from the leader brings its log up to the end of the leader's. Until then it refuses to vote and it won't try to become leader either, so it can only count towards a majority once it has the lines it lost. If two brokers crash before either has caught up, the partition waits for an operator, which is the same choice Kafka makes when unclean leader election is turned off.

Everything in this section assumes the leader stays alive while a line is being committed. The next section is about what happens when it doesn't.

## Leader Election and Takeover

Everything so far needs a leader, and leaders crash. When that happens the other two brokers have to notice, agree on exactly one replacement, and make sure it starts with every committed line. They have to do all of this without ever being sure the old leader is really dead.

### Noticing that the leader is gone

A leader sends each follower a replication message every round, and when there is nothing new to copy the message is empty and works as a heartbeat. A follower that stops hearing them starts a timer. This is `should_take_over` in `broker/node.py`.

```python
heard = self.last_heard[name]
waited = _now(now) - (self.started if heard is None else heard)
return not self.is_leader(name) and self.caught_up[name] and waited >= self.leader_timeout + self.rank(name) * self.stagger
```

The timeout is 1.5 seconds, plus a 0.5-second stagger for each place the broker sits down the partition's preference order. For login, broker 2 is next in line after broker 1, so it waits 2 seconds and broker 3 waits 2.5. That is why the median takeover in my measurements was 1.97 seconds. Raft gives every broker a random timeout so that two of them rarely start at once, and the fixed order does the same job while also deciding who goes first. A timeout is only ever a guess, though, because a leader that is slow or briefly cut off looks exactly like one that crashed. The rest of the takeover has to stay safe when the guess is wrong.

### Epochs and votes

A broker that wants to take over asks for a new epoch, one higher than any it has seen, and needs a majority to agree. It asks twice. The first round is a dry run that changes nothing, so a broker that is cut off from the others gets no answers and stops there without pushing up everyone's epoch (Raft calls this PreVote). The second round is for real. Each broker decides how to answer in `BrokerNode.grant`.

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

A broker refuses if it is the leader, if it has heard from the leader recently, if it only just started, if it is still catching up after a crash, or if it has already moved to that epoch. The `catching_up` check is the fix for the restarted-broker bug from the previous section, and the `epoch_taken` check matters most. A broker votes at most once per epoch, so two candidates can never both collect a majority for the same epoch, and there is at most one leader per epoch.

Epochs also deal with the old leader if it turns out to be alive. Every message between brokers carries its sender's epoch, and a broker rejects anything from an older one. An old leader that comes back hears about the newer epoch in the first reply it gets and steps down. A leader that can't reach a majority for 1.5 seconds steps down on its own, so a cut-off leader stops accepting writes soon after it is cut off.

### Taking over the log

The brokers that vote yes send back the end of their logs, and the new leader keeps the most up-to-date one, comparing the epoch of the last entry first and the length second. This is in `BrokerNode.become_leader`.

```python
best = max(replies, key=lambda r: (r["last_epoch"], r["length"]), default=None)
```

Thanks to the majority overlap from the previous section, that log has every committed line. The tricky part is the lines that came along which nobody had confirmed as committed. A leader only commits lines from its own epoch by counting copies, because a line from an older epoch can sit on a majority and still be replaced by a later leader. So the new leader adds one marker entry in its own epoch on top of the inherited lines.

```python
if partition.commit_index < len(partition) - 1:
    partition.append(marker_line(name, epoch, self.id), epoch)
```

Once the marker is on a majority, it is committed, and so is every line before it. Raft does the same with a no-op entry. My first version did something else. It re-stamped the inherited lines with the new leader's epoch, so two copies of the same committed line could end up with different epochs on different brokers. With the marker, every line keeps the epoch it was written in, and every copy of a committed line is identical. Consumers and the archive skip markers, and the dashboard shows them as "broker N took over".

### Handing the partition back

After a takeover, one broker leads two partitions and can't keep up, as the Architecture section explained. So once a partition's first-choice broker is back and has been caught up for 5 seconds, the stand-in leader hands the partition back. It stops accepting new lines, waits until the first-choice broker has every line, and then tells it to take over at once. That takeover goes through the same vote, with the old leader voting yes and stepping down. Raft calls this leadership transfer, and Kafka has the same idea as preferred leader election. In my measurements the handback came about 5.7 seconds after the crashed broker restarted.

All of this keeps the cluster consistent, and the next section looks at what that costs.

## Choosing Consistency Under the CAP Theorem

The CAP theorem says that when the network splits, a system has to choose between consistency and availability. My cluster chooses consistency. A broker that can't reach a majority stops accepting writes, and producers hold on to their lines and retry until a majority is back, so nothing is ever written on both sides of a split. The cost shows up in the measurements. After a leader crashes, nobody leads for about 2 seconds and about 25 login lines pile up, and with half of all messages between brokers lost, the slowest 1% of acknowledgements take close to half a second. Through all of it, every acknowledged line stays stored.

The cluster is close to linearizable, meaning it behaves like a single machine. Writes are only acknowledged once committed, and reads go to the leader. The one gap is that a leader doesn't check it is still the leader before answering a read, so a leader that was just cut off can serve out-of-date reads for up to 1.5 seconds before stepping down. A read lease or a quick majority check before each read would close it.

## Breaking It on Purpose with Chaos Testing

Coming soon.

## Results

![Time until another broker leads after a leader crash](images/takeover_times.png)

![Lines waiting before, during and after a leader crash](images/takeover_backlog.png)

![Throughput at different levels of message loss](images/throughput_vs_loss.png)

![Acknowledgement latency at different levels of message loss](images/latency_vs_loss.png)

## What I Learned

Coming soon.

## What I'd Do Next

Coming soon.

## Try It Yourself

Coming soon.

---
