"""The web server for one broker.

Run one per broker:

    python -m broker.server 1
    python -m broker.server 1 --rejoin   # coming back after a crash (see "Rejoining" in node.py)
    python -m broker.server 1 --capacity 0   # no limit on lines a second (scripts/measure.py uses this)

Endpoints:
    POST /partitions/{name}/append      store a log line; replies once it is committed (leader only)
    GET  /partitions/{name}/read        committed lines from an offset (leader only)
    POST /partitions/{name}/replicate   entries copied from the leader (followers only)
    POST /partitions/{name}/takeover    another broker asks to take over the partition
    POST /partitions/{name}/lead-now    the leader asks this broker to take over at once (a handover)
    GET  /state                         summary of every partition, for the dashboard (?tail=N: last N entries)
    GET  /admin/chaos                   which messages to other brokers are being lost
    POST /admin/chaos                   lose or delay messages to other brokers (see chaos.py)
    POST /admin/heal                    stop losing and delaying messages

A request for a partition this broker doesn't lead gets a 421 response with
the leader's ID (null while it knows no leader), so the client can retry
there. An append that can't be committed in time (a majority of brokers can't
be reached, or this broker stopped leading) gets a 503, and the producer keeps
the line and retries.

A broker can handle `capacity` lines a second (config.CAPACITY), one at a
time, like a server with one disk to write to. Lines for every partition it
leads share that capacity, so a broker that leads two partitions after a
takeover serves each one more slowly, and producers fall behind until it
hands one back (see "Handing leadership back" in node.py).
"""

import asyncio
import sys
import time
from collections import deque
from contextlib import asynccontextmanager
from typing import Literal

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from broker import config
from broker.chaos import Chaos, ChaosTransport
from broker.node import BrokerNode, NotFollowerError, NotLeaderError, TransferringError, UnknownPartitionError
from broker.partition import ConflictError, StaleEpochError
from broker.replication import Replicator
from broker.takeover import Takeover


class LogLine(BaseModel):
    msg_id: str
    service: str
    level: Literal["INFO", "WARN", "ERROR"]
    text: str
    ts: float


class MarkerLine(BaseModel):
    """The entry a new leader writes when it takes over (see partition.marker_line).

    Only brokers write these: producers append LogLines.
    """
    msg_id: str
    service: str
    marker: Literal[True]
    leader: int
    epoch: int = Field(ge=0)
    text: str


class Entry(BaseModel):
    offset: int = Field(ge=0)
    epoch: int = Field(ge=0)
    line: LogLine | MarkerLine


class ReplicateRequest(BaseModel):
    leader: int
    epoch: int = Field(ge=0)
    start: int = Field(ge=0)
    prev_msg_id: str | None = None
    prev_epoch: int | None = None
    entries: list[Entry]
    commit_index: int = Field(ge=-1)
    to: str | None = None  # the incarnation of this broker the leader means to reach
    length: int | None = Field(None, ge=0)  # the leader's log length when it sent this


class ChaosSettings(BaseModel):
    blocked: list[int] | None = None
    no_reply: list[int] | None = None
    drop_rate: float | None = Field(None, ge=0, le=1)
    delay_rate: float | None = Field(None, ge=0, le=1)
    max_delay: float | None = Field(None, ge=0, le=300)


class TakeoverRequest(BaseModel):
    candidate: int
    epoch: int = Field(ge=1)
    commit_index: int = Field(ge=-1)
    dry_run: bool = False
    transfer: bool = False


class LeadNowRequest(BaseModel):
    leader: int
    epoch: int = Field(ge=0)


class Workload:
    """The work a broker does storing lines, limited to `capacity` lines a second.

    Each line takes 1 / capacity seconds, and lines are handled one at a
    time, so lines arriving faster than that wait their turn. Without a
    capacity, lines take no time. It also counts lines handled over the last
    `window` seconds, for the dashboard.
    """

    def __init__(self, capacity=None, window=5.0, clock=time.monotonic):
        self.capacity = capacity
        self.cost = 1 / capacity if capacity else 0.0
        self.window = window
        self.clock = clock
        self.lock = asyncio.Lock()
        self.handled = deque()  # when each recent line was handled
        self.queued = 0  # lines waiting for their turn

    async def handle(self):
        """Do the work for one line."""
        self.queued += 1
        try:
            async with self.lock:
                if self.cost:
                    await asyncio.sleep(self.cost)
        finally:
            self.queued -= 1
        self.handled.append(self.clock())

    def stats(self):
        """Lines a second over the last `window`, the share of capacity used, and the queue."""
        now = self.clock()
        while self.handled and now - self.handled[0] > self.window:
            self.handled.popleft()
        rate = len(self.handled) / self.window
        return {
            "capacity": self.capacity,
            "lines_per_s": round(rate, 1),
            "busy": min(1.0, round(rate * self.cost, 2)) if self.capacity else None,
            "queued": self.queued,
        }


def create_app(broker_id, brokers=config.BROKERS, interval=0.2, batch=500, ack_timeout=1.0,
               leader_timeout=1.5, stagger=0.5, transport=None, rejoining=False, capacity=None,
               handback_after=None):
    """Build the app for one broker.

    `brokers` maps every broker ID to its URL. `interval` and `batch` tune
    replication (see Replicator), and `ack_timeout` is how long an append
    waits for its line to be committed before giving up with a 503.
    `leader_timeout` and `stagger` set when a follower takes over from a
    quiet leader (see BrokerNode). `transport` replaces the HTTP transport
    used to reach other brokers, for tests; messages still pass through the
    chaos controls first. `rejoining` marks a broker that is coming back
    after a crash (see BrokerNode). `capacity` is how many lines a second
    the broker can store (None for no limit), and `handback_after` how long
    a partition's preferred broker must be caught up before leadership is
    handed back to it (None never hands back); the tests leave both off.
    """
    node = BrokerNode(broker_id, list(brokers), leader_timeout=leader_timeout, stagger=stagger,
                      rejoining=rejoining, handback_after=handback_after)
    workload = Workload(capacity)
    chaos = Chaos()
    transport = ChaosTransport(chaos, brokers, inner=transport)
    replicator = Replicator(node, brokers, interval=interval, batch=batch, transport=transport)
    takeover = Takeover(node, replicator, brokers, transport=transport)

    @asynccontextmanager
    async def lifespan(app):
        replicator.start()
        takeover.start()
        yield
        await takeover.stop()
        await replicator.stop()

    app = FastAPI(title=f"broker {broker_id}", lifespan=lifespan)
    app.state.node = node
    app.state.replicator = replicator
    app.state.chaos = chaos

    # Handlers are `async def` and only await outside the code that changes a
    # partition, so changes happen one at a time on the event loop.

    @app.exception_handler(NotLeaderError)
    async def not_leader(request, exc):
        return JSONResponse(
            status_code=421,
            content={"error": "not_leader", "partition": exc.partition, "leader": exc.leader},
        )

    @app.exception_handler(UnknownPartitionError)
    async def unknown_partition(request, exc):
        return JSONResponse(status_code=404, content={"error": "unknown_partition", "partition": str(exc)})

    @app.exception_handler(NotFollowerError)
    async def not_follower(request, exc):
        return JSONResponse(
            status_code=409,
            content={"error": "not_follower", "partition": exc.partition, "leader": exc.leader},
        )

    @app.exception_handler(StaleEpochError)
    async def stale_epoch(request, exc):
        return JSONResponse(
            status_code=409, content={"error": "stale_epoch", "epoch": exc.current, "detail": str(exc)},
        )

    @app.exception_handler(ConflictError)
    async def conflict(request, exc):
        return JSONResponse(status_code=409, content={"error": "conflict", "detail": str(exc)})

    @app.post("/partitions/{name}/append")
    async def append(name: str, line: LogLine):
        if line.service != name:
            raise HTTPException(status_code=400, detail=f"line is for {line.service}, not {name}")
        node.check_leader(name)
        await workload.handle()
        # During a handover, wait until it is done: then the client is sent
        # to the new leader, or this broker carries on.
        deadline = time.monotonic() + ack_timeout
        while node.is_leader(name) and node.transfers[name] is not None and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        try:
            offset = node.append(name, line.model_dump())
        except TransferringError:
            return JSONResponse(status_code=503, content={"error": "handing_over", "partition": name})
        replicator.wake(name)
        if not await replicator.wait_committed(name, offset, line.msg_id, ack_timeout):
            return JSONResponse(
                status_code=503,
                content={"error": "not_committed", "partition": name, "offset": offset},
            )
        return {"offset": offset}

    @app.get("/partitions/{name}/read")
    async def read(name: str, offset: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=1000)):
        entries = node.read(name, offset, limit)
        return {"entries": entries, "commit_index": node.partitions[name].commit_index}

    @app.post("/partitions/{name}/replicate")
    async def replicate(name: str, request: ReplicateRequest):
        entries = [entry.model_dump() for entry in request.entries]
        try:
            accepted, length = node.replicate(
                name, request.leader, request.epoch, request.start, entries,
                request.commit_index, request.prev_msg_id, request.prev_epoch,
                to=request.to, leader_length=request.length,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        return {"accepted": accepted, "length": length, "incarnation": node.incarnation,
                "caught_up": node.caught_up[name]}

    @app.post("/partitions/{name}/takeover")
    async def takeover_request(name: str, request: TakeoverRequest):
        if request.candidate not in node.peers:
            raise HTTPException(status_code=400, detail=f"unknown broker {request.candidate}")
        return node.grant(name, request.candidate, request.epoch, request.commit_index, request.dry_run,
                          transfer=request.transfer)

    @app.post("/partitions/{name}/lead-now")
    async def lead_now(name: str, request: LeadNowRequest):
        if name not in node.partitions:
            raise UnknownPartitionError(name)
        return {"started": takeover.lead_now(name, request.leader, request.epoch)}

    @app.get("/state")
    async def state(tail: int = Query(5, ge=0)):
        return {**node.state(tail), "chaos": chaos.settings(), "messages": chaos.stats, "load": workload.stats()}

    @app.get("/admin/chaos")
    async def get_chaos():
        return chaos.settings()

    @app.post("/admin/chaos")
    async def set_chaos(settings: ChaosSettings):
        for chosen in (settings.blocked, settings.no_reply):
            if chosen is not None and not set(chosen) <= set(node.peers):
                raise HTTPException(status_code=400, detail=f"can only block other brokers: {node.peers}")
        chaos.update(settings.blocked, settings.drop_rate, settings.delay_rate, settings.max_delay, settings.no_reply)
        print(f"chaos: {chaos.settings()}", flush=True)
        return chaos.settings()

    @app.post("/admin/heal")
    async def heal():
        chaos.heal()
        print(f"chaos: healed ({chaos.stats['late_in_flight']} delayed messages still on their way)", flush=True)
        return chaos.settings()

    return app


def main():
    args = sys.argv[1:]
    usage = (f"usage: python -m broker.server <broker id: {', '.join(map(str, config.BROKERS))}> "
             f"[--rejoin] [--capacity <lines a second, 0 for no limit>]")
    rejoining = "--rejoin" in args
    args = [a for a in args if a != "--rejoin"]
    capacity = config.CAPACITY
    if "--capacity" in args:
        i = args.index("--capacity")
        if i + 1 >= len(args) or not args[i + 1].isdigit():
            sys.exit(usage)
        capacity = int(args[i + 1]) or None
        del args[i:i + 2]
    if len(args) != 1 or not args[0].isdigit() or int(args[0]) not in config.BROKERS:
        sys.exit(usage)
    broker_id = int(args[0])
    port = config.port_of(broker_id)
    print(f"broker {broker_id} listening on port {port}" + (" (rejoining after a crash)" if rejoining else ""),
          flush=True)
    app = create_app(broker_id, rejoining=rejoining, capacity=capacity, handback_after=config.HANDBACK_AFTER)
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()
