"""The dashboard: a web page showing the cluster live, with kill/restart buttons.

    python -m dashboard.server        # then open http://127.0.0.1:8000

It starts the three brokers itself, so it can kill one (like a crash: the
process dies and its in-memory log is gone) and start it again. Stopping the
dashboard stops the brokers it started. It can also make brokers lose the
messages they send each other (see broker/chaos.py), setting every broker
so that, for example, a cut-off broker is cut off in both directions.
It can delay those messages too, and run the chaos test (see storm.py),
which does all of this at once and then checks that the cluster recovers.

In the background it looks at the cluster every second to keep a timeline
of what happened (see events.py). It also shows what the producers report
through files in data/producers/ (see producer.ProducerFiles), and sends
them commands the same way.

Endpoints:
    GET  /                      the page (dashboard/index.html)
    GET  /cluster               everything the page shows: every broker's /state (null if it doesn't
                                answer), whether its process runs, the producers, the latest events
    GET  /events                every event the timeline still holds (up to 500), newest first
    POST /brokers/{id}/kill     kill a broker's process
    POST /brokers/{id}/restart  start a broker again (it comes back empty, and rejoins)
    POST /chaos/cut-off/{id}    lose every message between that broker and the others
    POST /chaos/one-way/{id}    break one direction only: {"direction": "deaf"} (it sends, but hears
                                nothing back) or {"direction": "mute"} (it hears, but can't be heard)
    POST /chaos/cut-link        lose every message between two brokers only: {"brokers": [1, 2]}
    POST /chaos/reconnect/{id}  undo all of that for that broker only
    POST /chaos/drop            lose a share of all messages between brokers: {"rate": 0.3}
    POST /chaos/delay           delay a share of them by up to max_delay s: {"rate": 0.3, "max_delay": 60}
    POST /chaos/heal            stop losing and delaying messages
    POST /chaos/storm/start     run the chaos test (see storm.py)
    POST /chaos/storm/stop      stop it early, heal the network and restart a broker it killed
    POST /producers/{service}/pause   stop that producer making new lines (it still resends waiting ones)
    POST /producers/{service}/resume  start it again
"""

import asyncio
import json
import signal
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from typing import Literal

from broker import config
from broker.partition import is_marker
from dashboard.events import IN_SYNC, EventLog, leader_of
from dashboard.storm import SCENARIOS, Storm, archive_problems
from producer.producer import ProducerFiles

PAGE = Path(__file__).with_name("index.html")
PORT = 8000
STALE = 3.0  # seconds after which a producer's status counts as out of date
ARCHIVE_CATCH_UP = 20.0  # seconds the chaos test gives the archive to catch up before checking it


def broker_command(broker_id):
    return [sys.executable, "-m", "broker.server", str(broker_id)]


# A broker restarted after a kill has lost its log, and says so (see "Rejoining" in broker/node.py).
REJOIN_FLAG = "--rejoin"


class BrokerProcesses:
    """Starts and kills broker processes, logging each to data/logs/."""

    def __init__(self, broker_ids=tuple(config.BROKERS), command=broker_command, log_dir="data/logs"):
        self.broker_ids = list(broker_ids)
        self.command = command
        self.log_dir = Path(log_dir)
        self.processes = {}

    def is_running(self, broker_id):
        process = self.processes.get(broker_id)
        return process is not None and process.poll() is None

    def statuses(self):
        """{broker ID: "running" or "stopped"}."""
        return {b: "running" if self.is_running(b) else "stopped" for b in self.broker_ids}

    def start(self, broker_id, rejoin=False):
        """Start a broker unless it is already running.

        `rejoin` starts it as a broker coming back after a crash.
        """
        if self.is_running(broker_id):
            return
        self.log_dir.mkdir(parents=True, exist_ok=True)
        command = self.command(broker_id) + ([REJOIN_FLAG] if rejoin else [])
        with (self.log_dir / f"broker{broker_id}.log").open("a") as log:
            self.processes[broker_id] = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)

    def kill(self, broker_id):
        """Kill a broker at once, without letting it shut down cleanly."""
        if self.is_running(broker_id):
            process = self.processes[broker_id]
            process.send_signal(signal.SIGKILL)
            process.wait()

    def start_all(self):
        for broker_id in self.broker_ids:
            self.start(broker_id)

    def kill_all(self):
        for broker_id in self.broker_ids:
            self.kill(broker_id)


class DropRate(BaseModel):
    rate: float = Field(ge=0, le=1)


class OneWay(BaseModel):
    direction: Literal["deaf", "mute"]


class Link(BaseModel):
    brokers: tuple[int, int]


class StormChoice(BaseModel):
    scenario: str = "crashes"


class Delay(BaseModel):
    rate: float = Field(ge=0, le=1)
    max_delay: float = Field(60.0, ge=0, le=300)


def create_app(brokers=config.BROKERS, processes=None, data_dir="data", watch_every=1.0):
    """Build the dashboard app.

    `processes` is the BrokerProcesses the buttons control; without it the
    page only shows brokers started some other way. `data_dir` is where the
    producers leave their files. The timeline looks at the cluster every
    `watch_every` seconds.
    """
    producer_dir = Path(data_dir) / "producers"
    archive_dir = Path(data_dir) / "archive"

    @asynccontextmanager
    async def lifespan(app):
        app.state.http = httpx.AsyncClient(timeout=0.5)
        if processes is not None:
            processes.start_all()
        watcher = asyncio.create_task(watch())
        yield
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)
        await storm.stop()
        if processes is not None:
            processes.kill_all()
        await app.state.http.aclose()

    app = FastAPI(title="dashboard", lifespan=lifespan)
    app.state.cut_off = set()  # brokers cut off from the others, until reconnected or healed
    app.state.one_way = {}  # broker -> "deaf" or "mute"
    app.state.cut_links = set()  # frozensets of two brokers that can't reach each other
    app.state.events = EventLog(config.PARTITIONS)
    events = app.state.events

    async def fetch_state(broker_id):
        try:
            response = await app.state.http.get(f"{brokers[broker_id]}/state")
            return response.json()
        except (httpx.HTTPError, ValueError):
            return None

    async def fetch_states():
        ids = list(brokers)
        return dict(zip(ids, await asyncio.gather(*(fetch_state(b) for b in ids))))

    async def watch():
        """Record what changed in the cluster since the last look, every `watch_every` seconds."""
        while True:
            try:
                states = await fetch_states()
                events.observe(states, processes.statuses() if processes is not None else None)
                storm.sample(states, config.PARTITIONS)
            except Exception as exc:  # keep watching even if one look fails oddly
                print(f"dashboard watcher: {exc!r}", flush=True)
            await asyncio.sleep(watch_every)

    def read_producers():
        """What each producer last reported, or None if it hasn't."""
        now = time.time()
        found = {}
        for service in config.PARTITIONS:
            try:
                status = json.loads((producer_dir / f"{service}.json").read_text())
            except (OSError, ValueError):
                found[service] = None
                continue
            found[service] = {**status, "stale": now - status.get("updated", 0) > STALE}
        return found

    async def admin(broker_id, path, body=None):
        """Send a chaos setting to one broker; return its settings, or None if it's down."""
        try:
            response = await app.state.http.post(f"{brokers[broker_id]}/admin/{path}", json=body)
            response.raise_for_status()
            return response.json()
        except httpx.HTTPError:
            return None

    async def admin_all(path, body_for):
        ids = list(brokers)
        replies = await asyncio.gather(*(admin(b, path, body_for(b)) for b in ids))
        return {"brokers": dict(zip(ids, replies))}

    def check_broker(broker_id):
        if broker_id not in brokers:
            raise HTTPException(status_code=404, detail=f"no broker {broker_id}")

    def known_broker(broker_id):
        """A broker this dashboard started, so it can kill and restart it."""
        check_broker(broker_id)
        if processes is None:
            raise HTTPException(status_code=409, detail="this dashboard didn't start the brokers")

    @app.get("/")
    async def page():
        return FileResponse(PAGE)

    @app.get("/events")
    async def all_events():
        return events.recent(events.events.maxlen)

    @app.get("/cluster")
    async def cluster():
        return {
            "partitions": config.PARTITIONS,
            "brokers": await fetch_states(),
            # A broker whose process runs but doesn't answer is unreachable
            # (starting up, or hung) rather than stopped.
            "processes": processes.statuses() if processes is not None else None,
            "cut_off": sorted(app.state.cut_off),
            "one_way": app.state.one_way,
            "cut_links": sorted(sorted(link) for link in app.state.cut_links),
            "controls": processes is not None,
            "producers": read_producers(),
            "events": events.recent(30),
            "in_sync": IN_SYNC,
            "storm": storm.view(),
        }

    def check_service(service):
        if service not in config.PARTITIONS:
            raise HTTPException(status_code=404, detail=f"no service {service}")

    def control_producer(service, change):
        """Apply `change` to the producer's command file; return the new commands."""
        files = ProducerFiles(producer_dir, service)
        control = files.read_control()
        change(control)
        tmp = files.control_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(control))
        tmp.replace(files.control_path)
        return {"service": service, **control}

    @app.post("/producers/{service}/pause")
    async def pause(service: str):
        check_service(service)
        events.add("action", f"paused the {service} producer")
        return control_producer(service, lambda c: c.update(paused=True))

    @app.post("/producers/{service}/resume")
    async def resume(service: str):
        check_service(service)
        events.add("action", f"resumed the {service} producer")
        return control_producer(service, lambda c: c.update(paused=False))

    async def apply_cut_offs():
        """Set every broker's blocked and no-reply lists from the network the dashboard broke.

        The dashboard remembers which brokers it cut off, which links it
        cut, and which brokers it made deaf or mute: with two cut off, the
        third blocks everyone too, so the brokers' settings alone can't say
        which ones were meant to be cut off. A message from b to o is lost
        if either is cut off, their link is cut, o is deaf or b is mute; it
        arrives but its reply is lost if b is deaf or o is mute.
        """
        cut, one_way, links = app.state.cut_off, app.state.one_way, app.state.cut_links

        def lost(b, o):
            return (b in cut or o in cut or frozenset((b, o)) in links
                    or one_way.get(o) == "deaf" or one_way.get(b) == "mute")

        def settings(b):
            others = [o for o in brokers if o != b]
            blocked = [o for o in others if lost(b, o)]
            no_reply = [o for o in others if o not in blocked
                        and (one_way.get(b) == "deaf" or one_way.get(o) == "mute")]
            return {"blocked": blocked, "no_reply": no_reply}

        return await admin_all("chaos", settings)

    def network_trouble():
        """The parts of the network the dashboard broke, in words."""
        trouble = [f"broker {b} cut off" for b in sorted(app.state.cut_off)]
        trouble += [f"broker {b} " + ("hears nothing" if d == "deaf" else "can't be heard")
                    for b, d in sorted(app.state.one_way.items())]
        trouble += [f"brokers {a} and {b} can't reach each other" for a, b in sorted(map(sorted, app.state.cut_links))]
        return trouble

    @app.post("/chaos/cut-off/{broker_id}")
    async def cut_off(broker_id: int):
        check_broker(broker_id)
        app.state.cut_off.add(broker_id)
        events.add("action", f"cut off broker {broker_id}")
        return await apply_cut_offs()

    @app.post("/chaos/one-way/{broker_id}")
    async def one_way(broker_id: int, setting: OneWay):
        check_broker(broker_id)
        app.state.one_way[broker_id] = setting.direction
        events.add("action", f"broker {broker_id} now " + (
            "sends but hears nothing back" if setting.direction == "deaf" else "hears everything but can't be heard"))
        return await apply_cut_offs()

    @app.post("/chaos/cut-link")
    async def cut_link(link: Link):
        a, b = link.brokers
        check_broker(a)
        check_broker(b)
        if a == b:
            raise HTTPException(status_code=400, detail="a link joins two different brokers")
        app.state.cut_links.add(frozenset((a, b)))
        events.add("action", f"cut the link between brokers {a} and {b}")
        return await apply_cut_offs()

    @app.post("/chaos/reconnect/{broker_id}")
    async def reconnect(broker_id: int):
        check_broker(broker_id)
        app.state.cut_off.discard(broker_id)
        app.state.one_way.pop(broker_id, None)
        app.state.cut_links = {link for link in app.state.cut_links if broker_id not in link}
        events.add("action", f"reconnected broker {broker_id}")
        return await apply_cut_offs()

    @app.post("/chaos/drop")
    async def drop(setting: DropRate):
        events.add("action", f"brokers now lose {setting.rate:.0%} of their messages")
        return await admin_all("chaos", lambda b: {"drop_rate": setting.rate})

    @app.post("/chaos/delay")
    async def delay(setting: Delay):
        events.add("action", f"brokers now delay {setting.rate:.0%} of their messages by up to "
                             f"{setting.max_delay:g} s")
        return await admin_all("chaos", lambda b: {"delay_rate": setting.rate, "max_delay": setting.max_delay})

    @app.post("/chaos/heal")
    async def heal():
        app.state.cut_off.clear()
        app.state.one_way.clear()
        app.state.cut_links.clear()
        storm_noise.clear()
        events.add("action", "healed the network")
        return await admin_all("heal", lambda b: None)

    @app.post("/chaos/storm/start")
    async def storm_start(choice: StormChoice | None = None):
        scenario = (choice or StormChoice()).scenario
        if scenario not in SCENARIOS:
            raise HTTPException(status_code=404, detail=f"no chaos test {scenario!r}: try {', '.join(SCENARIOS)}")
        if processes is None:
            raise HTTPException(status_code=409, detail="this dashboard didn't start the brokers")
        if not storm.start(scenario):
            raise HTTPException(status_code=409, detail="a chaos test is already running")
        events.add("action", f"started the chaos test: {SCENARIOS[scenario]['title'].lower()}")
        return storm.view()

    @app.post("/chaos/storm/stop")
    async def storm_stop():
        if not await storm.stop():
            raise HTTPException(status_code=409, detail="the chaos test isn't running")
        return storm.view()

    @app.post("/brokers/{broker_id}/kill")
    async def kill(broker_id: int):
        known_broker(broker_id)
        processes.kill(broker_id)
        events.add("action", f"killed broker {broker_id}")
        return {"broker": broker_id, "running": False}

    @app.post("/brokers/{broker_id}/restart")
    async def restart(broker_id: int):
        known_broker(broker_id)
        processes.start(broker_id, rejoin=True)
        events.add("action", f"restarted broker {broker_id}")
        return {"broker": broker_id, "running": True}

    # ----- What the chaos test can do: the same as the buttons -----

    storm_noise = {}  # the drop and delay settings the chaos test set, until healed

    async def network(**settings):
        storm_noise.update(settings)
        events.add("action", f"brokers now lose {settings['drop_rate']:.0%} of their messages and delay "
                             f"{settings['delay_rate']:.0%} by up to {settings['max_delay']:g} s")
        return await admin_all("chaos", lambda b: settings)

    async def storm_restart(broker_id):
        """Restart a broker; once it answers, give it the network settings the others have."""
        await restart(broker_id)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and await fetch_state(broker_id) is None:
            await asyncio.sleep(0.2)
        if storm_noise:
            await admin(broker_id, "chaos", storm_noise)
        await apply_cut_offs()

    def read_archive(name):
        """The entries in a partition's archive file, in file order."""
        path = archive_dir / f"{name}.jsonl"
        if not path.exists():
            return []
        with path.open() as f:
            return [json.loads(line) for line in f if line.strip()]

    async def read_committed(broker_id, name):
        """(offset, msg_id) of every committed log line of `name`, read from its leader.

        New leaders' marker entries are left out, as consumers skip them.
        """
        lines = []
        offset = 0
        while True:
            response = await app.state.http.get(f"{brokers[broker_id]}/partitions/{name}/read",
                                                params={"offset": offset, "limit": 1000})
            entries = response.json()["entries"]
            if not entries:
                return lines
            lines += [(entry["offset"], entry["line"]["msg_id"]) for entry in entries if not is_marker(entry)]
            offset = entries[-1]["offset"] + 1

    async def check_archive():
        """What's wrong with the archive compared with the cluster; None if there is no archive.

        Reads every line the leaders have committed now, gives the archive
        consumer up to ARCHIVE_CATCH_UP seconds to write them all, then
        compares each file line by line with its leader's log.
        """
        if not archive_dir.exists():
            return None
        states = await fetch_states()
        leaders = {name: leader_of(states, name) for name in config.PARTITIONS}
        if any(leader is None for leader in leaders.values()):
            return ["a partition has no leader to compare the archive with"]
        try:
            committed = {name: await read_committed(leader[0], name) for name, leader in leaders.items()}
        except (httpx.HTTPError, ValueError, KeyError) as exc:
            return [f"couldn't read the cluster to compare the archive with: {exc!r}"]
        deadline = time.monotonic() + ARCHIVE_CATCH_UP
        while True:
            archived = {name: await asyncio.to_thread(read_archive, name) for name in config.PARTITIONS}
            if all(len(archived[n]) >= len(committed[n]) for n in committed) or time.monotonic() >= deadline:
                break
            await asyncio.sleep(0.5)
        found = []
        for name in config.PARTITIONS:
            found += archive_problems(name, archived[name], committed[name])
        return found

    app.state.storm = storm = Storm(SimpleNamespace(
        partitions=config.PARTITIONS,
        preference=config.PREFERENCE,
        states=fetch_states,
        processes=lambda: processes.statuses() if processes is not None else None,
        network_trouble=network_trouble,
        producers=read_producers,
        event=events.add,
        network=network,
        cut_off=cut_off,
        one_way=lambda b, direction: one_way(b, OneWay(direction=direction)),
        cut_link=lambda a, b: cut_link(Link(brokers=(a, b))),
        reconnect=reconnect,
        kill=kill,
        restart=storm_restart,
        heal=heal,
        check_archive=check_archive,
    ))

    return app


def main():
    print(f"dashboard on http://127.0.0.1:{PORT}", flush=True)
    uvicorn.run(create_app(processes=BrokerProcesses()), host="127.0.0.1", port=PORT, log_level="warning")


if __name__ == "__main__":
    main()
