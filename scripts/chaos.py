"""Break the running cluster on purpose, from the terminal.

    python scripts/chaos.py kill 2        # kill broker 2 (its log is lost)
    python scripts/chaos.py restart 2     # start it again, empty
    python scripts/chaos.py cut-off 1     # lose every message between broker 1 and the others
    python scripts/chaos.py reconnect 1   # undo cut-off or one-way for broker 1 only
    python scripts/chaos.py one-way 1 deaf  # broker 1 sends, but hears nothing back (or: mute)
    python scripts/chaos.py drop 30%      # lose 30% of all messages between brokers
    python scripts/chaos.py delay 30% 60  # delay 30% of them, by up to 60 s each
    python scripts/chaos.py heal          # stop losing and delaying messages
    python scripts/chaos.py storm         # run the crash-and-rejoin chaos test (the dashboard shows it)
    python scripts/chaos.py storm partitions  # run the shifting-partitions chaos test
    python scripts/chaos.py storm stop    # stop it early
    python scripts/chaos.py pause login   # stop the login producer making new lines (resume to start again)
    python scripts/chaos.py status        # who is up, who leads, what is being lost

It sends each command to the dashboard server (started by start_cluster.sh),
which controls the brokers; the dashboard page shows the effect.
"""

import argparse
import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from broker import config  # noqa: E402
from scripts.watch import OVERLOADED, leader_of  # noqa: E402

DASHBOARD = "http://127.0.0.1:8000"


def parse_rate(text):
    """Accept "30%", "30" or "0.3" and return 0.3."""
    value = float(text.rstrip("%"))
    if text.endswith("%") or value > 1:
        value /= 100
    if not 0 <= value <= 1:
        raise argparse.ArgumentTypeError("the rate must be between 0% and 100%")
    return value


def describe(cluster):
    """Summarize /cluster in a few lines."""
    brokers = cluster["brokers"]
    lines = []
    for broker_id, state in brokers.items():
        if state is None:
            lines.append(f"broker {broker_id}: down")
            continue
        chaos = state["chaos"]
        notes = []
        if chaos["blocked"]:
            notes.append(f"not reaching broker {', '.join(map(str, chaos['blocked']))}")
        if chaos.get("no_reply"):
            notes.append(f"hearing nothing back from broker {', '.join(map(str, chaos['no_reply']))}")
        if chaos["drop_rate"]:
            notes.append(f"losing {chaos['drop_rate']:.0%} of messages")
        if chaos.get("delay_rate"):
            notes.append(f"delaying {chaos['delay_rate']:.0%} of messages by up to {chaos['max_delay']:g} s")
        late = state.get("messages", {}).get("late_in_flight")
        if late:
            notes.append(f"{late} delayed messages on their way")
        load = state.get("load") or {}
        busy = f", {load['busy']:.0%} busy" if load.get("capacity") else ""
        if load.get("capacity") and load["busy"] >= OVERLOADED:
            busy += ", overloaded"
        lines.append(f"broker {broker_id}: up{busy}" + (f" ({'; '.join(notes)})" if notes else ""))
    states = {b: s for b, s in brokers.items()}
    for name in cluster["partitions"]:
        leader = leader_of(states, name)
        if leader is None:
            lines.append(f"{name}: no leader")
            continue
        line = f"{name}: led by broker {leader[0]} in epoch {leader[1]}"
        preferred = states[leader[0]]["partitions"][name].get("preferred")
        if preferred is not None and preferred != int(leader[0]):  # IDs are strings in JSON
            line += f", standing in for broker {preferred} until it has caught up"
        lines.append(line)
    storm = cluster.get("storm") or {}
    if storm.get("phase") in ("chaos", "recovering"):
        lines.append(f"chaos test ({storm['title'].lower()}): "
                     + ("running" if storm["phase"] == "chaos" else "chaos stopped, waiting for normal"))
        if storm.get("issues"):
            lines.append("  still waiting for: " + "; ".join(storm["issues"][:3])
                         + (f"; and {len(storm['issues']) - 3} more" if len(storm["issues"]) > 3 else ""))
    elif storm.get("result"):
        lines.append(f"chaos test ({storm['title'].lower()}): {storm['result']}")
    return "\n".join(lines)


def run(args, http):
    """Carry out one command; return what to print."""
    if args.command == "status":
        return describe(http.get("/cluster").json())
    if args.command in ("kill", "restart"):
        reply = http.post(f"/brokers/{args.broker}/{args.command}")
        done = f"{'killed' if args.command == 'kill' else 'restarted'} broker {args.broker}"
    elif args.command == "cut-off":
        reply = http.post(f"/chaos/cut-off/{args.broker}")
        done = f"cut off broker {args.broker}"
    elif args.command == "reconnect":
        reply = http.post(f"/chaos/reconnect/{args.broker}")
        done = f"reconnected broker {args.broker}"
    elif args.command in ("pause", "resume"):
        reply = http.post(f"/producers/{args.service}/{args.command}")
        done = (f"paused the {args.service} producer: it stops making new lines" if args.command == "pause"
                else f"resumed the {args.service} producer")
    elif args.command == "drop":
        reply = http.post("/chaos/drop", json={"rate": args.rate})
        done = f"brokers now lose {args.rate:.0%} of the messages they send each other"
    elif args.command == "delay":
        reply = http.post("/chaos/delay", json={"rate": args.rate, "max_delay": args.max_delay})
        done = f"brokers now delay {args.rate:.0%} of the messages they send each other, by up to {args.max_delay:g} s"
    elif args.command == "one-way":
        reply = http.post(f"/chaos/one-way/{args.broker}", json={"direction": args.direction})
        done = f"broker {args.broker} now " + ("sends but hears nothing back" if args.direction == "deaf"
                                               else "hears everything but can't be heard")
    elif args.command == "storm":
        if args.what == "stop":
            reply = http.post("/chaos/storm/stop")
            done = "stopped the chaos test and healed the network"
        else:
            reply = http.post("/chaos/storm/start", json={"scenario": args.what})
            done = "started the chaos test; watch it on the dashboard, or run `status`"
    else:
        reply = http.post("/chaos/heal")
        done = "network healed"
    if reply.status_code != 200:
        return f"failed: {reply.status_code} {reply.json().get('detail', reply.text)}"
    down = [b for b, settings in reply.json().get("brokers", {}).items() if settings is None]
    if down:
        done += f" (broker {', '.join(down)} is down and was skipped)"
    return done


def parser():
    p = argparse.ArgumentParser(description="Break the running cluster on purpose.")
    p.add_argument("--url", default=DASHBOARD, help=f"dashboard server (default {DASHBOARD})")
    commands = p.add_subparsers(dest="command", required=True)
    for name, help_text in (("kill", "kill a broker; its log is lost"),
                            ("restart", "start a killed broker again, empty"),
                            ("cut-off", "lose every message between a broker and the others"),
                            ("reconnect", "undo cut-off or one-way for one broker")):
        commands.add_parser(name, help=help_text).add_argument("broker", type=int)
    for name, help_text in (("pause", "stop a producer making new lines (it still sends waiting ones)"),
                            ("resume", "let a paused producer make lines again")):
        commands.add_parser(name, help=help_text).add_argument("service", choices=config.PARTITIONS)
    commands.add_parser("drop", help="lose a share of all messages between brokers").add_argument("rate", type=parse_rate)
    delay = commands.add_parser("delay", help="delay a share of all messages between brokers")
    delay.add_argument("rate", type=parse_rate)
    delay.add_argument("max_delay", type=float, nargs="?", default=60.0, help="longest delay in seconds (default 60)")
    one_way = commands.add_parser("one-way", help="break one direction of a broker's links")
    one_way.add_argument("broker", type=int)
    one_way.add_argument("direction", choices=("deaf", "mute"),
                         help="deaf: it sends but hears nothing back; mute: it hears but can't be heard")
    storm = commands.add_parser("storm", help="run a chaos test (many failures at once), or stop it")
    storm.add_argument("what", nargs="?", choices=("crashes", "partitions", "stop"), default="crashes")
    commands.add_parser("heal", help="stop losing and delaying messages")
    commands.add_parser("status", help="show who is up, who leads, and what is being lost")
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        with httpx.Client(base_url=args.url, timeout=5) as http:
            print(run(args, http))
    except httpx.TransportError:
        sys.exit(f"can't reach the dashboard at {args.url}; is the cluster running (scripts/start_cluster.sh)?")


if __name__ == "__main__":
    main()
