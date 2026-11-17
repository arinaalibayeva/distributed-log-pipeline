"""Failure injection for one broker: losing and delaying the messages it sends to other brokers.

Every message a broker sends to another broker (replication, heartbeats,
takeover requests) goes through ChaosTransport, which can lose or delay it:

- `blocked` brokers get nothing, like a broken network link. Cutting a broker
  off from the cluster means it blocks every other broker and every other
  broker blocks it (the dashboard and scripts/chaos.py do both sides).
- `no_reply` brokers get every message, but their replies are lost: the
  link back is broken. With `blocked`, this makes one-way failures: a broker
  whose replies from everyone are lost, and which everyone blocks, can send
  but hears nothing ("deaf"); one that blocks everyone, and whose replies
  everyone loses, hears everything but can't be heard ("mute").
- `drop_rate` is the share of messages to any broker that are lost. Half of
  the lost messages never arrive; for the other half the message arrives
  and is handled, but the reply is lost, so the sender can't tell whether
  it got through. Both must be safe: the sender just retries.
- `delay_rate` is the share of messages that are held back, each for a
  random time between MIN_DELAY and `max_delay` seconds. Delays are spread
  evenly on a log scale, so most are short and a few are very long (with a
  60 s maximum, about one in ten waits over 30 s). A sender only waits for
  a reply for its usual timeout: a message delayed longer than that looks
  lost to the sender, but still arrives later, long after newer messages,
  possibly from a leader that has since been replaced, or at a broker that
  has since restarted. Late messages are still delivered after the network
  is healed; only a broker that is cut off when one arrives loses it.

Producers and consumers are not affected; their lost acks are covered by
the tests (see TestTransport in tests/conftest.py).
"""

import asyncio
import math
import random

import httpx

MIN_DELAY = 0.05  # seconds; the shortest delay a delayed message gets


class Chaos:
    def __init__(self, rng=None):
        self.rng = rng or random.Random()
        self.blocked = set()
        self.no_reply = set()
        self.drop_rate = 0.0
        self.delay_rate = 0.0
        self.max_delay = 0.0
        # What happened to messages since this broker started, for the dashboard.
        self.stats = {"dropped": 0, "delayed": 0, "late_in_flight": 0, "delivered_late": 0}

    def settings(self):
        return {"blocked": sorted(self.blocked), "no_reply": sorted(self.no_reply), "drop_rate": self.drop_rate,
                "delay_rate": self.delay_rate, "max_delay": self.max_delay}

    def update(self, blocked=None, drop_rate=None, delay_rate=None, max_delay=None, no_reply=None):
        """Change the settings given; leave the others as they are."""
        for name, rate in (("drop_rate", drop_rate), ("delay_rate", delay_rate)):
            if rate is not None and not 0 <= rate <= 1:
                raise ValueError(f"{name} must be between 0 and 1")
        if max_delay is not None and max_delay < 0:
            raise ValueError("max_delay can't be negative")
        if blocked is not None:
            self.blocked = set(blocked)
        if no_reply is not None:
            self.no_reply = set(no_reply)
        if drop_rate is not None:
            self.drop_rate = drop_rate
        if delay_rate is not None:
            self.delay_rate = delay_rate
        if max_delay is not None:
            self.max_delay = max_delay

    def heal(self):
        """Stop losing and delaying new messages. Messages already delayed still arrive."""
        self.blocked = set()
        self.no_reply = set()
        self.drop_rate = 0.0
        self.delay_rate = 0.0
        self.max_delay = 0.0

    def fate(self, target):
        """Decide what happens to a message for broker `target`.

        Returns "send", "drop_request" (it never arrives) or "drop_reply"
        (it arrives, but the reply is lost).
        """
        if target in self.blocked:
            return "drop_request"
        if target in self.no_reply:
            return "drop_reply"
        if self.drop_rate and self.rng.random() < self.drop_rate:
            return self.rng.choice(["drop_request", "drop_reply"])
        return "send"

    def delay(self):
        """Return how many seconds to hold back a message that is sent (0 for none)."""
        if not self.delay_rate or self.max_delay <= MIN_DELAY or self.rng.random() >= self.delay_rate:
            return 0.0
        return math.exp(self.rng.uniform(math.log(MIN_DELAY), math.log(self.max_delay)))


class ChaosTransport(httpx.AsyncBaseTransport):
    """An HTTP transport to the other brokers that loses and delays messages as `chaos` says."""

    def __init__(self, chaos, brokers, inner=None):
        self.chaos = chaos
        self.broker_at = {httpx.URL(url).port: broker_id for broker_id, url in brokers.items()}
        self.inner = inner or httpx.AsyncHTTPTransport()
        self.late = set()  # tasks delivering messages after their sender gave up

    async def handle_async_request(self, request):
        target = self.broker_at.get(request.url.port)
        fate = self.chaos.fate(target)
        if fate == "drop_request":
            self.chaos.stats["dropped"] += 1
            raise httpx.ConnectError("message lost (chaos)", request=request)
        if fate == "send":
            delay = self.chaos.delay()
            if delay:
                await self._hold(request, target, delay)
        response = await self.inner.handle_async_request(request)
        if fate == "drop_reply":
            self.chaos.stats["dropped"] += 1
            await response.aread()
            await response.aclose()
            raise httpx.ReadTimeout("reply lost (chaos)", request=request)
        return response

    async def _hold(self, request, target, delay):
        """Hold a message back for `delay` seconds.

        If the sender would still be waiting by then, it gets the reply late
        but in time. Otherwise it gives up after its usual timeout, as if the
        message were lost, and the message is delivered later anyway.
        """
        self.chaos.stats["delayed"] += 1
        timeouts = dict(request.extensions.get("timeout") or {})
        patience = timeouts.get("read")
        if patience is None or delay < patience:
            await asyncio.sleep(delay)
            # What is left of the sender's patience is all the reply may take.
            request.extensions = {**request.extensions, "timeout": {
                key: None if value is None else max(value - delay, 0.01) for key, value in timeouts.items()}}
            return
        task = asyncio.create_task(self._deliver_late(request, target, delay))
        self.late.add(task)
        task.add_done_callback(self.late.discard)
        await asyncio.sleep(patience)
        raise httpx.ReadTimeout(f"no reply in time (message delayed {delay:.1f}s by chaos)", request=request)

    async def _deliver_late(self, request, target, delay):
        stats = self.chaos.stats
        stats["late_in_flight"] += 1
        try:
            await asyncio.sleep(delay)
            if target in self.chaos.blocked:  # the link is cut now: the message is lost after all
                stats["dropped"] += 1
                return
            response = await self.inner.handle_async_request(request)
            await response.aread()  # nobody is waiting for the reply any more
            await response.aclose()
            stats["delivered_late"] += 1
        except httpx.HTTPError:
            pass  # the target is down, say: the message is lost
        finally:
            stats["late_in_flight"] -= 1

    async def aclose(self):
        for task in self.late:
            task.cancel()
        await asyncio.gather(*self.late, return_exceptions=True)
        await self.inner.aclose()
