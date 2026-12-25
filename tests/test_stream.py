"""Offline tests for the stream hub (refcounting, dispatch, lifecycle) and the SSE/WS endpoints.

``FakeUpstream`` mirrors the REAL schwabdev 4.0.0 ``StreamAsync`` contract
(verified against the installed sources) so lifecycle defects cannot hide:
- ``start()`` spawns a task and RETURNS IMMEDIATELY (~0ms);
- the task "connects" (one loop tick), then flips ``active = True``;
- ``send()`` ALWAYS records into ``subscriptions`` (ADD unions per key) and
  only transmits when ``active``; recorded requests are replayed as ADDs by
  the task on login (the library's own behavior);
- ``stop()`` ends the task (LOGOUT is modeled as a wire frame).
- ack frames use the REAL wire shape (captured live against the Schwab
  streamer): command acknowledgements arrive under the TOP-LEVEL ``response``
  array with ``content`` a DICT (``code: 0`` == success); heartbeats arrive as
  ``notify`` and must be ignored.

``test_real_streamasync_lifecycle`` drives the REAL ``schwabdev.StreamAsync``
with only ``websockets.connect`` patched to an in-memory fake server.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import threading

import pytest
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient
from schwab_fakes import make_config

from schwab_api import stream as stream_module
from schwab_api.client import ClientManager, NotAuthenticatedError
from schwab_api.main import create_app
from schwab_api.stream import (
    MAX_KEYS_PER_LISTENER,
    StreamError,
    StreamHub,
    Subscription,
    normalize_fields,
    parse_request,
)


class FakeUpstream:
    """Stand-in for schwabdev.StreamAsync, mirroring its 4.0.0 lifecycle."""

    instances: list["FakeUpstream"] = []

    def __init__(self, client):
        self.client = client
        self.active = False  # real library: False until the task has logged in
        self.sent: list[dict] = []  # frames that reached the wire (only while active)
        self.receiver = None
        self.stopped = False
        self.logouts: list[dict] = []  # LOGOUT frames observed on the wire
        self._subscriptions: dict[str, dict[str, list[str]]] = {}  # the record table
        self._task: asyncio.Task | None = None
        self._should_stop = False
        self._wake = asyncio.Event()  # wakes the idle recv loop instantly on stop
        FakeUpstream.instances.append(self)

    # -- lifecycle (mirrors StreamAsync.start/_run_streamer/stop) --------------
    async def start(self, receiver, ping_interval: int = 20, **kwargs) -> None:
        # real library: spawn + return immediately; the task does the rest
        self.receiver = receiver
        self._task = asyncio.get_running_loop().create_task(self._run_streamer())

    async def _run_streamer(self) -> None:
        await asyncio.sleep(0)  # one tick: "connect" latency (active starts False)
        if self._should_stop:
            return
        # real wire order: the server answers LOGIN, then the library sets active.
        # REAL shape (captured live): acks live under the TOP-LEVEL `response`
        # array and `content` is a dict (code 0 == success)
        await self.receiver(
            {
                "response": [
                    {
                        "service": "ADMIN",
                        "command": "LOGIN",
                        "requestid": "1",
                        "content": {"code": 0, "msg": "api.er.login.success"},
                    }
                ]
            }
        )
        self.active = True  # real library: set after the LOGIN ack is received
        # real wire: a {"notify": [...]} heartbeat arrives after login and must
        # be ignored by the hub (no dispatch, no error, no listener frame)
        await self.receiver({"notify": [{"heartbeat": "..."}]})
        # replay the recorded table as ADDs, exactly like schwabdev 4.0.0
        # (per field group, response awaited per request batch)
        for service, subs in self._subscriptions.items():
            grouped: dict[str, list[str]] = {}
            for key, fields in subs.items():
                grouped.setdefault(",".join(fields), []).append(key)
            for fields, keys in grouped.items():
                request = {
                    "service": service,
                    "command": "ADD",
                    "parameters": {"keys": ",".join(keys), "fields": fields},
                }
                self.sent.append(request)
                await self._ack(request)
        while not self._should_stop:
            await self._wake.wait()  # idle "recv"; stop() wakes us with no timer delay

    async def _ack(self, request: dict) -> None:
        # REAL wire shape (captured live): command acks arrive under the
        # top-level `response` array, `content` is a dict, code 0 == success
        await self.receiver(
            {
                "response": [
                    {
                        "service": request["service"],
                        "command": request["command"],
                        "requestid": str(request.get("requestid", 1)),
                        "content": {"code": 0, "msg": f"{request['command']} command succeeded"},
                    }
                ]
            }
        )

    # -- request recording/sending (mirrors _record_request/send) --------------
    def _record_request(self, request: dict) -> None:
        parameters = request.get("parameters")
        service = request.get("service")
        command = request.get("command")
        if parameters is None or service is None:
            return
        keys = parameters.get("keys", [])
        keys = keys.split(",") if isinstance(keys, str) else list(keys)
        fields = parameters.get("fields", [])
        fields = fields.split(",") if isinstance(fields, str) else list(fields)
        subs = self._subscriptions.setdefault(service, {})
        if command == "ADD":
            for key in keys:
                if key not in subs:
                    subs[key] = list(fields)
                else:
                    subs[key] = list(set(fields) | set(subs[key]))  # real: UNION on record
        elif command == "SUBS":
            self._subscriptions[service] = {key: list(fields) for key in keys}
        elif command == "UNSUBS":
            for key in keys:
                subs.pop(key, None)

    def basic_request(self, service: str, command: str, parameters: dict | None = None) -> dict:
        return {"service": service, "command": command, "requestid": len(self.sent) + 1, "parameters": parameters or {}}

    async def send(self, request: dict, record: bool = True) -> None:
        if record:
            self._record_request(request)
        if self.active:
            if request.get("command") == "LOGOUT":
                self.logouts.append(request)
            else:
                self.sent.append(request)
                await self._ack(request)
        # else: recorded only ("queued"), like the real library

    async def push(self, *entries: dict) -> None:
        await self.receiver({"data": list(entries)})

    async def stop(self, clear_subscriptions: bool = True) -> None:
        self.stopped = True
        # real library stop(): LOGOUT while active (token still valid), then end
        if self.active:
            self.logouts.append({"service": "ADMIN", "command": "LOGOUT"})
        self.active = False
        self._should_stop = True
        self._wake.set()
        if clear_subscriptions:
            self._subscriptions = {}
        if self._task is not None:
            try:
                await self._task
            except Exception:  # noqa: BLE001 - like the real stop()
                pass
            finally:
                self._task = None

    def commands(self, service: str | None = None) -> list[tuple[str, str]]:
        return [(r["service"], r["command"]) for r in self.sent if service is None or r["service"] == service]


class StubClients:
    def __init__(self, client=None):
        self._client = client

    def get(self):
        if self._client is None:
            raise NotAuthenticatedError("no Schwab tokens stored; authorize via POST /api/v1/auth/start")
        return self._client


@pytest.fixture()
def upstream(monkeypatch):
    FakeUpstream.instances.clear()
    monkeypatch.setattr(stream_module.schwabdev, "StreamAsync", FakeUpstream)
    return FakeUpstream


@pytest.fixture()
def hub(upstream):
    clients = StubClients(client=object())
    return StreamHub(lambda: clients)


def sub(service: str, keys: str, fields: str) -> Subscription:
    return Subscription(service, frozenset(keys.split(",")), normalize_fields(fields))


async def wait_active(upstream_cls) -> "FakeUpstream":
    """Latest fake instance with its task logged in (real: active set by the task)."""
    up = upstream_cls.instances[-1]
    while not up.active:
        await asyncio.sleep(0)
    return up


async def wire_commands(instance, service: str, minimum: int) -> list[dict]:
    """Wait (bounded) until ``minimum`` wire requests for ``service`` landed, return them."""
    for _ in range(1000):
        sent = instance.commands(service)
        if len(sent) >= minimum:
            return instance.sent
        await asyncio.sleep(0)
    pytest.fail(f"wire never carried {minimum} {service} requests (saw {instance.commands(service)})")


async def collect(listener, n: int, data_only: bool = False) -> list[dict]:
    """Pull ``n`` frames; with ``data_only`` subscription acks are skipped."""
    out: list[dict] = []
    while len(out) < n:
        message = await asyncio.wait_for(listener.queue.get(), 1)
        if data_only and "status" in message:
            continue
        out.append(message)
    return out


def drain(listener) -> list[dict]:
    """Everything currently queued for this listener, without waiting.

    Hub ack frames are enqueued synchronously inside the awaited upstream
    sends, so a drain right after ``subscribe``/``_receive`` sees all of them.
    """
    out = []
    while not listener.queue.empty():
        out.append(listener.queue.get_nowait())
    return out


# ---- request parsing --------------------------------------------------------


def test_parse_request_sub_normalizes_case_and_whitespace():
    action, s = parse_request(
        {"action": "SUB", "service": "levelone_equities", "keys": " aapl , msft ", "fields": "0, 1,2"}
    )
    assert action == "sub"
    assert s == Subscription("LEVELONE_EQUITIES", frozenset({"AAPL", "MSFT"}), frozenset({"0", "1", "2"}))


def test_parse_request_rejects_admin_and_unknown_actions():
    with pytest.raises(StreamError, match="unsupported service"):
        parse_request({"action": "sub", "service": "ADMIN", "keys": "X", "fields": "0"})
    with pytest.raises(StreamError, match="action"):
        parse_request({"command": "ADD", "service": "LEVELONE_EQUITIES", "keys": "X", "fields": "0"})
    with pytest.raises(StreamError, match="JSON object"):
        parse_request(["not", "a", "dict"])


def test_parse_request_acct_activity_ignores_keys():
    action, s = parse_request({"action": "sub", "service": "ACCT_ACTIVITY", "fields": "0,1,2,3"})
    assert s.keys == frozenset({"ACCT_ACTIVITY"})


def test_parse_request_unsub_has_empty_fields():
    action, s = parse_request({"action": "unsub", "service": "LEVELONE_EQUITIES", "keys": "AAPL"})
    assert action == "unsub" and s.fields == frozenset() and s.keys == frozenset({"AAPL"})


# ---- hub: refcounting & upstream lifecycle ----------------------------------


def test_first_subscription_starts_upstream_and_sends_add(hub, upstream):
    async def scenario():
        listener = hub.attach()
        assert not hub.status()["connected"]
        await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0,1"))
        up = await wait_active(upstream)
        assert hub.status()["connected"]
        # LOGIN ack is broadcast to everyone
        assert (await collect(listener, 1))[0]["status"]["command"] == "LOGIN"
        # wire: the hub ADD was queued pre-login (recorded only); the task's
        # replay carries it onto the wire exactly once (U2a).
        assert up.commands("LEVELONE_EQUITIES") == [("LEVELONE_EQUITIES", "ADD")]
        assert up.sent[0]["parameters"] == {"keys": "AAPL", "fields": "0,1"}
        await hub.shutdown()
        assert up.stopped

    asyncio.run(scenario())


def test_second_listener_same_key_does_not_re_add_but_widens_fields(hub, upstream):
    async def scenario():
        a, b = hub.attach(), hub.attach()
        await hub.subscribe(a, sub("LEVELONE_EQUITIES", "AAPL", "0,1"))
        up = await wait_active(upstream)
        await hub.subscribe(b, sub("LEVELONE_EQUITIES", "AAPL", "0,1,2"))
        # same key + same fields -> nothing; wider fields -> one ADD with the union
        assert len(up.sent) == 2
        assert up.commands("LEVELONE_EQUITIES") == [("LEVELONE_EQUITIES", "ADD")] * 2
        assert up.sent[-1]["parameters"] == {"keys": "AAPL", "fields": "0,1,2"}
        await hub.subscribe(b, sub("LEVELONE_EQUITIES", "AAPL", "0,1"))  # subset: no-op
        assert len(up.sent) == 2
        await hub.shutdown()

    asyncio.run(scenario())


def test_unsub_only_when_last_holder_leaves_and_idle_stops_upstream(hub, upstream):
    async def scenario():
        a, b = hub.attach(), hub.attach()
        await hub.subscribe(a, sub("LEVELONE_EQUITIES", "AAPL,MSFT", "0,1"))
        up = await wait_active(upstream)
        await hub.subscribe(b, sub("LEVELONE_EQUITIES", "AAPL", "0,1"))
        # wire: a's pre-login ADD was queued; the task's replay is the only ADD
        # (b adds nothing new: the key is already fully subscribed upstream)
        assert up.commands("LEVELONE_EQUITIES") == [("LEVELONE_EQUITIES", "ADD")]
        await hub.unsubscribe(a, "LEVELONE_EQUITIES", frozenset({"AAPL"}))
        assert up.commands("LEVELONE_EQUITIES")[-1] == ("LEVELONE_EQUITIES", "ADD")  # AAPL still held by b
        # a leaves entirely -> MSFT freed, AAPL kept
        await hub.detach(a)
        assert up.commands("LEVELONE_EQUITIES")[-1] == ("LEVELONE_EQUITIES", "UNSUBS")
        assert up.sent[-1]["parameters"] == {"keys": "MSFT"}
        assert hub.status() == {"connected": True, "state": "connected", "listeners": 1, "subscriptions": 1}
        await hub.detach(b)
        # last subscription released -> upstream torn down, no restart
        await asyncio.sleep(0.05)
        assert up.stopped
        assert hub.status() == {"connected": False, "state": "idle", "listeners": 0, "subscriptions": 0}

    asyncio.run(scenario())


def test_dispatch_filters_by_service_and_key(hub, upstream):
    async def scenario():
        a, b = hub.attach(), hub.attach()
        await hub.subscribe(a, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        up = await wait_active(upstream)
        await hub.subscribe(b, sub("LEVELONE_EQUITIES", "MSFT", "0"))
        await collect(a, 3)  # LOGIN ack + replay ADD ack + live ADD ack (all broadcast)
        await collect(b, 3)
        up = upstream.instances[-1]
        await up.push(
            {
                "service": "LEVELONE_EQUITIES",
                "command": "SubsEntry",
                "content": [{"key": "AAPL", "1": 210.1}, {"key": "MSFT", "1": 300.2}, {"key": "TSLA", "1": 250.0}],
            }
        )
        await up.push(
            {"service": "ACCT_ACTIVITY", "command": "SubsEntry", "content": [{"key": "ACCT_ACTIVITY", "1": 1}]}
        )
        fa, fb = await collect(a, 1, data_only=True), await collect(b, 1, data_only=True)
        assert a.queue.empty() and b.queue.empty()  # other keys / unsubscribed services were filtered
        assert [c["key"] for c in fa[0]["content"]] == ["AAPL"]
        assert [c["key"] for c in fb[0]["content"]] == ["MSFT"]
        assert fa[0]["service"] == "LEVELONE_EQUITIES" and fa[0]["command"] == "SubsEntry"
        await hub.shutdown()

    asyncio.run(scenario())


def test_slow_consumer_is_closed_not_blocking_others(hub, upstream, monkeypatch):
    async def scenario():
        slow, fast = hub.attach(), hub.attach()
        slow.queue = asyncio.Queue(maxsize=3)  # only the slow one is tiny
        await hub.subscribe(slow, sub("LEVELONE_EQUITIES", "AAPL", "0,1"))
        up = await wait_active(upstream)
        await hub.subscribe(fast, sub("LEVELONE_EQUITIES", "AAPL", "0,1"))
        await collect(fast, 2)  # LOGIN ack + replay ADD ack -> queue empty
        for i in range(6):
            await up.push(
                {"service": "LEVELONE_EQUITIES", "command": "SubsEntry", "content": [{"key": "AAPL", "1": i}]}
            )
        assert slow.closed
        assert (await collect(fast, 1, data_only=True))[0]["content"][0]["1"] == 0
        await hub.shutdown()

    asyncio.run(scenario())


def test_per_listener_key_cap(hub):
    async def scenario():
        listener = hub.attach()
        with pytest.raises(StreamError, match="too many keys"):
            await hub.subscribe(
                listener, sub("LEVELONE_EQUITIES", ",".join(f"K{i}" for i in range(MAX_KEYS_PER_LISTENER + 1)), "0")
            )
        assert listener.subscriptions == {}
        await hub.shutdown()

    asyncio.run(scenario())


def test_hub_without_tokens_raises_and_keeps_listener_clean():
    async def scenario():
        clients = StubClients(client=None)
        hub = StreamHub(lambda: clients)
        listener = hub.attach()
        with pytest.raises(NotAuthenticatedError):
            await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        assert hub.status() == {"connected": False, "state": "idle", "listeners": 1, "subscriptions": 0}
        await hub.detach(listener)

    asyncio.run(scenario())


def test_upstream_restart_uses_exponential_backoff(hub, upstream, monkeypatch):
    """F1/R1: a 'gave up' upstream must be restarted with backoff, not hammered.

    FakeUpstream variant that models schwabdev's real give-up path (graceful
    server close 1000 -> the library task ENDS, instance abandoned, recorded
    table gone). After ~20 loop ticks only a small number of upstream
    instances may exist (1s+ backoff means no eager restart), the restart must
    re-send the aggregate table as ADDs onto the fresh instance, and the test
    must not hang.
    """

    class GaveUpUpstream(FakeUpstream):
        async def start(self, receiver, ping_interval: int = 20) -> None:
            self.receiver = receiver
            # real give-up: start() spawns the task; the "server" closes the
            # connection gracefully right after login+replay, ENDING the task
            self._task = asyncio.get_running_loop().create_task(self._run_streamer())
            asyncio.get_running_loop().create_task(self._give_up_when_active())

        async def _give_up_when_active(self) -> None:
            for _ in range(1000):  # bounded: never leaks if login never happens
                if self.active or self._should_stop:
                    break
                await asyncio.sleep(0)
            if self.active and not self._should_stop:
                self._should_stop = True  # graceful Close(1000): the task ends
                self._wake.set()

    monkeypatch.setattr(stream_module.schwabdev, "StreamAsync", GaveUpUpstream)

    async def scenario():
        listener = hub.attach()
        await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        up = await wait_active(GaveUpUpstream)  # instance #1: subscribed, then closed by the "server"
        assert (await wire_commands(up, "LEVELONE_EQUITIES", 1))[-1]["parameters"] == {"keys": "AAPL", "fields": "0"}
        for _ in range(20):  # ~20 loop ticks; a backoff-less loop would make ~20 instances
            await asyncio.sleep(0)
        assert len(GaveUpUpstream.instances) <= 3
        assert hub.status()["state"] == "backoff"  # waiting to retry, distinctly logged
        # restart (ladder accelerated): the fresh instance must carry the
        # aggregate table onto its wire as ADDs at its login
        hub._resync_backoff_base = 0.01
        old_resync, hub._resync_task = hub._resync_task, None
        if old_resync is not None:
            old_resync.cancel()  # drop the 1s-delayed retry; re-arm with the fast base
            await asyncio.gather(old_resync, return_exceptions=True)
        hub._schedule_resync()
        for _ in range(200):
            if len(GaveUpUpstream.instances) >= 2:
                break
            await asyncio.sleep(0.01)
        restarted = GaveUpUpstream.instances[-1]
        assert restarted is not GaveUpUpstream.instances[0]
        await wire_commands(restarted, "LEVELONE_EQUITIES", 1)
        assert restarted.sent[-1]["parameters"] == {"keys": "AAPL", "fields": "0"}
        await hub.shutdown()
        assert len(GaveUpUpstream.instances) <= 3  # shutdown cancels the pending resync

    asyncio.run(scenario())


def test_resync_does_not_revive_upstream_without_refs_or_after_shutdown(hub, upstream, monkeypatch):
    """F11/R9: resync re-checks _refs, and shutdown() cancels the pending resync."""

    class GaveUpUpstream(FakeUpstream):
        async def start(self, receiver, ping_interval: int = 20) -> None:
            self.receiver = receiver
            # real give-up: start() spawns the task; the "server" closes the
            # connection gracefully right after login+replay, ENDING the task
            self._task = asyncio.get_running_loop().create_task(self._run_streamer())
            asyncio.get_running_loop().create_task(self._give_up_when_active())

        async def _give_up_when_active(self) -> None:
            for _ in range(1000):  # bounded: never leaks if login never happens
                if self.active or self._should_stop:
                    break
                await asyncio.sleep(0)
            if self.active and not self._should_stop:
                self._should_stop = True  # graceful Close(1000): the task ends
                self._wake.set()

    hub._resync_backoff_base = 0.01
    monkeypatch.setattr(stream_module.schwabdev, "StreamAsync", GaveUpUpstream)

    async def scenario():
        listener = hub.attach()
        await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        await asyncio.sleep(0.05)  # let it give up; backoff (0.01-0.02s) triggers a restart
        assert len(upstream.instances) >= 2  # the backoff-driven restart happened
        # every restart replays the aggregate table onto the fresh instance's
        # record (ADDs reach its wire at that instance's login)
        restarted = upstream.instances[-1]
        await wire_commands(restarted, "LEVELONE_EQUITIES", 1)
        assert restarted.commands("LEVELONE_EQUITIES") == [("LEVELONE_EQUITIES", "ADD")]
        await hub.detach(listener)  # demand goes away while the resync ladder is running
        count = len(upstream.instances)
        await asyncio.sleep(0.05)
        assert len(upstream.instances) == count  # frozen: no restart without refs
        assert hub.status()["state"] == "idle"
        # shutdown during backoff cancels the resync; no upstream afterwards
        hub._refs[("LEVELONE_EQUITIES", "AAPL")] = {1}  # fake demand to tempt the resync
        await hub.shutdown()
        assert hub._shutdown_done
        await asyncio.sleep(0.05)
        assert len(upstream.instances) == count  # still frozen after shutdown
        with pytest.raises(StreamError, match="shut down"):
            hub._ensure_upstream()

    asyncio.run(scenario())


def test_listener_closed_during_add_send_leaves_no_phantom_refs(hub, upstream, monkeypatch):
    """F2/R2: a close racing the ADD send must not leak refs/fields/subscriptions."""

    class SlowSendUpstream(FakeUpstream):
        """send() blocks until release() so the detach can interleave (like schwabdev)."""

        release: asyncio.Event

        async def send(self, request: dict, record: bool = True) -> None:
            if record:
                self._record_request(request)
            if self.active:
                self.sent.append(request)
                await self._ack(request)
            await SlowSendUpstream.release.wait()  # park inside send; detach runs now

    async def scenario():
        SlowSendUpstream.release = asyncio.Event()
        monkeypatch.setattr(stream_module.schwabdev, "StreamAsync", SlowSendUpstream)
        listener = hub.attach()

        async def detach_soon():
            # runs while subscribe() is parked inside the awaited ADD send
            await asyncio.sleep(0.01)
            await hub.detach(listener)
            SlowSendUpstream.release.set()

        task = asyncio.create_task(detach_soon())
        with pytest.raises(StreamError, match="closed during subscribe"):
            await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL,MSFT", "0,1"))
        await task
        # no phantom refs: the rolled-back subscription must be fully gone
        assert hub._refs == {}
        assert hub._fields == {}
        assert listener.subscriptions == {}
        assert hub.status() == {"connected": False, "state": "idle", "listeners": 0, "subscriptions": 0}
        await asyncio.sleep(0.05)  # upstream torn down despite the detached listener
        assert upstream.instances[-1].stopped

    asyncio.run(scenario())


def test_basic_request_failure_rolls_back_and_surfaces_clean_error(hub, upstream, monkeypatch):
    """F5/R2: ConnectionError from basic_request leaves no refs and surfaces cleanly."""

    class FailingRequestUpstream(FakeUpstream):
        def basic_request(self, service: str, command: str, parameters: dict | None = None) -> dict:
            raise ConnectionError("Streamer info unavailable")

    async def scenario():
        monkeypatch.setattr(stream_module.schwabdev, "StreamAsync", FailingRequestUpstream)
        listener = hub.attach()
        with pytest.raises(ConnectionError, match="Streamer info unavailable"):
            await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        assert hub._refs == {} and hub._fields == {}
        assert listener.subscriptions == {}
        await asyncio.sleep(0.05)  # the demand-less upstream is torn down (A1)
        assert upstream.instances[-1].stopped
        await hub.shutdown()

    asyncio.run(scenario())


def test_release_narrows_field_union_for_remaining_holders(hub, upstream):
    """F3/R3: when the widest holder leaves, the remaining holders get narrowed ADD."""

    async def scenario():
        a, b = hub.attach(), hub.attach()
        await hub.subscribe(a, sub("LEVELONE_EQUITIES", "MSFT", "0,1"))
        up = await wait_active(upstream)
        await hub.subscribe(b, sub("LEVELONE_EQUITIES", "MSFT", "0,1,2,3"))
        assert up.sent[-1]["parameters"] == {"keys": "MSFT", "fields": "0,1,2,3"}  # union
        await hub.detach(b)  # widest holder leaves -> fields must narrow back to 0,1
        narrowing = [r for r in up.sent if r["command"] == "ADD"][-1]
        assert narrowing["parameters"] == {"keys": "MSFT", "fields": "0,1"}
        assert hub._fields["LEVELONE_EQUITIES"]["MSFT"] == frozenset({"0", "1"})
        # and A's delivered frames carry only fields 0,1
        await up.push(
            {
                "service": "LEVELONE_EQUITIES",
                "command": "SubsEntry",
                "content": [{"key": "MSFT", "0": "MSFT", "1": 300.1, "2": 300.2, "3": 300.3}],
            }
        )
        frame = await collect(a, 1, data_only=True)
        assert set(frame[0]["content"][0]) == {"key", "0", "1"}
        await hub.shutdown()

    asyncio.run(scenario())


def test_receive_delivers_live_response_array_acks_to_all_listeners(hub, upstream, caplog):
    """D1 (HIGH): acks live under the TOP-LEVEL `response` array on the real wire.

    Feeds the EXACT JSON captured live from the real Schwab streamer (UNSUBS
    ack, dict content, string requestid) plus malformed shapes: every
    ATTACHED listener gets one status frame per response entry regardless of
    its subscriptions, the SUBS snapshot under `data` still dispatches as
    before, `notify` heartbeats are ignored, and unexpected shapes are logged
    and skipped instead of raising.
    """

    async def scenario():
        a, b = hub.attach(), hub.attach()
        await hub.subscribe(a, sub("LEVELONE_EQUITIES", "AAPL", "0,1"))
        up = await wait_active(upstream)
        await hub.subscribe(b, sub("LEVELONE_EQUITIES", "MSFT", "0"))
        # subscribe() awaits the upstream send, so all ack frames are queued
        # already: drain a (LOGIN + replay ADD + live ADD) and b (live ADD)
        drain(a)
        drain(b)
        # exact live wire JSON (Debugger-verified against the real streamer)
        await up.receiver(
            '{"response":[{"service":"LEVELONE_EQUITIES","command":"UNSUBS","requestid":"3",'
            '"content":{"code":0,"msg":"UNSUBS command succeeded"}}]}'
        )
        fa, fb = await collect(a, 1), await collect(b, 1)
        for frame in (fa[0], fb[0]):  # acks reach EVERY listener, subscribed or not
            assert frame["status"]["command"] == "UNSUBS"
            assert frame["status"]["service"] == "LEVELONE_EQUITIES"
            assert frame["status"]["content"] == {"code": 0, "msg": "UNSUBS command succeeded"}
        # `data`-key entries keep the old behavior (SUBS snapshot arrives as a
        # status frame because SUBS is an ACK_COMMAND; plain data dispatches)
        await up.receiver(
            json.dumps(
                {
                    "response": [{"service": "LEVELONE_FUTURES", "command": "SUBS", "requestid": "9", "content": {}}],
                    "data": [
                        {
                            "service": "LEVELONE_EQUITIES",
                            "command": "SUBS",
                            "content": [{"key": "AAPL", "1": 1.0}],
                        }
                    ],
                }
            )
        )
        subs_status = await collect(a, 1)
        assert subs_status[0]["status"]["command"] == "SUBS"
        # the data-key SUBS snapshot is still delivered "as before": command SUBS
        # is an ack command, so it arrives as a status frame (data branch)
        snap = await collect(a, 1)
        assert snap[0]["status"]["command"] == "SUBS"
        assert snap[0]["status"]["service"] == "LEVELONE_EQUITIES"
        # b got both SUBS acks too (response-key + data-key, broadcast to everyone)
        assert [f["status"]["command"] for f in drain(b)] == ["SUBS", "SUBS"]

        async def feed(payload):
            """Drive one receiver call to completion (coroutine: yield to the loop)."""
            await up.receiver(payload)

        # notify heartbeats: ignored (no dispatch, no error, no listener frame);
        # unexpected shapes: non-object response entries are logged at debug and
        # skipped, never raised
        with caplog.at_level(logging.DEBUG, logger="schwab_api.stream"):
            await feed('{"notify":[{"heartbeat":"..."}]}')
            await feed('{"response": [42, null, []]}')
            await feed('{"data": ["nope", 3]}')
            await feed('{"totally": "unknown"}')
            await feed("[1, 2, 3]")
            await feed("not-json-at-all")  # pre-existing path: logged at warning and dropped
            # dict-content ack entries (even minimal ones) are delivered verbatim
            await feed('{"response": [{"command": "X", "content": {"code": 5}}]}')
        got = await collect(a, 1)
        assert got[0]["status"] == {"command": "X", "content": {"code": 5}}  # verbatim, dict content intact
        gotb = await collect(b, 1)
        assert gotb[0]["status"] == {"command": "X", "content": {"code": 5}}
        assert a.queue.empty() and b.queue.empty()  # none of the malformed shapes dispatched
        weird = [r for r in caplog.records if r.levelno >= logging.WARNING and "non-JSON frame" not in r.getMessage()]
        assert not weird  # everything unexpected was only debug-logged
        await hub.shutdown()

    asyncio.run(scenario())


def test_stop_race_keeps_new_generation_alive_without_stale_resync(hub, upstream, monkeypatch, caplog):
    """D2 (MED): the stop-generation race must not kill a concurrent subscribe.

    Listener A's last unsubscribe blocks INSIDE ``upstream.stop()`` (gated);
    while that await is parked, listener B subscribes. The OLD handles are
    still in place, so B must attach to a fresh generation whose ADD reaches
    the wire; the stale generation's supervisor must neither log
    'subscriptions remain: True' nor schedule a spurious resync, and B keeps
    receiving frames after the parked stop() finally completes.
    """

    class GatedStopUpstream(FakeUpstream):
        """stop() parks on an Event, modeling the ~3.8s live LOGOUT/close join."""

        gate: asyncio.Event

        async def stop(self, clear_subscriptions: bool = True) -> None:
            self.stopped = True
            self.active = False
            await GatedStopUpstream.gate.wait()  # park here while B subscribes
            await super().stop(clear_subscriptions=clear_subscriptions)

    async def scenario():
        GatedStopUpstream.gate = asyncio.Event()
        monkeypatch.setattr(stream_module.schwabdev, "StreamAsync", GatedStopUpstream)
        caplog.set_level(logging.INFO, logger="schwab_api.stream")
        a = hub.attach()
        await hub.subscribe(a, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        old = await wait_active(GatedStopUpstream)
        await collect(a, 2)  # LOGIN + ADD acks

        stop_task = asyncio.create_task(hub.unsubscribe(a, "LEVELONE_EQUITIES", frozenset({"AAPL"})))
        for _ in range(100):  # bounded: wait until unsubscribe is parked inside stop()
            if old.stopped:
                break
            await asyncio.sleep(0)
        assert old.stopped

        b = hub.attach()
        await hub.subscribe(b, sub("LEVELONE_EQUITIES", "MSFT", "0"))  # concurrent demand
        new = await wait_active(GatedStopUpstream)
        assert new is not old
        await wire_commands(new, "LEVELONE_EQUITIES", 1)  # B's ADD landed on the new generation
        await collect(b, 2)  # B got LOGIN + its ack from the live generation

        GatedStopUpstream.gate.set()  # let the OLD generation's stop() finish
        await stop_task
        await asyncio.sleep(0.05)  # let the stale supervisor's finally run
        assert hub._upstream is new  # B's upstream survived
        assert new.stopped is False
        assert new.active
        remainders = [r for r in caplog.records if "subscriptions remain: True" in r.getMessage()]
        assert not remainders  # THE BUG: the stale generation claimed demand
        resyncs = [r for r in caplog.records if "resync in" in r.getMessage()]
        assert not resyncs  # THE BUG: spurious resync scheduled by the stale generation
        # B still receives data after the parked stop completed
        await new.push({"service": "LEVELONE_EQUITIES", "command": "SubsEntry", "content": [{"key": "MSFT", "1": 1}]})
        frame = await collect(b, 1, data_only=True)
        assert frame[0]["content"][0]["key"] == "MSFT"
        await hub.shutdown()

    asyncio.run(scenario())


def test_deliberate_idle_stops_do_not_climb_the_backoff_ladder(hub, upstream, monkeypatch):
    """D3 (LOW): healthy idle stops must not increment `_consecutive_failures`.

    Three full subscribe/detach cycles (each ends in a deliberate
    ``upstream.stop()`` — the library task ends gracefully, NOT cancelled)
    leave the ladder at zero, so the FIRST genuine failure retries after ~1s
    (attempt 1, not 4). A genuine give-up WITH demand still increments.
    """

    class GaveUpUpstream(FakeUpstream):
        async def start(self, receiver, ping_interval: int = 20, **kwargs) -> None:
            self.receiver = receiver
            self._task = asyncio.get_running_loop().create_task(self._run_streamer())
            asyncio.get_running_loop().create_task(self._give_up_when_active())

        async def _give_up_when_active(self) -> None:
            for _ in range(1000):
                if self.active or self._should_stop:
                    break
                await asyncio.sleep(0)
            if self.active and not self._should_stop:
                self._should_stop = True
                self._wake.set()

    monkeypatch.setattr(stream_module.schwabdev, "StreamAsync", GaveUpUpstream)
    hub._resync_backoff_base = 0.01

    async def scenario():
        # three healthy client-close cycles: subscribe -> detach -> idle stop
        for cycle in range(3):
            listener = hub.attach()
            await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
            up = await wait_active(GaveUpUpstream)
            await wire_commands(up, "LEVELONE_EQUITIES", 1)
            await hub.detach(listener)
            for _ in range(200):
                if up.stopped and hub._upstream is None:
                    break
                await asyncio.sleep(0)
            assert up.stopped
            await asyncio.sleep(0.01)  # let the supervisor's finally run
        assert hub._consecutive_failures == 0  # THE BUG: idle stops climbed the ladder

        # a genuine give-up WITH demand remaining increments the ladder and
        # the armed resync restarts onto a fresh instance
        listener = hub.attach()
        await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        up = await wait_active(GaveUpUpstream)
        await wire_commands(up, "LEVELONE_EQUITIES", 1)
        for _ in range(200):
            if up._should_stop and hub._upstream is None:
                break
            await asyncio.sleep(0)
        await asyncio.sleep(0.01)  # let the supervisor's finally arm the resync
        assert hub._consecutive_failures >= 1  # give-up counts
        for _ in range(200):  # bounded: the restart must fire without a new subscribe()
            if len(GaveUpUpstream.instances) >= 2:
                break
            await asyncio.sleep(0.01)
        assert len(GaveUpUpstream.instances) >= 2
        await hub.shutdown()

    asyncio.run(scenario())


# ---- endpoints --------------------------------------------------------------


@pytest.fixture()
def app(store, upstream):
    application = create_app(config=make_config(), store=store)
    application.state.clients = StubClients(client=object())
    return application


def test_sse_streams_filtered_frames_and_releases_on_disconnect(app, upstream):
    with TestClient(app) as client:
        with client.stream(
            "GET", "/api/v1/stream", params={"service": "LEVELONE_EQUITIES", "keys": "AAPL,MSFT", "fields": "0,1"}
        ) as resp:
            assert resp.status_code == 200
            assert resp.headers["content-type"].startswith("text/event-stream")
            assert resp.headers["x-accel-buffering"] == "no"
            body = resp.iter_lines()
            first = next(line for line in body if line.startswith("data: "))
            assert json.loads(first[6:])["subscribed"] == {
                "service": "LEVELONE_EQUITIES",
                "keys": ["AAPL", "MSFT"],
                "fields": ["0", "1"],
            }
            # LOGIN ack frame follows
            second = next(line for line in body if line.startswith("data: "))
            assert json.loads(second[6:])["status"]["command"] == "LOGIN"
            third = next(line for line in body if line.startswith("data: "))
            assert json.loads(third[6:])["status"]["command"] == "ADD"
            hub = app.state.stream_hub
            up = upstream.instances[-1]
            assert up.commands("LEVELONE_EQUITIES") == [("LEVELONE_EQUITIES", "ADD")]
            assert hub.status()["listeners"] == 1
    # connection closed -> listener detached -> upstream stopped (no other holders)
    assert app.state.stream_hub.status()["listeners"] == 0


def test_sse_validates_params(app):
    with TestClient(app) as client:
        r = client.get("/api/v1/stream", params={"service": "ADMIN", "keys": "X", "fields": "0"})
        assert r.status_code == 422 and "service must be one of" in r.json()["detail"]
        r = client.get("/api/v1/stream", params={"service": "LEVELONE_EQUITIES", "keys": "X", "fields": ""})
        assert r.status_code == 422
        r = client.get("/api/v1/stream", params={"service": "LEVELONE_EQUITIES", "keys": "", "fields": "0"})
        assert r.status_code == 422


def test_sse_without_tokens_returns_503_before_stream(store, upstream):
    """Missing Schwab tokens must be a clean 503 BEFORE any event-stream headers."""
    application = create_app(config=make_config(), store=store)
    application.state.clients = StubClients(client=None)
    with TestClient(application) as client:
        resp = client.get("/api/v1/stream", params={"service": "LEVELONE_EQUITIES", "keys": "AAPL", "fields": "0"})
    assert resp.status_code == 503
    assert "no Schwab tokens" in resp.json()["detail"]
    # nothing leaked: no upstream, no listener, no subscriptions
    assert upstream.instances == []
    hub = application.state.stream_hub
    assert hub.status() == {"connected": False, "state": "idle", "listeners": 0, "subscriptions": 0}


def test_websocket_sub_unsub_and_frames(app, upstream):
    with TestClient(app) as client:
        with client.websocket_connect("/api/v1/stream/ws") as ws:
            # nothing arrives until the first subscription starts the upstream
            ws.send_text(json.dumps({"action": "sub", "service": "LEVELONE_EQUITIES", "keys": "AAPL", "fields": "0,1"}))
            assert json.loads(ws.receive_text())["status"]["command"] == "LOGIN"
            assert json.loads(ws.receive_text())["status"]["command"] == "ADD"
            ws.send_text(json.dumps({"action": "sub", "service": "ACCT_ACTIVITY", "fields": "0,1,2,3"}))
            ws.send_text(json.dumps({"action": "sub", "service": "NOPE", "keys": "AAPL", "fields": "0"}))
            ws.send_text("not json")
            up = upstream.instances[-1]
            ws.receive_text()  # ADD ack for ACCT_ACTIVITY (status frame)
            assert "unsupported service" in json.loads(ws.receive_text())["error"]
            assert "error" in json.loads(ws.receive_text())  # invalid JSON
            assert sorted(up.commands()) == [("ACCT_ACTIVITY", "ADD"), ("LEVELONE_EQUITIES", "ADD")]
            assert hub_status(app)["subscriptions"] == 2

            ws.send_text(json.dumps({"action": "unsub", "service": "LEVELONE_EQUITIES", "keys": "AAPL"}))
            unsubs_frame = json.loads(ws.receive_text())
            assert unsubs_frame["status"]["command"] == "UNSUBS"
            assert unsubs_frame["status"]["content"] == {"code": 0, "msg": "UNSUBS command succeeded"}  # REAL shape
            assert ("LEVELONE_EQUITIES", "UNSUBS") in up.commands()
            assert hub_status(app)["subscriptions"] == 1
    assert hub_status(app)["listeners"] == 0


def test_websocket_data_frames_filtered_per_client(app, upstream):
    with TestClient(app) as client:
        with client.websocket_connect("/api/v1/stream/ws") as a, client.websocket_connect("/api/v1/stream/ws") as b:
            a.send_text(json.dumps({"action": "sub", "service": "LEVELONE_EQUITIES", "keys": "AAPL", "fields": "0"}))
            assert json.loads(a.receive_text())["status"]["command"] == "LOGIN"
            assert json.loads(a.receive_text())["status"]["command"] == "ADD"
            b.send_text(json.dumps({"action": "sub", "service": "LEVELONE_EQUITIES", "keys": "MSFT", "fields": "0"}))
            assert json.loads(b.receive_text())["status"]["command"] == "LOGIN"
            assert json.loads(b.receive_text())["status"]["command"] == "ADD"
            up = upstream.instances[-1]
            # drive the hub from the server side: schedule a push on the app's loop
            loop = app.state.stream_hub._loop
            fut = asyncio.run_coroutine_threadsafe(
                up.push(
                    {
                        "service": "LEVELONE_EQUITIES",
                        "command": "SubsEntry",
                        "content": [{"key": "AAPL", "1": 1}, {"key": "MSFT", "1": 2}],
                    }
                ),
                loop,
            )
            fut.result(5)

            def data_frame(ws) -> dict:
                while True:
                    message = json.loads(ws.receive_text())
                    if "status" not in message:
                        return message

            assert [c["key"] for c in data_frame(a)["content"]] == ["AAPL"]
            assert [c["key"] for c in data_frame(b)["content"]] == ["MSFT"]


def test_api_key_gate_applies_to_stream(store, upstream):
    application = create_app(config=make_config(api_key="sekrit"), store=store)
    application.state.clients = StubClients(client=object())
    with TestClient(application) as client:
        r = client.get("/api/v1/stream", params={"service": "LEVELONE_EQUITIES", "keys": "AAPL", "fields": "0"})
        assert r.status_code == 401
        # F6/R5: the WS denial is a WebSocket close frame with code 4401 after a
        # successful HTTP handshake (accept() then close), not an HTTP 403.
        with pytest.raises(WebSocketDisconnect) as exc_info:
            with client.websocket_connect("/api/v1/stream/ws") as ws:
                ws.receive_text()
        assert exc_info.value.code == 4401
        headers = {"X-API-Key": "sekrit"}
        with client.websocket_connect("/api/v1/stream/ws", headers=headers) as ws:
            ws.send_text(json.dumps({"action": "sub", "service": "LEVELONE_EQUITIES", "keys": "AAPL", "fields": "0"}))
            assert json.loads(ws.receive_text())["status"]["command"] == "LOGIN"
            assert json.loads(ws.receive_text())["status"]["command"] == "ADD"


def hub_status(app) -> dict:
    return app.state.stream_hub.status()


def test_status_reports_stream_state(app, upstream):
    with TestClient(app) as client:
        before = client.get("/api/v1/status").json()["stream"]
        assert before == {"connected": False, "state": "idle", "listeners": 0, "subscriptions": 0}
        with client.websocket_connect("/api/v1/stream/ws") as ws:
            ws.send_text(
                json.dumps({"action": "sub", "service": "LEVELONE_EQUITIES", "keys": "AAPL,MSFT", "fields": "0"})
            )
            ws.receive_text()
            after = client.get("/api/v1/status").json()["stream"]
            assert after["listeners"] == 1 and after["subscriptions"] == 2 and after["connected"] is True


def test_websocket_closed_with_4419_when_hub_closes_slow_consumer(app, upstream):
    """F7/R6: the pump reliably delivers the hub-side close as WS code 4419.

    The burst is driven server-side while a helper thread keeps draining the
    client; without concurrent draining the pump can block in a full-queue
    ``send_text`` and the exchange would deadlock (a test artifact, not hub
    behavior). The 4419 close must land right after the sentinel.
    """

    async def burst(n: int) -> None:
        up = upstream.instances[-1]
        for i in range(n):
            await up.push(
                {"service": "LEVELONE_EQUITIES", "command": "SubsEntry", "content": [{"key": "AAPL", "1": i}]}
            )

    received: list[str] = []
    closed_with: list[object] = []

    def drain(ws) -> None:
        try:
            while True:
                received.append(ws.receive_text())
        except WebSocketDisconnect as e:
            closed_with.append(e.code)
        except Exception as e:  # noqa: BLE001 - any other end-of-stream shape
            closed_with.append(getattr(e, "code", repr(e)))

    with TestClient(app) as client:
        with client.websocket_connect("/api/v1/stream/ws") as ws:
            ws.send_text(json.dumps({"action": "sub", "service": "LEVELONE_EQUITIES", "keys": "AAPL", "fields": "0"}))
            assert json.loads(ws.receive_text())["status"]["command"] == "LOGIN"
            assert json.loads(ws.receive_text())["status"]["command"] == "ADD"
            hub = app.state.stream_hub
            listener = hub._listeners[max(hub._listeners)]
            thread = threading.Thread(target=drain, args=(ws,), daemon=True)
            thread.start()
            # one frame more than LISTENER_QUEUE_SIZE: the 1001st overflows and closes
            fut = asyncio.run_coroutine_threadsafe(burst(stream_module.LISTENER_QUEUE_SIZE + 1), hub._loop)
            fut.result(30)
            assert listener.closed
            thread.join(timeout=10)
            assert closed_with and closed_with[0] == 4419, f"received={len(received)} frames closed={listener.closed}"
            assert any("status" not in json.loads(r) for r in received)  # data frames flowed first


def test_hub_goes_through_client_manager(store, upstream):
    """The hub builds the upstream via ClientManager.get(), so auth state gates streaming."""

    async def scenario():
        manager = ClientManager(make_config(), store)
        hub = StreamHub(lambda: manager)
        listener = hub.attach()
        with pytest.raises(NotAuthenticatedError):
            await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        assert hub.status()["subscriptions"] == 0
        await hub.detach(listener)

    asyncio.run(scenario())
    assert upstream.instances == []


# ---- round 2: real-library contract -----------------------------------------


def test_per_key_projection_across_keys_and_holders(hub, upstream):
    """U5: fields are recorded per (service, key) and projected per key.

    One listener holds AAPL with fields 0,1,2,3 and MSFT with only 0: MSFT
    frames must carry only field 0 even though the aggregate upstream frame
    carries the union. After the wide holder of MSFT leaves, the upstream ADD
    for THAT key narrows to the remaining holders' union (not another key's).
    """

    async def scenario():
        a, b = hub.attach(), hub.attach()
        await hub.subscribe(a, sub("LEVELONE_EQUITIES", "AAPL,MSFT", "0,1,2,3"))
        up = await wait_active(upstream)
        await hub.subscribe(b, sub("LEVELONE_EQUITIES", "MSFT", "0"))
        # per-key listener records (F5 root cause: one shared per-service set)
        assert a.hold_fields("LEVELONE_EQUITIES", "AAPL") == frozenset({"0", "1", "2", "3"})
        assert a.hold_fields("LEVELONE_EQUITIES", "MSFT") == frozenset({"0", "1", "2", "3"})
        assert b.hold_fields("LEVELONE_EQUITIES", "MSFT") == frozenset({"0"})
        await up.push(
            {
                "service": "LEVELONE_EQUITIES",
                "command": "SubsEntry",
                "content": [
                    {"key": "AAPL", "0": "AAPL", "1": 1.0, "2": 2.0, "3": 3.0},
                    {"key": "MSFT", "0": "MSFT", "1": 1.0, "2": 2.0, "3": 3.0},
                ],
            }
        )
        fa = await collect(a, 1, data_only=True)
        fb = await collect(b, 1, data_only=True)
        assert set(fa[0]["content"][0]) == {"key", "0", "1", "2", "3"}
        # THE projection bug: b must see only field 0 for MSFT, not a's fields
        assert set(fb[0]["content"][0]) == {"key", "0"}
        await hub.detach(a)  # widest MSFT holder leaves -> key must narrow to {0}
        narrowing = [r for r in up.sent if r["command"] == "ADD"][-1]
        assert narrowing["parameters"] == {"keys": "MSFT", "fields": "0"}
        assert hub._fields["LEVELONE_EQUITIES"]["MSFT"] == frozenset({"0"})
        # AAPL was freed by a's departure: UNSUBS for exactly that key
        unsubs = [r for r in up.sent if r["command"] == "UNSUBS"]
        assert len(unsubs) == 1 and unsubs[0]["parameters"] == {"keys": "AAPL"}
        await hub.shutdown()

    asyncio.run(scenario())


def test_resync_rearms_on_repeated_failures_then_recovers(hub, upstream, monkeypatch):
    """U4: a failing _ensure_upstream schedules another attempt (same ladder)."""

    class GaveUpUpstream(FakeUpstream):
        async def start(self, receiver, ping_interval: int = 20, **kwargs) -> None:
            self.receiver = receiver
            self._task = asyncio.get_running_loop().create_task(self._run_streamer())

    hub._resync_backoff_base = 0.01

    async def scenario():
        # tokens missing while demand exists -> every (re)start must raise
        monkeypatch.setattr(hub, "_clients_getter", lambda: StubClients(client=None), raising=False)
        listener = hub.attach()
        hub._refs[("LEVELONE_EQUITIES", "AAPL")] = {listener.id}  # demand without a run
        hub._loop = asyncio.get_running_loop()
        hub._schedule_resync()
        await asyncio.sleep(0.2)  # several failed attempts through the ladder
        assert hub._upstream is None  # still down...
        assert hub._resync_task is not None and not hub._resync_task.done()  # ...but re-armed
        # tokens restored -> the pending ladder recovers without any new subscribe()
        monkeypatch.setattr(hub, "_clients_getter", lambda: StubClients(client=object()), raising=False)
        await asyncio.sleep(0.15)
        assert hub._upstream is not None and hub._upstream.active
        assert hub.status()["state"] == "connected"
        await hub.shutdown()

    asyncio.run(scenario())


def test_backoff_respects_cap_after_jitter(hub, upstream, monkeypatch):
    """U6: the sampled delay never exceeds resync_backoff_max (worst case 120s)."""
    hub._resync_backoff_base = 1.0
    hub._resync_backoff_max = 0.05  # small cap for a fast test
    captured: list[float] = []

    async def fake_resync(self, delay: float = 0.0) -> None:
        captured.append(delay)

    monkeypatch.setattr(StreamHub, "_resync", fake_resync)

    async def scenario():
        hub._loop = asyncio.get_running_loop()
        for _ in range(50):  # deep into the ladder: doubling must stay capped
            hub._consecutive_failures += 1
            hub._schedule_resync()
            task, hub._resync_task = hub._resync_task, None
            await task
        assert captured and max(captured) <= hub._resync_backoff_max
        assert min(captured) > 0

    asyncio.run(scenario())


def test_shutdown_stops_live_upstream_and_no_task_leaks(hub, upstream):
    """U3: shutdown() stops the live instance; no streamer task outlives it."""

    async def scenario():
        listener = hub.attach()
        await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        up = await wait_active(upstream)
        await hub.shutdown()
        assert up.stopped and not up.active
        assert up.logouts  # LOGOUT was sent while the instance was still active
        assert hub._upstream is None and hub._task is None
        assert up._task is None or up._task.done()  # the library task finished
        # safe when never started
        await StreamHub(lambda: StubClients(client=object())).shutdown()

    asyncio.run(scenario())


def test_healthy_run_resets_backoff_ladder(hub, upstream, monkeypatch):
    """U1: RESYNC_HEALTHY_SECONDS resets the ladder; fresh runs start over."""

    class GaveUpUpstream(FakeUpstream):
        async def start(self, receiver, ping_interval: int = 20, **kwargs) -> None:
            self.receiver = receiver
            # give up immediately after spawning (library: task ends right away)

    monkeypatch.setattr(stream_module.schwabdev, "StreamAsync", GaveUpUpstream)
    hub._resync_backoff_base = 0.01

    async def scenario():
        listener = hub.attach()
        await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0"))
        await asyncio.sleep(0.08)
        assert hub._consecutive_failures >= 1  # the give-up counted
        await hub.shutdown()  # stop the whole cascade (cancel pending resyncs)
        assert hub._consecutive_failures >= 1
        # a run that exceeds the healthy window RESETS the ladder at its end
        # (no refs -> the supervisor ends without scheduling anything):
        hub._refs.clear()
        hub._loop = asyncio.get_running_loop()
        hub._upstream = GaveUpUpstream(object())
        hub._upstream_started_at = hub._loop.time() - (stream_module.RESYNC_HEALTHY_SECONDS + 1)
        hub._task = hub._loop.create_task(hub._run())
        await asyncio.sleep(0.05)
        assert hub._consecutive_failures == 0  # reset by the healthy check
        assert hub._resync_task is None  # no demand -> no restart scheduled
        await hub.shutdown()
        assert hub._shutdown_done

    asyncio.run(scenario())


# ---- real schwabdev.StreamAsync against an in-memory websocket server -------


class FakeWire:
    """In-memory stand-in for the ``websockets`` client connection object.

    The library does ``async with websockets.connect(url) as ws``: connect is
    called synchronously and the RESULT is used as an async context manager.
    """

    def __init__(self, server: "FakeStreamerServer", generation: int) -> None:
        self.server = server
        self.generation = generation  # which connection this wire represents (1st, 2nd, ...)
        self.frames: list[dict] = []  # payloads that reached THIS connection's wire
        self.inbox: asyncio.Queue[str | bytes] = asyncio.Queue()
        self.closed_code: int | None = None
        server._wires.append(self)

    async def __aenter__(self) -> "FakeWire":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def send(self, payload: str | bytes) -> None:
        payload_obj = json.loads(payload)
        self.frames.append(payload_obj)
        self.server.frames.append(payload_obj)
        # answer each LOGIN/ADD with the REAL wire shape (captured live): acks
        # under the top-level `response` array, `content` a dict, code 0 ==
        # success; frames arrive either direct ({command}) or batched
        # ({requests: [...]})
        requests = payload_obj.get("requests", [payload_obj])
        for request in requests:
            command = request.get("command")
            if command == "LOGIN":
                await self.server.reply(self.server.login_response())
            elif command in ("ADD", "SUBS"):
                await self.server.reply(
                    {
                        "response": [
                            {
                                "service": request["service"],
                                "command": command,
                                "requestid": str(request.get("requestid", 1)),
                                "content": {"code": 0, "msg": f"{command} command succeeded"},
                            }
                        ]
                    }
                )

    async def recv(self) -> str:
        # bound the wait: a reply the task never sends must fail the test, not hang it
        item = await asyncio.wait_for(self.inbox.get(), 20)
        if item is _WIRE_CLOSED:  # close() must wake a pending recv (real socket behavior)
            from websockets.exceptions import ConnectionClosedOK

            raise ConnectionClosedOK(rcvd=None, sent=None)
        if item is _WIRE_GRACEFUL:  # server sent a graceful close frame (code 1000)
            from websockets.exceptions import ConnectionClosedOK
            from websockets.frames import Close

            raise ConnectionClosedOK(rcvd=Close(1000, "server closing"), sent=None)
        return item.decode() if isinstance(item, bytes) else item

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closed_code = code
        self.inbox.put_nowait(_WIRE_CLOSED)

    async def server_close_graceful(self) -> None:
        """Server closes the connection gracefully: a 1000 close frame, then the socket is dead.

        Mirrors the real streamer: the peer sends a Close(1000) frame which the
        library sees as ``ConnectionClosedOK(rcvd=Close(1000))`` from the NEXT
        ``recv()``; from then on the connection is unusable (sends raise).
        """
        from websockets.exceptions import ConnectionClosedOK

        self.closed_code = 1000
        await self.inbox.put(_WIRE_GRACEFUL)

        async def refuse(_payload: str | bytes) -> None:
            raise ConnectionClosedOK(rcvd=None, sent=None)

        self.send = refuse  # type: ignore[method-assign]


class FakeStreamerServer:
    """Answers LOGIN, records every request frame, replays data on demand."""

    def __init__(self) -> None:
        self.frames: list[dict] = []  # every payload that reached the wire
        self.wire: FakeWire | None = None
        self.connections = 0  # how many times the library (re)connected
        self._reply_queue: asyncio.Queue[str] = asyncio.Queue()
        self._wires: list[FakeWire] = []  # one entry per connect() call

    @property
    def wire_requests(self) -> list[dict]:
        """Flattened request dicts (batched ``{"requests": [...]}`` included)."""
        return [req for f in self.frames for req in (f.get("requests", [f]))]

    def wire_requests_on(self, generation: int) -> list[dict]:
        """Flattened requests that reached the wire of ONE connection (1-based)."""
        return [
            req
            for wire in self._wires
            if wire.generation == generation
            for payload in wire.frames
            for req in (payload.get("requests", [payload]))
        ]

    def connect(self, url: str, **kwargs) -> FakeWire:
        self.connections += 1
        self.wire = FakeWire(self, self.connections)
        return self.wire

    def login_response(self) -> dict:
        # REAL shape (captured live): top-level `response` array, dict content
        return {
            "response": [
                {
                    "service": "ADMIN",
                    "command": "LOGIN",
                    "requestid": "1",
                    "content": {"code": 0, "msg": "api.er.login.success"},
                }
            ]
        }

    async def reply(self, response: dict) -> None:
        await self._reply_queue.put(json.dumps(response))

    async def run(self) -> None:
        """Deliver queued replies to the wire (the server's send loop)."""
        while True:
            item = await self._reply_queue.get()
            assert self.wire is not None
            await self.wire.inbox.put(item)


#: sentinel pushed into the inbox on close() so a pending recv() wakes up
_WIRE_CLOSED = object()
#: sentinel for a graceful 1000 close frame delivered by the server
_WIRE_GRACEFUL = object()


def test_real_streamasync_lifecycle(monkeypatch):
    """U2 + U3 against the REAL schwabdev 4.0.0 StreamAsync.

    Only ``websockets.connect`` is patched. Proves: start() spawns + returns;
    the library task sends LOGIN and then the hub's ADD reaches the wire;
    data frames are dispatched to the listener; shutdown() LOGOUTs on the wire
    and leaves no library task running.
    """
    import schwabdev

    server = FakeStreamerServer()

    def fake_connect(url, *args, **kwargs):  # plain callable: the lib uses the result as async CM
        return server.connect(url, *args, **kwargs)

    class StubClient:
        def __init__(self) -> None:
            self.tokens = type("T", (), {"access_token": "fake-token"})()
            self.logger = __import__("logging").getLogger("fake")

        def _get_streamer_info(self) -> dict:
            return {
                "streamerSocketUrl": "ws://fake",
                "schwabClientChannel": "channel",
                "schwabClientFunctionId": "fnid",
                "schwabClientCustomerId": "cust",
                "schwabClientCorrelId": "corr",
            }

    async def scenario():
        hub = StreamHub(lambda: StubClients(client=StubClient()))
        listener = hub.attach()
        # patch at the module the library actually uses
        monkeypatch.setattr(schwabdev.stream.websockets, "connect", fake_connect)
        # start() must return WITHOUT a live login (spawns the task only)
        await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL", "0,1"))
        await asyncio.sleep(0)  # let the supervisor run: it calls start() now
        real = hub._upstream  # the hub's own StreamAsync instance
        assert isinstance(real, schwabdev.StreamAsync)
        assert stream_module._library_task(real) is not None
        # the server's send loop must run from the start: it delivers the LOGIN
        # response that flips the library to active (then the ADD replay fires)
        server_task = asyncio.get_running_loop().create_task(server.run())
        # wait for login + ADD on the wire (bounded; no sleeps-based flakiness)
        for _ in range(200):
            if any(r.get("command") == "ADD" for r in server.wire_requests):
                break
            await asyncio.sleep(0.01)
        # the library task IS the lifecycle: spawned by start(), still running
        lib_task = stream_module._library_task(real)
        assert lib_task is not None and not lib_task.done()
        commands = [r.get("command") for r in server.wire_requests]
        assert "LOGIN" in commands and "ADD" in commands
        add = next(r for r in server.wire_requests if r.get("command") == "ADD")
        assert add["parameters"]["keys"] == "AAPL" and add["parameters"]["fields"] == "0,1"
        assert real.active and hub.status()["connected"]
        # server pushes a data frame in the REAL shape (data key only) plus a
        # notify heartbeat; the heartbeat must be ignored, the data dispatched
        await server.reply(
            {
                "notify": [{"heartbeat": "..."}],
                "data": [
                    {
                        "service": "LEVELONE_EQUITIES",
                        "command": "SubsEntry",
                        "content": [{"key": "AAPL", "1": 123.4}],
                    }
                ],
            }
        )
        frame = await collect(listener, 1, data_only=True)  # data frame dispatched
        assert frame[0]["content"][0]["key"] == "AAPL" and frame[0]["content"][0]["1"] == 123.4
        assert listener.queue.empty()  # the notify heartbeat produced no listener frame
        server_task.cancel()
        # shutdown: LOGOUT reaches the wire; no library task survives
        await hub.shutdown()
        assert any(r.get("command") == "LOGOUT" for r in server.wire_requests)
        assert lib_task.done()  # finished, not pending, not destroyed-pending

    asyncio.run(scenario())


def test_real_streamasync_restart_replays_subscriptions(monkeypatch):
    """R1/F1 (HIGH): a RESTART on a fresh StreamAsync must replay the aggregate table.

    Drives the REAL schwabdev 4.0.0 StreamAsync against the in-memory fake
    server: first connection logs in and the hub ADD lands on the wire; the
    server then closes the connection GRACEFULLY (close code 1000) — the
    library's give-up path that ENDS its task. The hub must restart on a FRESH
    instance, and because that instance's recorded table is empty, the hub
    must replay ``_fields`` onto it (pre-login; the library's own login replay
    then carries the ADD to the wire). Without the fix: second connection has
    LOGIN but ZERO ADD frames — state 'connected', no data on the wire.
    """
    import schwabdev

    server = FakeStreamerServer()

    def fake_connect(url, *args, **kwargs):
        return server.connect(url, *args, **kwargs)

    class StubClient:
        def __init__(self) -> None:
            self.tokens = type("T", (), {"access_token": "fake-token"})()
            self.logger = __import__("logging").getLogger("fake")

        def _get_streamer_info(self) -> dict:
            return {
                "streamerSocketUrl": "ws://fake",
                "schwabClientChannel": "channel",
                "schwabClientFunctionId": "fnid",
                "schwabClientCustomerId": "cust",
                "schwabClientCorrelId": "corr",
            }

    async def scenario():
        hub = StreamHub(lambda: StubClients(client=StubClient()))
        listener = hub.attach()
        monkeypatch.setattr(schwabdev.stream.websockets, "connect", fake_connect)
        server_task = asyncio.get_running_loop().create_task(server.run())

        async def wait_adds_on(generation: int, minimum: int) -> None:
            for _ in range(200):
                adds = [r for r in server.wire_requests_on(generation) if r.get("command") == "ADD"]
                if len(adds) >= minimum:
                    return
                await asyncio.sleep(0.01)
            adds = [r.get("command") for r in server.wire_requests_on(generation)]
            pytest.fail(f"connection {generation}: expected >= {minimum} ADD frames, wire saw {adds}")

        await hub.subscribe(listener, sub("LEVELONE_EQUITIES", "AAPL,MSFT", "0,1"))
        await asyncio.sleep(0)  # the supervisor spawns the first StreamAsync now
        await wait_adds_on(1, 1)  # first connect: the hub ADD reached the wire
        first = hub._upstream
        assert isinstance(first, schwabdev.StreamAsync) and first.active

        # the "server" closes gracefully (code 1000): the library's give-up path
        await server.wire.server_close_graceful()
        first_task = stream_module._library_task(first)
        for _ in range(200):
            if first_task.done() and hub._upstream is None:
                break
            await asyncio.sleep(0.01)
        assert first_task.done()  # the library task ENDED on the graceful close

        # the hub restarts (backoff base 1s): give it room, then demand the replay
        hub._resync_backoff_base = 0.01
        for _ in range(200):
            if hub._upstream is not None and hub._upstream is not first:
                break
            await asyncio.sleep(0.01)
        restarted = hub._upstream
        assert restarted is not None and restarted is not first
        assert isinstance(restarted, schwabdev.StreamAsync)
        await wait_adds_on(2, 1)  # THE FIX: aggregate ADD must reach the fresh wire
        for _ in range(200):
            if restarted.active and hub.status()["state"] == "connected":
                break
            await asyncio.sleep(0.01)
        assert restarted.active and hub.status()["state"] == "connected"
        commands = [r.get("command") for r in server.wire_requests_on(2)]
        assert commands.count("ADD") == 1  # one batched replay ADD for both keys
        replay = next(r for r in server.wire_requests_on(2) if r.get("command") == "ADD")
        assert replay["parameters"] == {"keys": "AAPL,MSFT", "fields": "0,1"}

        # end to end: a data frame on the restarted connection reaches the listener
        await server.reply(
            {
                "notify": [{"heartbeat": "..."}],
                "data": [
                    {"service": "LEVELONE_EQUITIES", "command": "SubsEntry", "content": [{"key": "AAPL", "1": 99.5}]}
                ],
            }
        )
        frame = await collect(listener, 1, data_only=True)
        assert frame[0]["content"][0]["key"] == "AAPL" and frame[0]["content"][0]["1"] == 99.5

        # clean shutdown of the restarted instance: LOGOUT on the new wire, no leaking task
        await hub.shutdown()
        restarted_task = stream_module._library_task(restarted)
        assert restarted_task is None or restarted_task.done()
        assert any(r.get("command") == "LOGOUT" for r in server.wire_requests_on(2))
        server_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server_task

    asyncio.run(scenario())
