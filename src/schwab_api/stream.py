"""Real-time stream hub: one upstream Schwab WebSocket, many downstream listeners.

Architecture::

    schwabdev StreamAsync ──receiver──▶ StreamHub ──dispatch──▶ Listener (SSE)
                                                       └───────▶ Listener (WS)

The hub is the single owner of the upstream connection and the subscription
table. Downstream transports (``stream_api.py``) only register listeners; the hub
aggregates every listener's ``(service, key)`` subscriptions with reference
counting, translates the aggregate into upstream ADD/UNSUBS requests, and fans
each upstream message out only to listeners subscribed to that ``(service,
key)``, projected to the fields that listener asked for.

Rules:
- Upstream lifecycle follows demand: the first subscription starts the upstream
  and the last release tears it down, so an idle service holds no Schwab
  streamer session. The hub follows the real schwabdev 4.0.0 contract:
  ``start()`` only *spawns* the library's streamer task and returns
  immediately; the hub then waits on that task (``StreamAsync._task``, wrapped
  in :func:`_library_task`) to observe give-up vs crash. Requests recorded
  before login are replayed by the library itself on the SAME instance, while
  a restart on a FRESH instance re-sends the aggregate table (nothing recorded
  on an abandoned instance is trusted).
- Access tokens rotate every ~24min (keepalive). LOGIN reads
  ``client.tokens.access_token`` on every (re)connect, so a rotated token is
  picked up automatically; a running session is unaffected by rotation.
- A listener that falls too far behind (queue overflow) is closed rather than
  allowed to stall dispatch for everyone else.
- Field sets are aggregated per ``(service, key)`` as the union of all holders'
  requests, and each listener records its fields per key (not per service), so
  projections and narrowing never leak fields across keys. On release the
  union of the remaining holders is recomputed and, if it shrank, ADD is
  re-sent with the narrowed set. schwabdev 4.0.0 note: an ADD *unions* fields
  per key when the library records it, so the narrowing only takes effect
  because the re-sent ADD reaches the live streamer, where an ADD replaces the
  key's field list; downstream frames are additionally projected per key.
- If the upstream stops while subscriptions remain, the hub restarts it with
  exponential backoff + jitter (1s doubling to a 120s cap, reset after a run
  stayed up for ``RESYNC_HEALTHY_SECONDS``) and replays the aggregate table
  onto the fresh streamer. A resync never revives the upstream after shutdown.
  schwabdev 4.0.0 reality (verified): its task ENDS only on the two give-up
  paths — a graceful server close (close code 1000) or a streamer-info fetch
  failure — or on an unexpected exception (crash); abnormal websocket closures
  (incl. ``ConnectionClosedError`` / 1006 TCP drops) are healed INSIDE the
  library, which reconnects on the SAME instance after ~2s while keeping its
  recorded table, so those never surface to the hub.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import random
from collections.abc import Callable
from dataclasses import dataclass

import schwabdev

logger = logging.getLogger(__name__)

#: Services a downstream client may subscribe to (upper-case Schwab names).
#: ``ADMIN`` is reserved for the hub (LOGIN/LOGOUT); everything else maps 1:1.
ALLOWED_SERVICES: frozenset[str] = frozenset(
    {
        "LEVELONE_EQUITIES",
        "LEVELONE_OPTIONS",
        "LEVELONE_FUTURES",
        "LEVELONE_FUTURES_OPTIONS",
        "LEVELONE_FOREX",
        "NYSE_BOOK",
        "NASDAQ_BOOK",
        "OPTIONS_BOOK",
        "CHART_EQUITY",
        "CHART_FUTURES",
        "SCREENER_EQUITY",
        "SCREENER_OPTIONS",
        "ACCT_ACTIVITY",
        "TIMESCALE_EQUITY",
    }
)

#: Services whose key is a fixed label rather than a symbol; the subscription
#: is identified by the service alone.
SINGLE_KEY_SERVICES: frozenset[str] = frozenset({"ACCT_ACTIVITY"})

#: Commands whose frames are subscription acknowledgements (no market data).
ACK_COMMANDS: frozenset[str] = frozenset({"SUBS", "ADD", "VIEW", "UNSUBS", "LOGIN", "LOGOUT"})

#: Per-listener caps: bound what one downstream connection can ask for so a
#: buggy client cannot exhaust the Schwab streamer's subscription quota.
MAX_KEYS_PER_LISTENER = 200

#: Buffered outbound messages per listener before the hub drops it (a slow
#: consumer must not stall upstream dispatch for everyone else).
LISTENER_QUEUE_SIZE = 1000

#: Resync backoff ladder: first retry after ~1s, doubling per consecutive
#: failure up to the cap, with 50-100% jitter. Reset once a run has stayed up
#: for ``RESYNC_HEALTHY_SECONDS``. 90s is kept deliberately: it spans one full
#: library self-reconnect cycle (schwabdev heals abnormal closes by sleeping
#: ~2s, reconnecting, re-logging-in and replaying its table on the SAME
#: instance), so a run that survived that long was demonstrably fed by a
#: working login — its end is treated as transient and the ladder restarts at
#: ~1s instead of staying near the cap. A dead token or Schwab outage must not
#: hammer the streamer-info endpoint. The ladder doubles per consecutive
#: failure (1s, 2s, 4s...) and each sample is uniform between half the step
#: and the step, capped at MAX after jitter: 120s stays the worst case.
RESYNC_BACKOFF_BASE_SECONDS = 1.0
RESYNC_BACKOFF_MAX_SECONDS = 120.0
RESYNC_HEALTHY_SECONDS = 90.0

#: The upstream lifecycle in this module is written against this exact
#: schwabdev generation (verified against the installed 4.0.0 sources):
#: ``start()`` spawns ``StreamAsync._task`` and returns immediately; ``active``
#: turns True only after LOGIN; ``send()`` records before sending; ``stop()``
#: LOGOUTs while the token is valid and joins the task. Re-audit when bumping.
_SCHWABDEV_LIFECYCLE_VERSION = "4.0.0"


def _library_task(upstream: schwabdev.StreamAsync) -> asyncio.Task | None:
    """Return the streamer task schwabdev spawned in ``start()`` (or None).

    Depends on the private ``StreamAsync._task`` attribute, pinned to schwabdev
    ``_SCHWABDEV_LIFECYCLE_VERSION``: in 4.0.0 that task IS the upstream
    lifecycle (connect, LOGIN, subscription replay, the library's own reconnect
    loop), so awaiting it is how the hub observes "gave up" vs "crashed".
    Wrap every access here so a library upgrade has a single point of change.
    """
    task = getattr(upstream, "_task", None)
    return task if isinstance(task, asyncio.Task) else None


class StreamError(ValueError):
    """Invalid subscription request from a downstream client."""


@dataclass(frozen=True)
class Subscription:
    """One downstream subscription: a set of keys with their field set under one service."""

    service: str
    keys: frozenset[str]
    fields: frozenset[str]


def _field_sort(field: str) -> tuple[int, int, str]:
    """Numeric field ids sort numerically (0,1,2,10) and stay stable for names."""
    return (0, int(field), "") if field.isdigit() else (1, 0, field)


def _csv(parts: set[str] | frozenset[str]) -> str:
    return ",".join(sorted(parts, key=_field_sort))


def normalize_fields(fields) -> frozenset[str]:
    """Parse a comma-separated (or list) field spec into a normalized frozenset."""
    if fields is None:
        return frozenset()
    parts = fields.split(",") if isinstance(fields, str) else [str(f) for f in fields]
    return frozenset(p.strip() for p in parts if p.strip())


def normalize_keys(keys) -> frozenset[str]:
    """Parse a comma-separated (or list) key spec into an upper-cased frozenset."""
    if keys is None:
        raise StreamError("keys must not be empty")
    parts = keys.split(",") if isinstance(keys, str) else [str(k) for k in keys]
    normalized = frozenset(p.strip().upper() for p in parts if p.strip())
    if not normalized:
        raise StreamError("keys must not be empty")
    return normalized


def parse_request(payload: object) -> tuple[str, Subscription | None]:
    """Parse a downstream ``{"action": "sub"|"unsub", ...}`` message.

    Returns ``(action, subscription)``. For ``unsub`` the subscription has empty
    fields (they are irrelevant when releasing).
    """
    if not isinstance(payload, dict):
        raise StreamError("message must be a JSON object")
    action = str(payload.get("action", "")).lower()
    if action not in ("sub", "unsub"):
        raise StreamError("action must be 'sub' or 'unsub'")
    service = str(payload.get("service", "")).upper()
    if service not in ALLOWED_SERVICES:
        raise StreamError(f"unsupported service {service!r}; allowed: {sorted(ALLOWED_SERVICES)}")
    if service in SINGLE_KEY_SERVICES:
        keys = frozenset({service})
    else:
        keys = normalize_keys(payload.get("keys"))
    if action == "unsub":
        return action, Subscription(service, keys, frozenset())
    fields = normalize_fields(payload.get("fields"))
    if not fields:
        raise StreamError("fields must not be empty")
    return action, Subscription(service, keys, fields)


class Listener:
    """A downstream consumer (SSE or WebSocket) and what it is subscribed to."""

    def __init__(self, listener_id: int, close: Callable[[], None] | None = None) -> None:
        self.id = listener_id
        self._close_cb = close
        self.queue: asyncio.Queue[dict | None] = asyncio.Queue(maxsize=LISTENER_QUEUE_SIZE)
        #: service -> key -> fields this listener requested for that key.
        #: Per KEY, not per service: the streamer's field list is per key, so a
        #: single per-service field set would leak fields across keys.
        self.subscriptions: dict[str, dict[str, frozenset[str]]] = {}
        self.closed = False

    def holds(self, service: str, key: str) -> bool:
        return key in self.subscriptions.get(service, {})

    def hold_fields(self, service: str, key: str) -> frozenset[str]:
        """Fields this listener requested for one key (empty when not held)."""
        return self.subscriptions.get(service, {}).get(key, frozenset())

    def key_count(self) -> int:
        return sum(len(keys) for keys in self.subscriptions.values())

    def offer(self, message: dict) -> bool:
        """Enqueue for delivery; on overflow the listener is closed (slow consumer)."""
        if self.closed:
            return False
        try:
            self.queue.put_nowait(message)
            return True
        except asyncio.QueueFull:
            logger.warning(
                "stream listener %s queue overflow (%d); dropping slow consumer", self.id, LISTENER_QUEUE_SIZE
            )
            self.close(reason="slow consumer: outbound queue overflow")
            return False

    def close(self, reason: str | None = None) -> None:
        """Mark closed and wake the transport with a sentinel so it exits promptly.

        The exit sentinel is guaranteed to be enqueued: if the queue is full,
        the oldest frame is dropped to make room (everything behind the
        sentinel is discarded anyway once ``closed`` is set). Transports treat
        ``listener.closed`` as the authoritative exit signal.
        """
        if self.closed:
            return
        self.closed = True
        try:
            self.queue.put_nowait(None)
        except asyncio.QueueFull:
            self.queue.get_nowait()  # make room; the frame is dead anyway
            with contextlib.suppress(asyncio.QueueFull):
                self.queue.put_nowait(None)
        if self._close_cb is not None:
            try:
                self._close_cb()
            except Exception as e:  # noqa: BLE001 - close callbacks must never break the hub
                logger.warning("stream listener %s close callback failed: %s", self.id, e)
        if reason:
            logger.info("stream listener %s closed: %s", self.id, reason)

    def __repr__(self) -> str:  # pragma: no cover - debug helper
        return (
            f"Listener(#{self.id}, subs={{{', '.join(f'{s}:{len(v)} keys' for s, v in self.subscriptions.items())}}})"
        )


class StreamHub:
    """Owns the upstream ``schwabdev.StreamAsync`` and fans messages out.

    All methods except ``attach``/``status``/``shutdown`` must be called on the
    running event loop (they are coroutines or loop-affine helpers).
    """

    def __init__(
        self,
        clients_getter: Callable[[], object],
        *,
        resync_backoff_base: float = RESYNC_BACKOFF_BASE_SECONDS,
        resync_backoff_max: float = RESYNC_BACKOFF_MAX_SECONDS,
    ) -> None:
        """``clients_getter`` is resolved lazily on every upstream start so the
        hub always sees the app's current ``ClientManager`` (tests swap it; a
        re-authorization resets it). The resync backoff bounds are injectable so
        tests can exercise the restart ladder without real-second waits."""
        self._clients_getter = clients_getter
        self._upstream: schwabdev.StreamAsync | None = None
        self._listeners: dict[int, Listener] = {}
        self._ids = itertools.count(1)
        #: (service, key) -> listener ids holding it
        self._refs: dict[tuple[str, str], set[int]] = {}
        #: service -> key -> union of fields requested by all holders
        self._fields: dict[str, dict[str, frozenset[str]]] = {}
        self._task: asyncio.Task | None = None
        #: task replaying ``_fields`` onto a freshly spawned upstream instance
        self._replay_task: asyncio.Task | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        #: pending resync task (kept so shutdown() can cancel it)
        self._resync_task: asyncio.Task | None = None
        #: consecutive upstream runs that ended too fast to count as healthy
        self._consecutive_failures = 0
        #: ``loop.time()`` at which the current upstream run was started
        self._upstream_started_at: float | None = None
        #: generation-scoped stop marker: the upstream instance currently being
        #: torn down by ``_stop_upstream``. Its supervisor must treat its own
        #: end as deliberate (no failure increment, no resync); cleared once
        #: ``stop()`` completes so later give-ups count again (D2/D3).
        self._stopping_upstream: schwabdev.StreamAsync | None = None
        #: set by shutdown(); nothing may revive the upstream afterwards
        self._shutdown_done = False
        self._resync_backoff_base = resync_backoff_base
        self._resync_backoff_max = resync_backoff_max

    # ------------------------------------------------------------------ status
    @staticmethod
    def idle_status() -> dict:
        """Snapshot used where no hub exists (auth UI paths that build status directly)."""
        return {"connected": False, "state": "idle", "listeners": 0, "subscriptions": 0}

    def status(self) -> dict:
        """Operational snapshot for ``GET /api/v1/status``.

        ``state`` makes the flapping between "subscribed but not streaming yet"
        explicit: ``idle`` (no upstream session), ``connecting`` (session
        starting / (re)login in progress), ``connected`` (streamer active) or
        ``backoff`` (waiting to retry after the upstream stopped while
        subscriptions remain). ``connected`` is kept for compatibility.
        """
        state = self._state()
        return {
            "connected": state == "connected",
            "state": state,
            "listeners": len(self._listeners),
            "subscriptions": sum(len(keys) for keys in self._fields.values()),
        }

    def _state(self) -> str:
        if self._resync_task is not None and not self._resync_task.done():
            return "backoff"
        if self._upstream_running():
            return "connected" if (self._upstream is not None and self._upstream.active) else "connecting"
        return "idle"

    # ------------------------------------------------------------- listener api
    def attach(self, close: Callable[[], None] | None = None) -> Listener:
        """Register a downstream consumer; the caller must later call ``detach``."""
        listener = Listener(next(self._ids), close)
        self._listeners[listener.id] = listener
        return listener

    async def detach(self, listener: Listener) -> None:
        """Release everything a listener holds; tears the upstream down when idle."""
        self._listeners.pop(listener.id, None)
        if listener.subscriptions:
            await self._release(listener, {s: frozenset(keys) for s, keys in listener.subscriptions.items()})
        listener.subscriptions.clear()
        listener.close()

    async def subscribe(self, listener: Listener, sub: Subscription) -> None:
        """Add a subscription for a listener, starting the upstream if needed.

        Either fully applied or not at all: ``_acquire`` records the listener's
        subscription only on success, so a mid-flight failure (upstream send
        error, listener closed while the ADD awaits) leaves both the hub tables
        and the listener record exactly as before the call.
        """
        if listener.closed or listener.id not in self._listeners:
            raise StreamError("listener is closed")
        if not sub.fields:
            raise StreamError("fields must not be empty")
        held = listener.subscriptions.get(sub.service, {})
        if listener.key_count() + len(sub.keys - held.keys()) > MAX_KEYS_PER_LISTENER:
            raise StreamError(f"too many keys (limit {MAX_KEYS_PER_LISTENER} per connection)")
        wider = all(key in held and sub.fields <= held[key] for key in sub.keys)
        if wider:
            return  # nothing new
        try:
            await self._acquire(listener, sub)
        except BaseException:
            # nothing was committed; don't leave an idle upstream behind if this
            # was the only demand (A1). Under cancellation the stop is skipped —
            # the caller's detach path tears the upstream down instead.
            if not self._refs and self._upstream_running():
                await self._stop_upstream()
            raise
        listener.subscriptions.setdefault(sub.service, {})
        for key in sub.keys:
            per_key = listener.subscriptions[sub.service]
            per_key[key] = (per_key[key] | sub.fields) if key in per_key else sub.fields

    async def unsubscribe(self, listener: Listener, service: str, keys: frozenset[str]) -> None:
        """Remove keys for a listener; upstream UNSUBS when the last holder leaves."""
        held = listener.subscriptions.get(service)
        if held is None:
            return
        drop = held.keys() & keys
        if drop:
            await self._release(listener, {service: drop})
            remaining = held.keys() - drop
            if remaining:
                listener.subscriptions[service] = {key: held[key] for key in remaining}
            else:
                del listener.subscriptions[service]

    async def shutdown(self) -> None:
        """Tear down the upstream and every listener (app shutdown).

        The hub is marked shut down *first* and ``_stop_upstream`` cancels any
        pending resync, so nothing can revive the upstream afterwards.
        """
        self._shutdown_done = True
        for listener in list(self._listeners.values()):
            listener.close(reason="service shutting down")
        self._listeners.clear()
        self._refs.clear()
        self._fields.clear()
        await self._stop_upstream()

    # ------------------------------------------------------------ refcounting
    def _held_keys(self, listener: Listener, service: str) -> frozenset[str]:
        return frozenset(listener.subscriptions.get(service, {}))

    async def _acquire(self, listener: Listener, sub: Subscription) -> None:
        """Take references on ``(service, key)`` and send upstream ADD for what changed.

        The upstream is started *before* any reference is recorded so that an
        auth failure (``ClientManager.get`` raising) leaves the tables untouched.
        References are only committed after every upstream ADD succeeded; if the
        send fails or the listener closes mid-flight (``send`` awaits, so other
        tasks can interleave), the mutation is rolled back so no phantom
        references outlive the call. Callers must not have recorded the
        subscription on ``listener`` yet (that happens after this returns).
        """
        if not self._upstream_running():
            self._ensure_upstream()
        added: list[tuple[str, str, frozenset[str], frozenset[str], bool]] = []
        try:
            for key in sub.keys:
                slot = self._fields.setdefault(sub.service, {})
                holders = self._refs.setdefault((sub.service, key), set())
                before = slot.get(key, frozenset())
                # ``had_ref``: the listener already held this key (widening an
                # existing subscription) — its ref must survive a rollback.
                had_ref = listener.id in holders
                after = sub.fields if not holders else before | sub.fields
                added.append((sub.service, key, before, after, had_ref))
                if not holders:
                    slot[key] = sub.fields
                elif after != before:
                    slot[key] = after
                holders.add(listener.id)
            by_fields: dict[frozenset[str], set[str]] = {}
            for _service, key, before, after, _had_ref in added:
                # On the LIVE streamer an ADD (re)sets the field list for the
                # given keys (the library's own record only unions), so one
                # request covers brand-new keys and widened field sets.
                if after != before or not before:
                    by_fields.setdefault(after, set()).add(key)
            for fields, keys in by_fields.items():
                await self._send_or_raise(self._request("ADD", sub.service, keys, fields))
        except BaseException:
            self._rollback(listener, added)
            raise
        if listener.closed or listener.id not in self._listeners:
            # The listener was closed while we awaited the ADD sends (schwabdev's
            # send awaits the socket, so a slow-consumer close or disconnect can
            # interleave). detach() ran before the subscription was recorded, so
            # it released nothing; undo what this call did instead of leaking.
            self._rollback(listener, added)
            raise StreamError("listener closed during subscribe")

    def _rollback(self, listener: Listener, added: list[tuple[str, str, frozenset[str], frozenset[str], bool]]) -> None:
        """Undo the reference/field mutations of a failed ``_acquire``.

        No upstream requests are sent from here: the failed call must leave a
        clean local table (a resync replays the aggregate table anyway when the
        upstream restarts). Pre-existing refs of OTHER keys the listener already
        held are left alone; only what this call added is undone.
        """
        for service, key, before, after, had_ref in reversed(added):
            if not had_ref:
                holders = self._refs.get((service, key))
                if holders is not None:
                    holders.discard(listener.id)
                    if not holders:
                        del self._refs[(service, key)]
            if after != before:
                if before:
                    self._fields.setdefault(service, {})[key] = before
                else:
                    self._fields.get(service, {}).pop(key, None)
        if added and not self._fields.get(added[0][0]):
            del self._fields[added[0][0]]  # don't leave an empty service slot behind

    async def _release(self, listener: Listener, drops: dict[str, frozenset[str]]) -> None:
        """Drop references; UNSUBS keys whose last holder left, re-ADD narrowed fields.

        When the last holder of a key leaves, the key is freed (upstream UNSUBS).
        Otherwise the per-key union of the remaining holders' recorded fields
        is recomputed and, if it shrank, ADD is re-sent with the narrowed set:
        schwabdev 4.0.0 UNIONS fields into its record on ADD, but on the live
        streamer an ADD sets the key's field list — the narrowing works only
        because the re-sent ADD reaches the wire (which is why _send must run
        while the instance is live).
        """
        freed: dict[str, list[str]] = {}
        narrowed: dict[str, list[str]] = {}
        for service, keys in drops.items():
            for key in keys:
                holders = self._refs.get((service, key))
                if holders is None:
                    continue
                holders.discard(listener.id)
                if not holders:
                    del self._refs[(service, key)]
                    self._fields.get(service, {}).pop(key, None)
                    freed.setdefault(service, []).append(key)
                else:
                    # recompute the per-key union from remaining holders' records
                    union: set[str] = set()
                    for holder_id in holders:
                        held = self._listeners.get(holder_id)
                        held_fields = held.hold_fields(service, key) if held is not None else frozenset()
                        union |= held_fields
                    if union and union != self._fields.get(service, {}).get(key):
                        self._fields.setdefault(service, {})[key] = frozenset(union)
                        narrowed.setdefault(service, []).append(key)
        if not self._refs:
            await self._stop_upstream()
            return
        if self._upstream_running():
            for service, keys in freed.items():
                await self._send(self._request("UNSUBS", service, set(keys), frozenset()))
            for service, keys in narrowed.items():
                # different keys may narrow to different unions: group by field set
                grouped: dict[frozenset[str], set[str]] = {}
                for key in keys:
                    grouped.setdefault(self._fields[service][key], set()).add(key)
                for fields, keyset in grouped.items():
                    await self._send(self._request("ADD", service, keyset, fields))

    # ------------------------------------------------------------ upstream side
    def _upstream_running(self) -> bool:
        """True when a library task exists, has not finished, and is not being torn down.

        A generation marked in ``_stopping_upstream`` counts as NOT running so
        new demand during its (slow, real-world ~seconds) ``stop()`` await
        spawns a fresh generation instead of sending ADDs to the doomed
        instance where they would only be recorded and then wiped by
        ``stop(clear_subscriptions=True)`` (D2). The stopping marker is
        cleared when ``_stop_upstream`` finishes; the supervisor's ``finally``
        uses it separately to skip the failure/resync path for a deliberate
        stop.
        """
        if self._upstream is None or self._task is None or self._task.done():
            return False
        return self._upstream is not self._stopping_upstream

    def _ensure_upstream(self) -> None:
        """Start the upstream task if it is not running (needs a running loop).

        On every spawn the aggregate subscription table (``_fields``) is
        replayed onto the new instance (record-only, pre-login): a FRESH
        ``StreamAsync`` starts with an empty recorded table and the library
        replays only its OWN table at login, so a restart without this step
        would come up subscribed to nothing (state 'connected', but data
        silently stops for every listener). On the FIRST connect ``_fields``
        is still empty, so the replay is a no-op and the first connect keeps
        exactly one ADD per change (sent by ``_acquire`` right after this).
        """
        if self._upstream_running():
            return
        if self._shutdown_done:
            raise StreamError("stream hub is shut down")  # nothing revives the upstream
        client = self._clients_getter().get()  # raises NotAuthenticatedError / ClientBuildError
        self._loop = asyncio.get_running_loop()
        self._upstream = schwabdev.StreamAsync(client)
        self._task = self._loop.create_task(self._run(), name="schwab-stream-upstream")
        self._upstream_started_at = self._loop.time()
        if self._fields:  # restart: re-record the aggregate table on the fresh instance
            # plain assignment: a stale DONE task from a previous generation is
            # truthy, so an `or`-guard here would silently skip later restarts;
            # an overwritten in-flight replay self-aborts via the identity check
            self._replay_task = self._loop.create_task(
                self._replay_subscriptions(self._upstream), name="schwab-stream-replay"
            )

    async def _replay_subscriptions(self, upstream: schwabdev.StreamAsync) -> None:
        """Re-send the aggregate ``_fields`` table onto a FRESH StreamAsync instance.

        schwabdev 4.0.0 ``start()`` spawns a task whose streamer replays only
        THAT instance's recorded table at login; a fresh instance has an empty
        table, so without this replay a restart would log in subscribed to
        nothing. Sends happen pre-login on purpose: ``send()`` records first
        and only transmits when ``active``, and the instance's own login
        replay then carries every ADD to the wire. ADD unions fields per key
        on record, so racing ``_acquire`` ADDs for the same keys are
        idempotent, and login cannot precede the recording (pre-login
        ``send()`` has no suspension points, while login needs a full
        websocket handshake).
        """
        if self._shutdown_done or self._upstream is not upstream:
            return  # abandoned before the replay ran (stopped / replaced)
        snapshot = list(self._fields.items())
        logger.info("stream upstream replaying aggregate table (%d keys)", sum(len(k) for _s, k in snapshot))
        for service, keys in snapshot:
            by_fields: dict[frozenset[str], set[str]] = {}
            for key, fields in list(keys.items()):
                by_fields.setdefault(fields, set()).add(key)
            for fields, keyset in by_fields.items():
                try:
                    request = upstream.basic_request(service, "ADD", {"keys": _csv(keyset), "fields": _csv(fields)})
                    await upstream.send(request)  # records (pre-login); login replay puts it on the wire
                except Exception as e:  # noqa: BLE001 - one failed group must not abort the rest
                    logger.warning("stream upstream replay of %s ADDs failed: %s", service, e)
                if self._shutdown_done or self._upstream is not upstream:
                    return  # stopped mid-replay: nothing more belongs on this instance

    async def _run(self) -> None:
        """Supervise one library streamer generation from spawn to death.

        Real schwabdev 4.0.0 contract (verified against the installed sources;
        re-audit on upgrade): ``StreamAsync.start()`` ONLY spawns the streamer
        task and returns immediately; ``upstream.active`` turns True after the
        LOGIN ack arrives; the library replays its OWN recorded table as ADDs
        on connect. Its task ENDS only on the two give-up paths — a graceful
        server close (close code 1000) or a streamer-info fetch failure — or
        on an unexpected exception (crash). Abnormal websocket closures
        (``ConnectionClosed``/``ConnectionClosedError``, e.g. a 1006 TCP drop)
        are healed inside the library: it reconnects on the SAME instance
        after ~2s, preserving its recorded table, so those never surface here
        (the <=90s ``ConnectionClosedError`` branch is effectively dead for
        library-raised exceptions).

        This supervisor therefore: starts the library, waits on its task (no
        busy-polling), classifies the outcome for logging, resets the backoff
        ladder after a healthy run, clears the handles when they are still this
        run's (stale-handle check), and schedules a resync (backoff + jitter)
        while demand survives — but only for the CURRENT generation: a run
        ended by a deliberate ``_stop_upstream`` (or superseded by a newer
        generation) counts neither as a failure nor as remaining demand (D2/D3).
        """
        upstream = self._upstream
        assert upstream is not None
        crashed = False
        cancelled = False
        try:
            await upstream.start(receiver=self._receive, ping_interval=20)  # spawns; returns immediately
            task = _library_task(upstream)
            if task is None:
                raise RuntimeError(  # contract violation: no task spawned
                    f"schwabdev {_SCHWABDEV_LIFECYCLE_VERSION} StreamAsync.start() spawned no task"
                )
            await task  # the library task IS the lifecycle: ends on give-up, raises on crash
        except asyncio.CancelledError:
            cancelled = True  # deliberate stop (idle / shutdown): keep the ladder
            raise
        except Exception as e:  # noqa: BLE001 - surface any failure to subscribers
            crashed = True
            logger.error("stream upstream crashed: %s", e, exc_info=True)
        finally:
            # D2/D3: a deliberate stop (idle teardown / shutdown) or a run
            # superseded by a newer generation is neither a failure nor demand:
            # no ladder increment, no resync from a stale generation.
            deliberate_stop = cancelled or self._stopping_upstream is upstream or self._upstream is not upstream
            if (
                self._upstream_started_at is not None
                and self._loop is not None
                and self._loop.time() - self._upstream_started_at >= RESYNC_HEALTHY_SECONDS
            ):
                self._consecutive_failures = 0  # run was healthy; reset the backoff ladder
            elif not cancelled and not deliberate_stop:
                self._consecutive_failures += 1  # give-up and crash both back off
            is_current = self._upstream is upstream
            logger.info(
                "stream upstream run ended (%s); subscriptions remain: %s",
                "crashed" if crashed else ("stopped deliberately" if deliberate_stop else "gave up"),
                is_current and bool(self._refs),  # demand of NEWER generations is not this run's
            )
            if is_current:
                self._upstream = None
                self._task = None
                self._upstream_started_at = None
            if (
                self._refs
                and self._loop is not None
                and not self._loop.is_closed()
                and is_current  # only the CURRENT generation may restart the upstream
            ):
                self._schedule_resync()

    def _schedule_resync(self) -> None:
        """Schedule the delayed resync task; the handle is kept for shutdown()."""
        assert self._loop is not None
        # floor at 1 so the documented ~1s first step holds regardless of
        # call-site ordering (a reset racing a schedule would halve the base)
        failures = max(self._consecutive_failures, 1)
        # doubling ladder; jitter is uniform between HALF the step and the step
        # capped at max, so the sampled delay never exceeds the cap AFTER jitter
        # (120s stays the worst case, matching the README).
        step = self._resync_backoff_base * (2 ** min(failures - 1, 30))
        delay = random.uniform(min(step / 2, self._resync_backoff_max), min(step, self._resync_backoff_max))
        logger.info("stream upstream resync in %.1fs (attempt %d)", delay, failures)
        self._resync_task = self._loop.create_task(self._resync(delay), name="schwab-stream-resync")

    async def _resync(self, delay: float = 0.0) -> None:
        """Restart the upstream after an unexpected stop and replay subscriptions.

        Waits ``delay`` (exponential backoff + jitter, reset after a healthy
        run), then re-checks demand: no subscriptions -> no upstream (an idle
        service must not hold a Schwab session), and nothing is revived after
        shutdown(). A failed attempt (e.g. tokens still missing) is RE-ARMED
        through the same ladder so the hub recovers by itself once the cause
        clears (U4): the hub keeps functioning while demand exists.
        """
        if delay > 0:
            await asyncio.sleep(delay)
        if self._shutdown_done or not self._refs:
            return
        try:
            self._ensure_upstream()
        except Exception as e:  # noqa: BLE001 - keep the ladder running
            self._consecutive_failures += 1
            logger.error("stream upstream restart failed: %s", e)
            if self._loop is not None and not self._loop.is_closed():
                self._schedule_resync()

    async def _send(self, request: dict) -> None:
        """Send a request upstream on the LIVE instance (UNSUBS / narrowing ADD).

        schwabdev 4.0.0's ``send()`` records into the instance's table and only
        transmits when ``active``; an UNSUBS/narrowing ADD recorded while the
        streamer is down would wrongly survive replay on a fresh instance —
        so live-table corrections are dropped instead of recorded while the
        streamer is disconnected (the fresh instance re-sends the aggregate
        table from ``_fields`` on login anyway).
        """
        upstream = self._upstream
        if upstream is None or not self._upstream_running():
            return
        try:
            await upstream.send(request, record=False)  # live-only correction; _fields stays authoritative
        except Exception as e:  # noqa: BLE001 - send failures must not break the listener
            logger.warning("stream upstream send failed: %s", e)

    async def _send_or_raise(self, request: dict) -> None:
        """Send an ADD whose failure must abort (and roll back) an ``_acquire``.

        ``send()`` may raise (e.g. socket errors); errors while the streamer is
        still connecting are swallowed so the ADD stays safe in the library's
        replay table (U2a) and the subscribe succeeds.
        """
        upstream = self._upstream
        if upstream is None:
            raise StreamError("stream upstream stopped while subscribing")
        try:
            await upstream.send(request)  # records into the replay table (U2a)
        except Exception as e:  # noqa: BLE001
            if self._upstream_running() and getattr(upstream, "active", False):
                raise
            logger.warning("stream upstream queued ADD before login: %s", e)

    def _request(self, command: str, service: str, keyset: set[str], fields: frozenset[str]) -> dict:
        """Build an upstream request dict (schwabdev ``basic_request``)."""
        assert self._upstream is not None
        parameters = {"keys": _csv(keyset)}
        if command != "UNSUBS":
            parameters["fields"] = _csv(fields)
        return self._upstream.basic_request(service, command, parameters)

    # ----------------------------------------------------------------- receive
    async def _receive(self, response) -> None:
        """Receiver callback from schwabdev: fan upstream entries out to listeners.

        Real schwabdev 4.0.0 hands the receiver the RAW ``recv()`` value —
        a JSON TEXT string from the websocket — with no ``json.loads`` inside
        the library, so decoding happens here (str vs dict both tolerated).

        Live wire shape (captured against the real Schwab streamer): command
        acknowledgements (LOGIN/ADD/UNSUBS/LOGOUT/...) arrive under the
        TOP-LEVEL ``response`` array with ``content`` a DICT (``code: 0`` ==
        success) — each entry is an ack by construction, so it is offered to
        EVERY attached listener as a ``{"status": ...}`` frame. Market data
        and snapshots arrive under ``data`` (a SUBS snapshot also carries
        command ``SUBS`` under ``data``, hence the ACK_COMMANDS branch below
        is kept for ``data``-key entries). ``notify`` heartbeats are ignored;
        unexpected shapes are logged at debug and skipped, never raised.
        """
        if isinstance(response, (bytes, bytearray)):
            response = response.decode("utf-8", errors="replace")
        if isinstance(response, str):
            try:
                response = json.loads(response)
            except ValueError:
                logger.warning("stream upstream sent a non-JSON frame; dropped")
                return
        if not isinstance(response, dict):
            logger.debug("stream upstream frame is not a JSON object; skipped: %r", response)
            return
        # command acks (real wire): top-level `response` array -> status frames for everyone
        for entry in response.get("response") or []:
            if not isinstance(entry, dict):
                logger.debug("stream upstream response entry is not an object; skipped: %r", entry)
                continue
            for listener in list(self._listeners.values()):
                listener.offer({"status": entry})
        for entry in response.get("data") or []:
            if not isinstance(entry, dict):
                logger.debug("stream upstream data entry is not an object; skipped: %r", entry)
                continue
            service = entry.get("service")
            command = entry.get("command")
            if service == "ADMIN" or command in ACK_COMMANDS:
                # login/subscription acks are status frames: deliver to everyone
                for listener in list(self._listeners.values()):
                    listener.offer({"status": entry})
                continue
            content = entry.get("content") or []
            self._dispatch(service, command, content)

    def _dispatch(self, service: str, command: str, content: list[dict]) -> None:
        """Deliver one normalized frame per listener with only its keys and fields.

        Each content item is projected to the fields that listener asked for, so
        a holder never sees fields another holder's subscription introduced
        (upstream frames carry the aggregate field set until a narrowing ADD
        lands on the streamer).
        """
        for listener in list(self._listeners.values()):
            held = listener.subscriptions.get(service)
            if not held:
                continue
            items = []
            for item in content:
                if not isinstance(item, dict):
                    continue
                key = str(item.get("key"))
                fields = held.get(key)
                if fields is None:
                    continue  # not this listener's key
                if fields:
                    item = {"key": item.get("key"), **{f: v for f, v in item.items() if f in fields}}
                items.append(item)
            if items:
                listener.offer({"service": service, "command": command, "content": items})

    async def _stop_upstream(self) -> None:
        """Stop the live streamer (LOGOUT while the token is valid), then reap tasks.

        Order matters against real schwabdev 4.0.0 ``StreamAsync.stop()``: it
        sends LOGOUT (only while ``active``) *before* closing the socket — so
        it must run while the token is still valid and before any task
        cancellation rips the connection away; cancelling the tasks first left
        no LOGOUT on the wire and the library task running past this call.
        ``stop()`` joins the library task itself (bounded: a hung join surfaces
        as ``TimeoutError`` from ``wait_for`` and is logged); the supervisor
        task is then cancelled only as a fallback and awaited, so no streamer
        task outlives this call.

        D2: the stop is GENERATION-SCOPED. The handles are NOT cleared before
        awaiting ``stop()`` (which can take seconds live): instead the
        generation is marked stale via ``_stopping_upstream`` so (a) a
        subscribe that lands during the await spawns a fresh generation
        instead of attaching to the doomed one, and (b) this generation's
        supervisor, once its task is cancelled/ended, neither increments the
        failure ladder nor schedules a resync from stale refs. Only the task
        belonging to THIS generation is cancelled as the fallback; handles are
        handed over untouched when a newer generation already replaced them.
        """
        resync_task, self._resync_task = self._resync_task, None
        if resync_task is not None and not resync_task.done():
            resync_task.cancel()
            await asyncio.gather(resync_task, return_exceptions=True)
        replay_task, self._replay_task = self._replay_task, None
        if replay_task is not None and not replay_task.done():
            replay_task.cancel()
            await asyncio.gather(replay_task, return_exceptions=True)
        upstream = self._upstream
        if upstream is None:
            return  # nothing to stop (also idempotent for shutdown())
        task = self._task
        self._stopping_upstream = upstream  # mark this generation as being stopped (D2)
        try:
            try:
                await asyncio.wait_for(upstream.stop(clear_subscriptions=True), timeout=5)
            except Exception as e:  # noqa: BLE001 - shutdown best-effort
                logger.warning("stopping stream upstream failed: %s", e)
            if task is not None and not task.done() and task is not asyncio.current_task():
                # fallback: stop() should have ended the library task; the
                # supervisor may still be between awaits — make sure nothing
                # runs for this generation.
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        finally:
            # hands off newer-generation handles: a concurrent subscribe may
            # already have spawned a fresh generation while stop() was awaited
            if self._upstream is upstream:
                self._upstream = None
                self._task = None
                self._upstream_started_at = None
            if self._stopping_upstream is upstream:
                self._stopping_upstream = None
