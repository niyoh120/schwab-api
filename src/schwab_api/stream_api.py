"""Real-time streaming endpoints (SSE + WebSocket) backed by ``StreamHub``.

Both transports expose the same subscription model and the same message frames;
they only differ in how a client expresses what it wants:

- ``GET /api/v1/stream`` (SSE): subscriptions are fixed by query parameters for
  the lifetime of the connection. Browser ``EventSource`` auto-reconnects and
  replays the same URL, so this is the zero-code path and the most proxy-friendly.
- ``GET /api/v1/stream/ws`` (WebSocket): subscriptions are changed at runtime
  with ``{"action": "sub"|"unsub", ...}`` messages.

Frames delivered to a client (one per upstream data entry, filtered to the keys
that client holds)::

    {"service": "LEVELONE_EQUITIES", "command": "SubsEntry",
     "content": [{"key": "AAPL", "1": 210.1, "2": 210.2}]}
    {"status": {"service": "ADMIN", "command": "LOGIN", "requestid": "1",
                "content": {"code": 0, "msg": "api.er.login.success"}}}

Status frames carry the upstream acknowledgement verbatim. On the real Schwab
streamer, command acks (LOGIN/ADD/UNSUBS/LOGOUT; ``code: 0`` means success)
arrive under the TOP-LEVEL ``response`` array with ``content`` a dict, and the
hub broadcasts each entry to every attached listener. ``data``-key entries carry
market data (and the SUBS snapshot, which — command ``SUBS`` being an ack
command — is surfaced as a status frame). ``notify`` heartbeats are ignored;
unexpected frame shapes are logged (debug) and skipped.

SSE frames are plain ``data:`` lines with a JSON body (no ``event:`` field); a
``: ping`` comment line is sent every ``SSE_HEARTBEAT_SECONDS`` to keep idle
connections alive through proxies.

Error ordering: an SSE request is rejected before the event stream starts —
API-key (401), query validation (422) and missing/invalid Schwab tokens (503)
all surface as HTTP errors before any StreamingResponse; only failures *after*
the response headers are sent could appear in-band.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse

from .api import _enforce_api_key
from .client import ClientBuildError, NotAuthenticatedError
from .stream import (
    ALLOWED_SERVICES,
    StreamError,
    StreamHub,
    Subscription,
    normalize_fields,
    normalize_keys,
    parse_request,
)

logger = logging.getLogger(__name__)

SSE_HEARTBEAT_SECONDS = 15.0

#: ``text/event-stream`` with ``no-cache`` and ``X-Accel-Buffering: no`` so
#: nginx-style reverse proxies flush each frame instead of buffering.
SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}


def _hub(request: Request | WebSocket) -> StreamHub:
    hub: StreamHub | None = getattr(request.app.state, "stream_hub", None)
    if hub is None:
        raise HTTPException(status_code=503, detail="streaming is not enabled on this instance")
    return hub


def _sse_query(service: str, keys: str | None, fields: str) -> Subscription:
    """Validate one SSE query triple into a subscription."""
    svc = service.upper()
    if svc not in ALLOWED_SERVICES:
        raise HTTPException(status_code=422, detail=f"service must be one of {sorted(ALLOWED_SERVICES)}")
    try:
        if svc in ("ACCT_ACTIVITY",):
            normalized_keys = frozenset({svc})
        else:
            normalized_keys = normalize_keys(keys)
        normalized_fields = normalize_fields(fields)
        if not normalized_fields:
            raise StreamError("fields must not be empty")
    except StreamError as e:
        raise HTTPException(status_code=422, detail=str(e)) from e
    return Subscription(svc, normalized_keys, normalized_fields)


def _sse_frame(message: dict) -> str:
    return f"data: {json.dumps(message, separators=(',', ':'))}\n\n"


router = APIRouter(prefix="/api/v1/stream", tags=["stream"])


@router.get("")
async def stream_sse(
    request: Request,
    service: str = Query(..., description="Schwab streamer service, e.g. LEVELONE_EQUITIES"),
    fields: str = Query(..., description="Comma-separated field ids, e.g. 0,1,2,3"),
    keys: str | None = Query(None, description="Comma-separated symbols (omit for ACCT_ACTIVITY)"),
) -> StreamingResponse:
    """Server-sent events for a fixed set of subscriptions (one service per connection).

    Validation order: API key (401) -> query parameters (422) -> Schwab token
    state (503, same as the REST data endpoints) -> StreamingResponse. Anything
    that can be rejected is rejected before the event stream starts.
    """
    _enforce_api_key(request)
    hub = _hub(request)
    sub = _sse_query(service, keys, fields)
    # Resolve the Schwab client (and the hub's upstream) *before* the headers go
    # out so missing/invalid tokens yield a clean 503 instead of an in-band
    # error frame on a 200 event-stream.
    try:
        request.app.state.clients.get()
    except (NotAuthenticatedError, ClientBuildError) as e:
        raise HTTPException(status_code=503, detail=str(e)) from e

    async def events() -> AsyncIterator[str]:
        listener = hub.attach()
        try:
            try:
                await hub.subscribe(listener, sub)
            except (NotAuthenticatedError, ClientBuildError, StreamError, ConnectionError) as e:
                # only reachable via a race after the 503 pre-check (tokens
                # invalidated, hub shut down, or streamer-info fetch failing
                # mid-request): end in-band instead of truncating the stream
                # without a final frame.
                yield _sse_frame({"error": str(e)})
                return
            # first frame: what this connection is subscribed to (and any ack follows)
            yield _sse_frame(
                {"subscribed": {"service": sub.service, "keys": sorted(sub.keys), "fields": sorted(sub.fields)}}
            )
            heartbeat = asyncio.get_running_loop().time() + SSE_HEARTBEAT_SECONDS
            while True:
                timeout = max(0.0, heartbeat - asyncio.get_running_loop().time())
                try:
                    message = await asyncio.wait_for(listener.queue.get(), timeout)
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
                    heartbeat = asyncio.get_running_loop().time() + SSE_HEARTBEAT_SECONDS
                    continue
                if message is None or listener.closed:
                    break
                yield _sse_frame(message)
                heartbeat = asyncio.get_running_loop().time() + SSE_HEARTBEAT_SECONDS
        except asyncio.CancelledError:
            raise
        finally:
            await hub.detach(listener)

    return StreamingResponse(events(), media_type="text/event-stream", headers=SSE_HEADERS)


@router.websocket("/ws")
async def stream_ws(websocket: WebSocket) -> None:
    """WebSocket with runtime sub/unsub; outbound frames are identical to SSE."""
    try:
        _enforce_api_key(websocket)  # same X-API-Key gate as the REST routes
    except HTTPException as e:
        # Deny with a WebSocket close frame (not an HTTP handshake rejection):
        # accept() first, then close(code=4401) so the client can react to the
        # specific code (matches README).
        await websocket.accept()
        await websocket.close(code=4401, reason=str(e.detail))
        return
    hub = _hub(websocket)
    await websocket.accept()
    # No hub-side close callback: the pump observes the closed-listener sentinel
    # and sends the 4419 close itself (reliable, ordered with the outbound queue).
    listener = hub.attach()

    async def pump() -> None:
        while True:
            message = await listener.queue.get()
            if message is None:
                if listener.closed:
                    # hub-side close (slow consumer): deliver 4419 before exiting
                    try:
                        await websocket.close(code=4419, reason="too slow")
                    except Exception as e:  # noqa: BLE001 - the receive loop logs disconnects
                        logger.warning("stream websocket close(4419) failed: %s", e, exc_info=True)
                return
            await websocket.send_text(json.dumps(message, separators=(",", ":")))

    pump_task = asyncio.create_task(pump())
    try:
        while True:
            raw = await websocket.receive_text()
            try:
                action, sub = parse_request(json.loads(raw))
            except (ValueError, StreamError) as e:
                await websocket.send_text(json.dumps({"error": str(e)}))
                continue
            if sub is None:
                continue
            try:
                if action == "sub":
                    await hub.subscribe(listener, sub)
                else:
                    await hub.unsubscribe(listener, sub.service, sub.keys)
            except (StreamError, ConnectionError) as e:
                # StreamError = rejected request; ConnectionError = upstream
                # streamer unavailable (schwabdev basic_request). Both roll back
                # cleanly inside the hub, so the connection can continue.
                if not listener.closed:
                    await websocket.send_text(json.dumps({"error": str(e)}))
    except WebSocketDisconnect:
        pass
    except Exception as e:  # noqa: BLE001 - a bad client must not kill the app
        logger.warning("stream websocket error: %s", e, exc_info=True)
    finally:
        pump_task.cancel()
        await asyncio.gather(pump_task, return_exceptions=True)
        await hub.detach(listener)
