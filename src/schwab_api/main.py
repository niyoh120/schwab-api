"""FastAPI app factory and process entrypoint."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, Request

from . import __version__
from .api import router as api_router
from .auth import router as auth_router
from .auth import status_payload
from .cache import CandleCache
from .client import ClientManager
from .config import Config
from .keepalive import RuntimeState, run_loop
from .store import TokenStore
from .stream import StreamHub
from .stream_api import router as stream_router
from .ui import router as ui_router

logger = logging.getLogger(__name__)


def _open_candle_cache(config: Config) -> CandleCache | None:
    """Open the DuckDB candle cache; None keeps the service cacheless (log + degrade)."""
    if config.cache_max_mb <= 0:
        return None
    try:
        return CandleCache(config.cache_dir, config.cache_max_mb)
    except Exception as e:
        logger.error("candle cache disabled: failed to open %s: %s", config.cache_dir, e)
        return None


def create_app(config: Config | None = None, store: TokenStore | None = None) -> FastAPI:
    config = config or Config.from_env()
    store = store or TokenStore(config.tokens_db, config.tokens_encryption)
    candle_cache = _open_candle_cache(config)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        stop = asyncio.Event()
        task = asyncio.create_task(run_loop(store, config, app.state.runtime, stop))
        logger.info("schwab-api %s ready (keepalive interval: %sh)", __version__, config.keepalive_interval_hours)
        try:
            yield
        finally:
            stop.set()
            try:
                # 10s 上限：keepalive 可能正卡在最长 30s 的 token POST 上。
                await asyncio.wait_for(task, timeout=10)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            # 上游 streamer 先于 keepalive 关闭：LOGOUT 要用还有效的 token。
            # cache.close() 放在 finally：即使 stream_hub.shutdown() 抛错也必然落盘关闭。
            try:
                await app.state.stream_hub.shutdown()
            finally:
                if candle_cache is not None:
                    candle_cache.close()

    app = FastAPI(title="schwab-api", version=__version__, lifespan=lifespan)
    app.state.config = config
    app.state.store = store
    app.state.clients = ClientManager(config, store)
    app.state.runtime = RuntimeState()
    # 懒启动：只有第一个下游订阅到来时才连 Schwab streamer。
    app.state.stream_hub = StreamHub(lambda: app.state.clients)
    # None disables the candle cache entirely (config max_mb=0 or open failed).
    app.state.candle_cache = candle_cache

    app.include_router(auth_router)
    app.include_router(api_router)
    app.include_router(stream_router)
    app.include_router(ui_router)

    @app.get("/healthz", tags=["ops"])
    def healthz() -> dict:
        # Liveness only: 200 whenever the process serves requests, even before
        # authorization — restarting the container cannot fix missing tokens,
        # completing the auth flow can.
        return {"status": "ok"}

    @app.get("/api/v1/status", tags=["ops"])
    def status(request: Request) -> dict:
        return status_payload(config, store, request.app.state.runtime, request.app.state.stream_hub.status())

    return app


def run() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    config = Config.from_env()
    uvicorn.run(create_app(config), host=config.host, port=config.port, log_level="info")


if __name__ == "__main__":
    run()
