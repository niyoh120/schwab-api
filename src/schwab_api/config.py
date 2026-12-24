"""Service configuration from ``SCHWAB_*`` environment variables."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass
from typing import Mapping

ENV_PREFIX = "SCHWAB_"

DEFAULT_CALLBACK_URL = "https://127.0.0.1"
DEFAULT_TOKENS_DB = "~/.schwabdev/tokens.db"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8010
#: Schwab 实测（2026-09）：refresh token 存在 ≈ access_token TTL（30min）的空闲窗口，
#: 空闲超过窗口后再刷新直接 invalid_grant（12h 周期首次轮换即失败），窗口内刷新（0.4h 周期）
#: 则链持续可用。默认与上限都取实测验证过的 0.4h（留 ~6min 给锁竞争与调度抖动）。
MAX_KEEPALIVE_INTERVAL_HOURS = 0.4
DEFAULT_KEEPALIVE_INTERVAL_HOURS = MAX_KEEPALIVE_INTERVAL_HOURS
#: Candle cache location: relative paths resolve against the process CWD.
DEFAULT_CACHE_DIR = "cache"
#: Candle cache size cap in MB; 0 disables caching entirely.
DEFAULT_CACHE_MAX_MB = 1024.0


@dataclass(frozen=True)
class Config:
    """Immutable service configuration; built once at startup."""

    app_key: str | None
    app_secret: str | None
    callback_url: str
    tokens_db: str
    tokens_encryption: str | None
    host: str
    port: int
    api_key: str | None
    keepalive_interval_hours: float
    cache_dir: str
    cache_max_mb: float

    @property
    def credentials_configured(self) -> bool:
        return bool(self.app_key and self.app_secret)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Config":
        """Build config from environment; raises ``ValueError`` on invalid values."""
        env = os.environ if env is None else env

        def get(name: str) -> str | None:
            return env.get(f"{ENV_PREFIX}{name}") or None

        app_key = get("APP_KEY")
        app_secret = get("APP_SECRET")
        if bool(app_key) != bool(app_secret):
            raise ValueError(f"{ENV_PREFIX}APP_KEY and {ENV_PREFIX}APP_SECRET must be set together")

        callback_url = get("CALLBACK_URL") or DEFAULT_CALLBACK_URL
        if not callback_url.startswith("https"):
            raise ValueError(f"{ENV_PREFIX}CALLBACK_URL must start with https")
        if callback_url.endswith("/"):
            raise ValueError(f"{ENV_PREFIX}CALLBACK_URL must not end with '/'")

        port_raw = get("PORT")
        port = int(port_raw) if port_raw else DEFAULT_PORT

        interval_raw = get("KEEPALIVE_INTERVAL_HOURS")
        try:
            interval = float(interval_raw) if interval_raw else DEFAULT_KEEPALIVE_INTERVAL_HOURS
        except ValueError as e:
            raise ValueError(f"{ENV_PREFIX}KEEPALIVE_INTERVAL_HOURS must be a number") from e
        if interval <= 0 or interval > MAX_KEEPALIVE_INTERVAL_HOURS:
            raise ValueError(
                f"{ENV_PREFIX}KEEPALIVE_INTERVAL_HOURS must be in "
                f"(0, {MAX_KEEPALIVE_INTERVAL_HOURS}] hours: Schwab rejects a refresh token "
                "once it idles past ~30min (access-token TTL), so longer cycles fail at runtime"
            )

        cache_dir_raw = get("CACHE_DIR") or DEFAULT_CACHE_DIR
        # Resolve to an absolute path at load time so later chdir cannot move the cache.
        cache_dir = os.path.abspath(os.path.expanduser(cache_dir_raw))

        cache_max_mb_raw = get("CACHE_MAX_MB")
        try:
            cache_max_mb = float(cache_max_mb_raw) if cache_max_mb_raw else DEFAULT_CACHE_MAX_MB
        except ValueError as e:
            raise ValueError(f"{ENV_PREFIX}CACHE_MAX_MB must be a number") from e
        # float() also accepts nan/inf — reject them explicitly: nan would silently
        # disable the cache, inf would make it unbounded.
        if not math.isfinite(cache_max_mb):
            raise ValueError(f"{ENV_PREFIX}CACHE_MAX_MB must be a finite number")
        if cache_max_mb < 0:
            raise ValueError(f"{ENV_PREFIX}CACHE_MAX_MB must be >= 0 (0 disables the candle cache)")

        return cls(
            app_key=app_key,
            app_secret=app_secret,
            callback_url=callback_url,
            tokens_db=get("TOKENS_DB") or DEFAULT_TOKENS_DB,
            tokens_encryption=get("TOKENS_ENCRYPTION"),
            host=get("HOST") or DEFAULT_HOST,
            port=port,
            api_key=get("API_KEY"),
            keepalive_interval_hours=interval,
            cache_dir=cache_dir,
            cache_max_mb=cache_max_mb,
        )
