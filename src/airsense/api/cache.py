"""Cache-aside with Redis. If Redis is down the API still works (just slower):
a cache must NEVER be able to take the service down."""
from __future__ import annotations

import json
import logging
from typing import Any, Callable

import redis

log = logging.getLogger("cache")


class Cache:
    def __init__(self, url: str, ttl: int) -> None:
        self.ttl = ttl
        # Empty URL = caching switched off (e.g. Cloud Run without a Redis server)
        self._r = (redis.Redis.from_url(url, socket_connect_timeout=0.3, socket_timeout=0.3, decode_responses=True)
                   if url else None)

    def get_or_set(self, key: str, loader: Callable[[], Any]) -> tuple[Any, bool]:
        """Returns (value, was_cache_hit)."""
        if self._r is None:
            return loader(), False
        try:
            cached = self._r.get(key)
            if cached is not None:
                return json.loads(cached), True
        except redis.RedisError as exc:
            log.warning("redis read failed: %s", exc)
        value = loader()
        try:
            self._r.setex(key, self.ttl, json.dumps(value, default=str))
        except redis.RedisError as exc:
            log.warning("redis write failed: %s", exc)
        return value, False

    def ping(self) -> bool:
        if self._r is None:
            return False
        try:
            return bool(self._r.ping())
        except redis.RedisError:
            return False
