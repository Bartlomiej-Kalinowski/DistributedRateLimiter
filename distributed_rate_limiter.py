import hashlib
import time
import uuid

from fastapi import HTTPException

from app_settings import AppSettings
from config import MAX_REQUESTS, TIME_WINDOW
from logging_config import configure_logging
from rate_limit_keys import (
    abuse_key,
    banned_key,
    client_keys,
    fixed_window_key,
    naive_window_key,
    sliding_window_key,
)
from valkey_connection import create_valkey_client


class RateLimiterService:
    def __init__(self, settings: AppSettings | None = None):
        self.settings = settings or AppSettings.from_environment()
        self.logger = configure_logging(self.settings)
        self.db = create_valkey_client(self.settings)
        self._increment_script = self.db.register_script(
            """
            local key = KEYS[1]
            local now = tonumber(ARGV[1])
            local window_seconds = tonumber(ARGV[2])
            local max_requests = tonumber(ARGV[3])
            local request_id = ARGV[4]

            local window_start = now - window_seconds
            redis.call("ZREMRANGEBYSCORE", key, 0, window_start)

            local current_requests = redis.call("ZCARD", key)
            if current_requests >= max_requests then
                return {0, current_requests}
            end

            redis.call("ZADD", key, now, request_id)
            redis.call("EXPIRE", key, math.ceil(window_seconds))

            return {1, current_requests + 1}
            """
        )
        self._status_script = self.db.register_script(
            """
            local key = KEYS[1]
            local now = tonumber(ARGV[1])
            local window_seconds = tonumber(ARGV[2])

            if redis.call("EXISTS", key) == 0 then
                return {-1, -1}
            end

            redis.call("ZREMRANGEBYSCORE", key, 0, now - window_seconds)
            local count = redis.call("ZCARD", key)
            local ttl = redis.call("TTL", key)
            return {count, ttl}
            """
        )
        self._fixed_window_script = self.db.register_script(
            """
            local key = KEYS[1]
            local window_seconds = tonumber(ARGV[1])
            local max_requests = tonumber(ARGV[2])
            local current_requests = tonumber(redis.call("GET", key) or "0")

            if current_requests >= max_requests then
                return {0, current_requests, redis.call("TTL", key)}
            end

            current_requests = redis.call("INCR", key)
            if current_requests == 1 then
                redis.call("EXPIRE", key, window_seconds)
            end

            return {1, current_requests, redis.call("TTL", key)}
            """
        )
        self._abuse_script = self.db.register_script(
            """
            local abuse_key = KEYS[1]
            local banned_key = KEYS[2]
            local window_seconds = tonumber(ARGV[1])
            local threshold = tonumber(ARGV[2])

            local count = redis.call("INCR", abuse_key)
            if count == 1 then
                redis.call("EXPIRE", abuse_key, window_seconds)
            end

            local already_banned = redis.call("EXISTS", banned_key)
            local newly_banned = 0
            if count >= threshold and already_banned == 0 then
                redis.call("SET", banned_key, "1", "EX", window_seconds)
                newly_banned = 1
            end

            local ttl = redis.call("TTL", banned_key)
            return {count, ttl, newly_banned}
            """
        )

    @staticmethod
    def _client_log_reference(client_id: str) -> str:
        return f"sha256:{hashlib.sha256(client_id.encode()).hexdigest()[:12]}"

    def _raise_if_banned(self, client_id: str) -> None:
        ttl = int(self.db.ttl(banned_key(client_id)))
        if ttl >= 0:
            raise HTTPException(
                status_code=403,
                detail="Client is temporarily banned for abusive request activity.",
                headers={"Retry-After": str(max(ttl, 1))},
            )

    def _record_abuse(self, client_id: str, algorithm: str) -> None:
        count, ban_ttl, newly_banned = self._abuse_script(
            keys=[abuse_key(client_id), banned_key(client_id)],
            args=[self.settings.abuse_window, self.settings.abuse_threshold],
        )
        if int(newly_banned) == 1:
            self.logger.warning(
                "Client reached the abuse threshold.",
                extra={
                    "event": "ABUSE_DETECTED",
                    "client_id": self._client_log_reference(client_id),
                    "algorithm": algorithm,
                    "abuse_count": int(count),
                    "threshold": self.settings.abuse_threshold,
                    "ttl": int(ban_ttl),
                },
            )

    def reset_client(self, client_id: str) -> dict:
        for key in client_keys(client_id):
            self.db.delete(key)
        return {"message": "Zresetowano", "client_id": client_id, "requests_numb": 0}

    def increment_naive_client(self, client_id: str) -> dict:
        self._raise_if_banned(client_id)
        key = naive_window_key(client_id)
        raw = self.db.get(key)
        current_requests = int(raw) if raw is not None else 0

        if current_requests >= MAX_REQUESTS:
            self._record_abuse(client_id, "naive")
            raise HTTPException(
                status_code=429,
                detail="Request limit exceeded (Too Many Requests)",
            )

        new_count = current_requests + 1
        ttl = self.db.ttl(key) if current_requests > 0 else None
        if ttl is not None and ttl > 0:
            self.db.set(key, new_count, ex=ttl)
        else:
            self.db.set(key, new_count, ex=TIME_WINDOW)

        return {
            "message": "Completed",
            "client_id": client_id,
            "requests_numb": new_count,
        }

    def increment_client(self, client_id: str) -> dict:
        self._raise_if_banned(client_id)
        now = time.time()
        req_id = f"{time.time_ns()}:{uuid.uuid4()}"
        allowed, requests_count = self._increment_script(
            keys=[sliding_window_key(client_id)],
            args=[now, TIME_WINDOW, MAX_REQUESTS, req_id],
        )

        if int(allowed) == 0:
            self._record_abuse(client_id, "sliding-window")
            raise HTTPException(
                status_code=429,
                detail="Request limit exceeded (Too Many Requests)",
            )

        return {
            "message": "Completed",
            "client_id": client_id,
            "requests_numb": int(requests_count),
        }

    def increment_fixed_window_client(self, client_id: str) -> dict:
        self._raise_if_banned(client_id)
        allowed, requests_count, ttl = self._fixed_window_script(
            keys=[fixed_window_key(client_id)],
            args=[TIME_WINDOW, MAX_REQUESTS],
        )

        if int(allowed) == 0:
            self._record_abuse(client_id, "fixed-window")
            raise HTTPException(
                status_code=429,
                detail="Request limit exceeded (Too Many Requests)",
            )

        return {
            "message": "Completed",
            "client_id": client_id,
            "requests_numb": int(requests_count),
            "ttl_remaining": int(ttl),
        }

    def get_client_status(self, client_id: str) -> dict:
        self._raise_if_banned(client_id)
        now = time.time()
        count, ttl = self._status_script(
            keys=[sliding_window_key(client_id)],
            args=[now, TIME_WINDOW],
        )

        if int(count) == -1:
            raise HTTPException(status_code=404, detail="Nie znaleziono klienta")

        return {
            "client_id": client_id,
            "requests_numb": int(count),
            "ttl_remaining": int(ttl),
        }
