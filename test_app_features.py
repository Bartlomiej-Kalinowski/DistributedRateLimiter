from __future__ import annotations

import logging
import os
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from fastapi import HTTPException
from fastapi.testclient import TestClient

from app_server import create_app
from app_settings import AppSettings
from distributed_rate_limiter import RateLimiterService
from logging_config import configure_logging
from rate_limit_keys import abuse_key, banned_key


def settings(**overrides: object) -> AppSettings:
    values = {
        "failure_mode": "closed",
        "abuse_threshold": 10,
        "abuse_window": 60,
        "valkey_connect_timeout": 2.0,
        "valkey_socket_timeout": 2.0,
        "log_level": logging.INFO,
        "log_file": Path("logs/test.log"),
    }
    values.update(overrides)
    return AppSettings(**values)


class AppSettingsTest(unittest.TestCase):
    def test_reads_resilience_settings(self) -> None:
        environment = {
            "FAILURE_MODE": "open",
            "LOG_LEVEL": "DEBUG",
            "ABUSE_THRESHOLD": "12",
            "ABUSE_WINDOW": "90",
            "VALKEY_CONNECT_TIMEOUT": "1.5",
            "VALKEY_SOCKET_TIMEOUT": "3",
            "LOG_FILE": "logs/custom.log",
        }
        with patch.dict(os.environ, environment, clear=True):
            result = AppSettings.from_environment()

        self.assertEqual(result.failure_mode, "open")
        self.assertEqual(result.log_level, logging.DEBUG)
        self.assertEqual(result.abuse_threshold, 12)
        self.assertEqual(result.abuse_window, 90)
        self.assertEqual(result.log_file, Path("logs/custom.log"))

    def test_rejects_invalid_failure_mode(self) -> None:
        with patch.dict(os.environ, {"FAILURE_MODE": "half-open"}, clear=True):
            with self.assertRaisesRegex(ValueError, "FAILURE_MODE"):
                AppSettings.from_environment()

    def test_rejects_invalid_abuse_threshold(self) -> None:
        with patch.dict(os.environ, {"ABUSE_THRESHOLD": "0"}, clear=True):
            with self.assertRaisesRegex(ValueError, "greater than zero"):
                AppSettings.from_environment()


class LoggingConfigurationTest(unittest.TestCase):
    def _remove_handlers(self, logger: logging.Logger) -> None:
        for handler in logger.handlers[:]:
            logger.removeHandler(handler)
            handler.close()

    def test_writes_structured_event_to_file(self) -> None:
        logger = logging.getLogger("rate_limiter")
        self._remove_handlers(logger)

        with tempfile.TemporaryDirectory() as directory:
            file_path = Path(directory) / "app.log"
            configured = configure_logging(settings(log_file=file_path))
            configured.warning(
                "Detected.",
                extra={"event": "ABUSE_DETECTED", "abuse_count": 10},
            )
            for handler in configured.handlers:
                handler.flush()

            contents = file_path.read_text(encoding="utf-8")
            self.assertIn('"event": "ABUSE_DETECTED"', contents)
            self.assertIn('"abuse_count": 10', contents)

            self._remove_handlers(logger)

    def test_log_level_filters_lower_severity_events(self) -> None:
        logger = logging.getLogger("rate_limiter")
        self._remove_handlers(logger)

        with tempfile.TemporaryDirectory() as directory:
            file_path = Path(directory) / "app.log"
            configured = configure_logging(
                settings(log_file=file_path, log_level=logging.ERROR)
            )
            configured.warning("Hidden warning.")
            configured.error("Visible error.", extra={"event": "VALKEY_UNAVAILABLE"})
            for handler in configured.handlers:
                handler.flush()

            contents = file_path.read_text(encoding="utf-8")
            self.assertNotIn("Hidden warning.", contents)
            self.assertIn("VALKEY_UNAVAILABLE", contents)
            self._remove_handlers(logger)


class AbuseDetectionTest(unittest.TestCase):
    def make_service(self) -> RateLimiterService:
        service = RateLimiterService.__new__(RateLimiterService)
        service.settings = settings()
        service.logger = Mock()
        service.db = Mock()
        return service

    def test_existing_ban_returns_403_with_retry_after(self) -> None:
        service = self.make_service()
        service.db.ttl.return_value = 17

        with self.assertRaises(HTTPException) as raised:
            service._raise_if_banned("client:A")

        self.assertEqual(raised.exception.status_code, 403)
        self.assertEqual(raised.exception.headers, {"Retry-After": "17"})
        service.db.ttl.assert_called_once_with(banned_key("client:A"))

    def test_threshold_creates_ban_and_logs_structured_event(self) -> None:
        service = self.make_service()
        service._abuse_script = Mock(return_value=[10, 60, 1])

        service._record_abuse("client:A", "sliding-window")

        service._abuse_script.assert_called_once_with(
            keys=[abuse_key("client:A"), banned_key("client:A")],
            args=[60, 10],
        )
        service.logger.warning.assert_called_once()
        call = service.logger.warning.call_args
        self.assertEqual(call.kwargs["extra"]["event"], "ABUSE_DETECTED")
        self.assertEqual(call.kwargs["extra"]["abuse_count"], 10)
        self.assertEqual(call.kwargs["extra"]["algorithm"], "sliding-window")
        self.assertNotIn("client:A", call.kwargs["extra"]["client_id"])

    def test_repeated_blocked_request_does_not_log_ban_twice(self) -> None:
        service = self.make_service()
        service._abuse_script = Mock(return_value=[11, 59, 0])

        service._record_abuse("client:A", "fixed-window")

        service.logger.warning.assert_not_called()


class FakeEndpointService:
    def __init__(self, failure_mode: str, error: Exception | None = None):
        self.settings = SimpleNamespace(failure_mode=failure_mode)
        self.logger = Mock()
        self.error = error
        self.thread_id: int | None = None

    @staticmethod
    def _client_log_reference(client_id: str) -> str:
        return f"safe:{client_id}"

    def increment_client(self, client_id: str) -> dict[str, object]:
        self.thread_id = threading.get_ident()
        if self.error is not None:
            raise self.error
        return {"client_id": client_id, "requests_numb": 1}

    def __getattr__(self, name: str):
        if name.startswith(("increment_", "reset_", "get_client_")):
            return self.increment_client
        raise AttributeError(name)


class FailurePolicyTest(unittest.TestCase):
    def test_fail_open_returns_success_and_warning_header(self) -> None:
        service = FakeEndpointService("open", ConnectionError("cluster down"))

        with TestClient(create_app(service)) as client:
            response = client.post("/client/A/increment")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["X-RateLimit-Degraded"], "fail-open")
        self.assertEqual(response.json()["requests_numb"], -1)

    def test_fail_closed_returns_503(self) -> None:
        service = FakeEndpointService("closed", ConnectionError("cluster down"))

        with TestClient(create_app(service)) as client:
            response = client.post("/client/A/increment")

        self.assertEqual(response.status_code, 503)
        self.assertNotIn("X-RateLimit-Degraded", response.headers)

    def test_http_429_is_not_treated_as_outage(self) -> None:
        service = FakeEndpointService(
            "open",
            HTTPException(status_code=429, detail="Request limit exceeded."),
        )

        with TestClient(create_app(service)) as client:
            response = client.post("/client/A/increment")

        self.assertEqual(response.status_code, 429)
        self.assertNotIn("X-RateLimit-Degraded", response.headers)

    def test_service_call_runs_outside_event_loop_thread(self) -> None:
        service = FakeEndpointService("closed")
        event_loop_thread = threading.get_ident()

        with TestClient(create_app(service)) as client:
            response = client.post("/client/A/increment")

        self.assertEqual(response.status_code, 200)
        self.assertIsNotNone(service.thread_id)
        self.assertNotEqual(service.thread_id, event_loop_thread)


if __name__ == "__main__":
    unittest.main()
