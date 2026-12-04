from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path


VALID_FAILURE_MODES = {"open", "closed"}
VALID_LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}


def _positive_int(name: str, default: int) -> int:
    raw_value = os.getenv(name, str(default))
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer.") from exc
    if value <= 0:
        raise ValueError(f"{name} must be greater than zero.")
    return value


def _positive_float(name: str, default: float) -> float:
    raw_value = os.getenv(name, str(default))
    try:
        value = float(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number.") from exc
    if value <= 0:
        raise ValueError(f"{name} must be greater than zero.")
    return value


@dataclass(frozen=True)
class AppSettings:
    failure_mode: str
    abuse_threshold: int
    abuse_window: int
    valkey_connect_timeout: float
    valkey_socket_timeout: float
    log_level: int
    log_file: Path

    @classmethod
    def from_environment(cls) -> "AppSettings":
        failure_mode = os.getenv("FAILURE_MODE", "closed").strip().lower()
        if failure_mode not in VALID_FAILURE_MODES:
            raise ValueError("FAILURE_MODE must be either 'open' or 'closed'.")

        log_level_name = os.getenv("LOG_LEVEL", "INFO").strip().upper()
        if log_level_name not in VALID_LOG_LEVELS:
            raise ValueError(
                "LOG_LEVEL must be DEBUG, INFO, WARNING, ERROR, or CRITICAL."
            )

        log_file = Path(os.getenv("LOG_FILE", "logs/app.log"))
        if not log_file.name:
            raise ValueError("LOG_FILE must contain a file name.")

        return cls(
            failure_mode=failure_mode,
            abuse_threshold=_positive_int("ABUSE_THRESHOLD", 10),
            abuse_window=_positive_int("ABUSE_WINDOW", 60),
            valkey_connect_timeout=_positive_float("VALKEY_CONNECT_TIMEOUT", 2.0),
            valkey_socket_timeout=_positive_float("VALKEY_SOCKET_TIMEOUT", 2.0),
            log_level=getattr(logging, log_level_name),
            log_file=log_file,
        )
