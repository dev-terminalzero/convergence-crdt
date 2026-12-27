"""Lamport logical clock and unique operation identifier generation."""

from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass


def _validate_counter(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"{name} must be >= 0, got {value}")
    return value


@dataclass(frozen=True, order=True)
class OpId:
    """Globally unique, totally ordered operation identifier."""

    counter: int
    site_id: uuid.UUID

    def __post_init__(self) -> None:
        _validate_counter(self.counter, "counter")
        if not isinstance(self.site_id, uuid.UUID):
            raise TypeError(f"site_id must be a UUID, got {type(self.site_id).__name__}")


class LamportClock:
    """Lamport logical clock for one site. Thread-safe."""

    def __init__(self, site_id: uuid.UUID, initial: int = 0) -> None:
        if not isinstance(site_id, uuid.UUID):
            raise TypeError(f"site_id must be a UUID, got {type(site_id).__name__}")
        self.site_id = site_id
        self._counter: int = _validate_counter(initial, "initial")
        self._lock = threading.RLock()

    @property
    def counter(self) -> int:
        with self._lock:
            return self._counter

    def tick(self) -> OpId:
        with self._lock:
            self._counter += 1
            return OpId(counter=self._counter, site_id=self.site_id)

    def observe(self, remote_counter: int) -> None:
        validated = _validate_counter(remote_counter, "remote_counter")
        with self._lock:
            self._counter = max(self._counter, validated)

    def observe_and_tick(self, remote_counter: int) -> OpId:
        with self._lock:
            self.observe(remote_counter)
            return self.tick()
