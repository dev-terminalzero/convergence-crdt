"""Lamport logical clock and unique operation identifier generation."""

from __future__ import annotations

import uuid
from dataclasses import dataclass


@dataclass(frozen=True, order=True)
class OpId:
    """Globally unique, totally ordered operation identifier."""

    counter: int
    site_id: uuid.UUID


class LamportClock:
    """Thread-local Lamport logical clock."""

    def __init__(self, site_id: uuid.UUID, initial: int = 0) -> None:
        self.site_id = site_id
        self._counter: int = initial

    @property
    def counter(self) -> int:
        return self._counter

    def tick(self) -> OpId:
        self._counter += 1
        return OpId(counter=self._counter, site_id=self.site_id)

    def observe(self, remote_counter: int) -> None:
        self._counter = max(self._counter, remote_counter)

    def observe_and_tick(self, remote_counter: int) -> OpId:
        self.observe(remote_counter)
        return self.tick()
