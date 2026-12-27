"""
Version Vector implementation for causal dependency tracking.

A version vector maps each known site_id to the highest Lamport
counter observed from that site. Comparing two version vectors
reveals which operations each peer is missing.

PROPERTIES:
- Dominance: V1 dominates V2 iff V1[s] >= V2[s] for all sites s.
- Concurrency: V1 and V2 are concurrent if neither dominates.
- Merge: Element-wise max produces the join (least upper bound).
"""

from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field


@dataclass
class VersionVector:
    """
    Mutable version vector mapping site UUIDs to operation counters.

    Mutable by design: version vectors are updated in-place as
    new operations arrive. Use .copy() for snapshots. All operations
    are guarded by an internal lock, so concurrent readers/mergers
    cannot observe torn state.
    """

    _counts: dict[uuid.UUID, int] = field(default_factory=dict)
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False, compare=False)

    def _snapshot(self) -> dict[uuid.UUID, int]:
        with self._lock:
            return dict(self._counts)

    def sites(self) -> tuple[uuid.UUID, ...]:
        """Snapshot of known site ids (lock-safe)."""
        with self._lock:
            return tuple(self._counts.keys())

    @staticmethod
    def _validate_counter(counter: object) -> int:
        if isinstance(counter, bool) or not isinstance(counter, int):
            raise TypeError(f"counter must be an int, got {type(counter).__name__}")
        if counter < 0:
            raise ValueError(f"counter must be >= 0, got {counter}")
        return counter

    @staticmethod
    def _validate_site(site_id: object) -> uuid.UUID:
        if not isinstance(site_id, uuid.UUID):
            raise TypeError(f"site_id must be a UUID, got {type(site_id).__name__}")
        return site_id

    def get(self, site_id: uuid.UUID) -> int:
        """Return the counter for a site (0 if unknown)."""
        with self._lock:
            return self._counts.get(site_id, 0)

    def set(self, site_id: uuid.UUID, counter: int) -> None:
        """Advance a site's counter. Monotonic: regression is rejected,
        because a regressed entry can silently break dominance checks
        in the causal delivery buffer."""
        site = self._validate_site(site_id)
        value = self._validate_counter(counter)
        with self._lock:
            current = self._counts.get(site, 0)
            if value < current:
                raise ValueError(
                    f"version vector counter for {site} cannot regress from {current} to {value}"
                )
            self._counts[site] = value

    def increment(self, site_id: uuid.UUID) -> int:
        """Increment and return the counter for a site."""
        site = self._validate_site(site_id)
        with self._lock:
            self._counts[site] = self._counts.get(site, 0) + 1
            return self._counts[site]

    def merge(self, other: VersionVector) -> None:
        """In-place element-wise max (join / least upper bound)."""
        if not isinstance(other, VersionVector):
            raise TypeError(f"can only merge a VersionVector, got {type(other).__name__}")
        snapshot = other._snapshot()
        validated_items = [
            (site_id, self._validate_counter(count)) for site_id, count in snapshot.items()
        ]
        with self._lock:
            for site_id, validated in validated_items:
                self._counts[site_id] = max(self._counts.get(site_id, 0), validated)

    def dominates(self, other: VersionVector) -> bool:
        """Return True if this vector dominates (>= ) the other."""
        if not isinstance(other, VersionVector):
            raise TypeError(f"can only compare a VersionVector, got {type(other).__name__}")
        other_counts = other._snapshot()
        with self._lock:
            return all(
                self._counts.get(site_id, 0) >= count for site_id, count in other_counts.items()
            )

    def is_concurrent_with(self, other: VersionVector) -> bool:
        """Return True if neither vector dominates the other."""
        return not self.dominates(other) and not other.dominates(self)

    def missing_from(self, other: VersionVector) -> dict[uuid.UUID, tuple[int, int]]:
        """
        Return operations present in `other` but missing from `self`.

        Returns:
            Dict mapping site_id -> (local_counter, remote_counter)
            for sites where other has more operations.
        """
        if not isinstance(other, VersionVector):
            raise TypeError(f"can only compare a VersionVector, got {type(other).__name__}")
        other_counts = other._snapshot()
        missing: dict[uuid.UUID, tuple[int, int]] = {}
        with self._lock:
            for site_id, remote_count in other_counts.items():
                local_count = self._counts.get(site_id, 0)
                if remote_count > local_count:
                    missing[site_id] = (local_count, remote_count)
        return missing

    def copy(self) -> VersionVector:
        """Return an independent deep copy."""
        vv = VersionVector()
        vv._counts = self._snapshot()
        return vv

    def to_dict(self) -> dict[str, int]:
        """Serialize to a JSON-compatible dict."""
        return {str(k): v for k, v in self._snapshot().items()}

    @classmethod
    def from_dict(cls, data: dict[str, int]) -> VersionVector:
        """Deserialize from a JSON-compatible dict, validating every entry."""
        if not isinstance(data, dict):
            raise TypeError(f"version vector must be a dict, got {type(data).__name__}")
        vv = cls()
        counts: dict[uuid.UUID, int] = {}
        for key, value in data.items():
            if not isinstance(key, str):
                raise TypeError(
                    f"version vector keys must be UUID strings, got {type(key).__name__}"
                )
            try:
                site = uuid.UUID(key)
            except ValueError as exc:
                raise ValueError(f"invalid version vector site_id {key!r}") from exc
            counts[site] = cls._validate_counter(value)
        vv._counts = counts
        return vv

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VersionVector):
            return NotImplemented
        # Snapshot each side under its own lock (never nested), then
        # compare outside both locks to avoid lock-ordering deadlock.
        mine = self._snapshot()
        theirs = other._snapshot()
        all_sites = set(mine) | set(theirs)
        return all(mine.get(s, 0) == theirs.get(s, 0) for s in all_sites)

    def __repr__(self) -> str:
        items = ", ".join(f"{str(k)[:8]}:{v}" for k, v in self._snapshot().items())
        return f"VersionVector({{{items}}})"
