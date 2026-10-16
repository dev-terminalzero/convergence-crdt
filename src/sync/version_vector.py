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

import uuid
from dataclasses import dataclass, field


@dataclass
class VersionVector:
    """
    Mutable version vector mapping site UUIDs to operation counters.

    Mutable by design: version vectors are updated in-place as
    new operations arrive. Use .copy() for snapshots.
    """

    _counts: dict[uuid.UUID, int] = field(default_factory=dict)

    def get(self, site_id: uuid.UUID) -> int:
        """Return the counter for a site (0 if unknown)."""
        return self._counts.get(site_id, 0)

    def set(self, site_id: uuid.UUID, counter: int) -> None:
        """Set the counter for a site."""
        self._counts[site_id] = counter

    def increment(self, site_id: uuid.UUID) -> int:
        """Increment and return the counter for a site."""
        self._counts[site_id] = self._counts.get(site_id, 0) + 1
        return self._counts[site_id]

    def merge(self, other: VersionVector) -> None:
        """In-place element-wise max (join / least upper bound)."""
        for site_id, count in other._counts.items():
            self._counts[site_id] = max(self._counts.get(site_id, 0), count)

    def dominates(self, other: VersionVector) -> bool:
        """Return True if this vector dominates (>= ) the other."""
        for site_id, count in other._counts.items():
            if self._counts.get(site_id, 0) < count:
                return False
        return True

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
        missing: dict[uuid.UUID, tuple[int, int]] = {}
        for site_id, remote_count in other._counts.items():
            local_count = self._counts.get(site_id, 0)
            if remote_count > local_count:
                missing[site_id] = (local_count, remote_count)
        return missing

    def copy(self) -> VersionVector:
        """Return an independent deep copy."""
        vv = VersionVector()
        vv._counts = dict(self._counts)
        return vv

    def to_dict(self) -> dict[str, int]:
        """Serialize to a JSON-compatible dict."""
        return {str(k): v for k, v in self._counts.items()}

    @classmethod
    def from_dict(cls, data: dict[str, int]) -> VersionVector:
        """Deserialize from a JSON-compatible dict."""
        vv = cls()
        vv._counts = {uuid.UUID(k): v for k, v in data.items()}
        return vv

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VersionVector):
            return NotImplemented
        all_sites = set(self._counts) | set(other._counts)
        return all(self._counts.get(s, 0) == other._counts.get(s, 0) for s in all_sites)

    def __repr__(self) -> str:
        items = ", ".join(f"{str(k)[:8]}:{v}" for k, v in self._counts.items())
        return f"VersionVector({{{items}}})"
