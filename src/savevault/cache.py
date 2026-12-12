"""Bounded LRU front store of per-cell counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.  The cache key is the
    composite ``(kind, value)`` so two families that share a value string can
    never overwrite each other.
``capacity == 0`` disables the store entirely; ``capacity == 1`` keeps only the
    most recently touched key.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters (a defensive copy), or ``None`` when absent/disabled.
``store(kind, value, stat, meter=None) -> None``
    Stores a copy of ``stat`` and evicts least-recently-used entries.
``peek(kind, value) -> dict | None``
    Reads without touching LRU order or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in least-to-most-recently-used order.
``dump() -> bytes``
    JSON encoding of :meth:`entries`.

The cache is a view of the counters, never a second source of truth: every
entry must equal ``Index.examine`` for its key.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"SVC1"


class Cache:
    """Front store of per-key counters with strict LRU eviction."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def _key(self, kind, value):
        return (kind, value)

    def lookup(self, kind, value, meter=None):
        if self._capacity == 0:
            bump(meter, 'cache_misses')
            return None
        key = self._key(kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, 'cache_misses')
            return None
        self._items.move_to_end(key)
        bump(meter, 'cache_hits')
        return {'kind': slot['kind'], 'n': int(slot['n']),
                'top': list(slot['top'])}

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = self._key(kind, value)
        payload = {'kind': kind, 'n': int(stat['n']),
                   'top': list(stat['top'])}
        if key in self._items:
            self._items[key] = payload
            self._items.move_to_end(key)
        else:
            self._items[key] = payload
            while len(self._items) > self._capacity:
                self._items.pop(next(iter(self._items)))

    def peek(self, kind, value):
        slot = self._items.get(self._key(kind, value))
        if slot is None:
            return None
        return {'kind': slot['kind'], 'n': int(slot['n']),
                'top': list(slot['top'])}

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot['kind'], value, int(slot['n']), list(slot['top']))
                for (kind, value), slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top]
                   for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(
            payload, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
