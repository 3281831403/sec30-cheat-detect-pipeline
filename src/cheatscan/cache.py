"""Bounded LRU store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``, evicting the least recently used entry past capacity.
``peek(kind, value) -> dict | None``
    Reads without touching counters, metrics or recency.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries, in recency order (oldest first).
``dump() -> bytes``
    Canonical encoding of :meth:`entries` (sorted, so it is order stable).

The key is the full ``(kind, value)`` pair, so the same spelling under two
families can never overwrite one another.
"""

from __future__ import annotations

from collections import OrderedDict

from . import codec
from .index import KINDS
from .ingest import FACET_POOLS, bump

DEFAULT_CAPACITY = 24
HEADER = b"CHC1"


class Cache:
    """Front store of per-key counters with a hard capacity."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = OrderedDict()

    @staticmethod
    def _key(kind, value):
        return kind, value

    def lookup(self, kind, value, meter=None):
        # A hit is free on top of the per-probe read fee; only a miss has to
        # pay for an index cell read (charged by the caller).
        slot = self._items.get(self._key(kind, value))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(self._key(kind, value))
        bump(meter, "cache_hits")
        return slot

    def store(self, kind, value, stat, meter=None):
        key = self._key(kind, value)
        slot = {"n": int(stat["n"]), "top": list(stat["top"])}
        if key in self._items:
            self._items[key] = slot
            self._items.move_to_end(key)
        else:
            self._items[key] = slot
            while len(self._items) > self._capacity:
                self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get(self._key(kind, value))
        return None if slot is None else dict(slot)

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(kind, value, slot["n"], list(slot["top"]))
                for (kind, value), slot in self._items.items()]

    def dump(self, meter=None):
        ordered = sorted(
            self._items.items(),
            key=lambda item: (KINDS.index(item[0][0]),
                              FACET_POOLS[item[0][0]].index(item[0][1])),
        )
        out = bytearray(HEADER)
        out += codec.encode_varint(len(ordered))
        flat_ids = []
        spans = []
        for (kind, value), slot in ordered:
            out += codec.encode_varint(KINDS.index(kind))
            out += codec.encode_varint(FACET_POOLS[kind].index(value))
            out += codec.encode_varint(slot["n"])
            spans.append((len(flat_ids), len(slot["top"])))
            flat_ids.extend(slot["top"])
        out += codec.encode_id_block(flat_ids)
        for offset, length in spans:
            out += codec.encode_varint(offset)
            out += codec.encode_varint(length)
        return bytes(out)
