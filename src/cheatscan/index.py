"""Counters per family and value.

Contract
--------
``KINDS``
    The five families this index counts: rule, verdict and three banded ones.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into every family.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and the first ``TOP`` sorted identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the sorted key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact, order-independent encoding of the whole stored state.

Cost model
----------
Folding one record into one family costs one ``index_ops`` unit, so a record
always costs exactly ``len(KINDS)`` units.  Reading one cell through
:meth:`examine` costs one ``index_reads`` unit.
"""

from __future__ import annotations

from bisect import insort

from . import codec
from .ingest import BANDS, FACETS, FACET_POOLS, ID_FIELD, MAX_HEAD, bump

KINDS = FACETS
TOP = MAX_HEAD
HEADER = b"CHI1"


def _band(value, edges, codes):
    """Code of ``value`` in one banded family."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def _source_value(source, record):
    """Read one band source: a field, a gap between two fields, or a sum."""
    if source.startswith("|"):
        left, right = source.strip("|").split("-")
        return abs(record[left] - record[right])
    if "+" in source:
        left, right = source.split("+")
        return record[left] + record[right]
    return record[source]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is None:
        return record[kind]
    source, edges, codes = rule
    return _band(_source_value(source, record), edges, codes)


class Index:
    """Counters keyed by ``(family, value)``; at most one cell per pool key."""

    def __init__(self):
        # (kind, value) -> [count, sorted unique top identifiers]
        self._stats = {}

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            identifier = record[ID_FIELD]
            top = cell[1]
            if identifier not in top:
                insort(top, identifier)
                del top[TOP:]

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def dump(self, meter=None):
        """Canonical binary encoding, independent of insertion order."""
        ordered = sorted(
            self._stats.items(),
            key=lambda item: (KINDS.index(item[0][0]),
                              FACET_POOLS[item[0][0]].index(item[0][1])),
        )
        out = bytearray(HEADER)
        out += codec.encode_varint(len(ordered))
        flat_ids = []
        spans = []
        for (kind, value), (count, top) in ordered:
            kind_code = KINDS.index(kind)
            value_code = FACET_POOLS[kind].index(value)
            out += codec.encode_varint(kind_code)
            out += codec.encode_varint(value_code)
            out += codec.encode_varint(count)
            spans.append((len(flat_ids), len(top)))
            flat_ids.extend(top)
        block = codec.encode_id_block(flat_ids)
        out += block
        # Per-cell top spans: offset then length, in cell order.
        for offset, length in spans:
            out += codec.encode_varint(offset)
            out += codec.encode_varint(length)
        return bytes(out)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        pos = len(HEADER)
        instance = cls()
        cell_count, pos = codec.decode_varint(data, pos)
        headers = []
        for _ in range(cell_count):
            kind_code, pos = codec.decode_varint(data, pos)
            value_code, pos = codec.decode_varint(data, pos)
            count, pos = codec.decode_varint(data, pos)
            headers.append((KINDS[kind_code],
                            FACET_POOLS[KINDS[kind_code]][value_code], count))
        flat_ids, pos = codec.decode_id_block(data, pos)
        for kind, value, count in headers:
            offset, pos = codec.decode_varint(data, pos)
            length, pos = codec.decode_varint(data, pos)
            instance._stats[(kind, value)] = [
                count, list(flat_ids[offset:offset + length])]
        return instance
