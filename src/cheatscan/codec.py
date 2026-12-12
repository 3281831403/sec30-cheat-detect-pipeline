"""Compact, order-independent binary encoding for index and cache state.

The encoding uses LEB128-style variable integers, one-byte facet/value pool
indices and tagged identifiers, so the whole model of a batch fits in a few
hundred bytes regardless of how many thousands of rows were ingested: only the
bounded cell aggregates (21 cells at most) are stored, never the raw rows.

Identifiers in this scene are an alphabetic prefix followed by digits
(``ch00001``, ``bch00012``).  A block shares one prefix table that records each
prefix together with its digit width, so each identifier costs only two small
varints (prefix index, numeric value) while zero padding is preserved exactly
across a dump/load round trip.  A literal table keeps the scheme total for any
identifier that does not match that shape, at one header byte in the common
case.

Every multi-entry section is written in a canonical sorted order, which makes
the bytes independent of ingestion order and of dict iteration order.
"""

from __future__ import annotations

import re

_ID_RE = re.compile(r"^([A-Za-z]+)([0-9]+)$")


def encode_varint(value):
    """Unsigned LEB128 encoding of a non-negative integer."""
    value = int(value)
    if value < 0:
        raise ValueError("varint cannot encode a negative number")
    out = bytearray()
    while True:
        bite = value & 0x7F
        value >>= 7
        if value:
            out.append(bite | 0x80)
        else:
            out.append(bite)
            return bytes(out)


def decode_varint(buf, pos):
    """Decode one varint at ``pos``; return ``(value, new_pos)``."""
    result = 0
    shift = 0
    while True:
        bite = buf[pos]
        pos += 1
        result |= (bite & 0x7F) << shift
        if not bite & 0x80:
            return result, pos
        shift += 7


def _encode_string(text):
    raw = text.encode("utf-8")
    return encode_varint(len(raw)) + raw


def encode_id_block(names):
    """Encode a flat list of identifiers with a shared prefix table.

    Layout: varint #prefixes, each ``varint len + utf8 prefix + varint
    width``; varint #literals, each ``varint len + utf8``; varint #ids, each
    one of

    * literal: prefix-index 0, then the literal index;
    * numeric: prefix-index (>0 slot), then the numeric value.
    """
    # Prefix slot 0 is reserved so a literal can be told apart unambiguously.
    prefixes = []
    prefix_index = {}
    literals = []
    literal_index = {}
    entries = []
    for name in names:
        match = _ID_RE.match(name)
        if match is None:
            slot = literal_index.get(name)
            if slot is None:
                slot = len(literals)
                literal_index[name] = slot
                literals.append(name)
            entries.append((0, slot))
            continue
        prefix, digits = match.group(1), match.group(2)
        slot = prefix_index.get(prefix)
        if slot is None:
            slot = len(prefixes) + 1
            prefix_index[prefix] = slot
            prefixes.append((prefix, len(digits)))
        entries.append((slot, int(digits)))

    out = bytearray()
    out += encode_varint(len(prefixes))
    for prefix, width in prefixes:
        out += _encode_string(prefix)
        out += encode_varint(width)
    out += encode_varint(len(literals))
    for literal in literals:
        out += _encode_string(literal)
    out += encode_varint(len(entries))
    for prefix_slot, value in entries:
        out += encode_varint(prefix_slot)
        out += encode_varint(value)
    return bytes(out)


def decode_id_block(buf, pos):
    """Inverse of :func:`encode_id_block`; returns ``(names, new_pos)``."""
    prefix_count, pos = decode_varint(buf, pos)
    prefixes = []
    for _ in range(prefix_count):
        length, pos = decode_varint(buf, pos)
        prefix = buf[pos:pos + length].decode("utf-8")
        pos += length
        width, pos = decode_varint(buf, pos)
        prefixes.append((prefix, width))
    literal_count, pos = decode_varint(buf, pos)
    literals = []
    for _ in range(literal_count):
        length, pos = decode_varint(buf, pos)
        literals.append(buf[pos:pos + length].decode("utf-8"))
        pos += length
    count, pos = decode_varint(buf, pos)
    names = []
    for _ in range(count):
        prefix_slot, pos = decode_varint(buf, pos)
        value, pos = decode_varint(buf, pos)
        if prefix_slot == 0:
            names.append(literals[value])
            continue
        prefix, width = prefixes[prefix_slot - 1]
        names.append(prefix + ("%0*d" % (width, value)))
    return names, pos
