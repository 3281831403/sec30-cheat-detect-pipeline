"""Intake for the sec30-cheat-detect-pipeline pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (case, rule, verdict, shots, hits, reports).
``FACETS``
    The queryable families: (rule, verdict, shotb, accb, reportb).
``normalize_record(raw, meter=None) -> dict``
    Strictly read one raw record into canonical form or raise :class:`Rejected`.
``normalize_request(raw, meter=None) -> dict``
    Strictly read one probe or raise :class:`Rejected`.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the accepted items and the refusals (with reasons).

Cost model
----------
Reading one record costs one ``ingest_ops`` unit per schema field, so a row --
accepted or refused -- always costs exactly ``len(SCHEMA)`` units.  Refused rows
never reach the index, so they add no index work and no stored bytes.
"""

from __future__ import annotations

SCHEMA = ('case', 'rule', 'verdict', 'shots', 'hits', 'reports')
FACETS = ('rule', 'verdict', 'shotb', 'accb', 'reportb')
MAX_HEAD = 5
MAX_ID = 18
ID_FIELD = 'case'
WORD_FIELD = 'rule'
CODE_FIELD = 'verdict'
NUMBERS = ('shots', 'hits', 'reports')

WORDS = ('aimbot', 'wallhack', 'dupes', 'macros', 'timing', 'ping')
CODES = ('clean', 'flag', 'ban')
WORD_POOL = frozenset(WORDS)
CODE_POOL = frozenset(CODES)

# Every value a facet key may take, in canonical order.
FACET_POOLS = {
    'rule': WORDS,
    'verdict': CODES,
    'shotb': ('p0', 'p1', 'p2', 'p3'),
    'accb': ('q0', 'q1', 'q2', 'q3'),
    'reportb': ('r0', 'r1', 'r2', 'r3'),
}
FACET_INDEX = {name: i for i, name in enumerate(FACETS)}

# Inclusive numeric ranges, matching corpus.RANGES.
RANGES = {'shots': (0, 9), 'hits': (0, 9), 'reports': (1, 64)}

# Banded facets: (source expression, edges, bucket codes).
BANDS = {
    'shotb': ('shots', (3, 6, 8), ('p0', 'p1', 'p2', 'p3')),
    'accb': ('|shots-hits|', (2, 4, 7), ('q0', 'q1', 'q2', 'q3')),
    'reportb': ('hits+reports', (10, 25, 50), ('r0', 'r1', 'r2', 'r3')),
}


class Rejected(ValueError):
    """Raised when a raw cheat record or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _is_int(value):
    """A real integer: ``bool`` is an ``int`` subclass but is not a number."""
    return isinstance(value, int) and not isinstance(value, bool)


def _clean_text(value):
    """Trim and lower a string; return ``None`` for anything non-string."""
    if not isinstance(value, str):
        return None
    return value.strip().lower()


def normalize_record(raw, meter=None):
    """Read one raw record into canonical form, refusing every dirty shape.

    Canonical form: ``case`` is a trimmed non-empty identifier without spaces,
    ``rule``/``verdict`` are trimmed lower-case members of their pools, and the
    three measures are real integers inside their published ranges.
    """
    # A fixed charge per row, paid up front so a refusal costs the same small
    # amount regardless of which field trips it.
    bump(meter, "ingest_ops", len(SCHEMA))
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    for name in SCHEMA:
        if name not in raw:
            raise Rejected("missing:" + name)

    case = raw[ID_FIELD]
    if not isinstance(case, str):
        raise Rejected("bad:case-type")
    case = case.strip()
    if not case or len(case) > MAX_ID:
        raise Rejected("bad:case-length")
    if any(ch.isspace() for ch in case):
        raise Rejected("bad:case-space")

    rule = _clean_text(raw[WORD_FIELD])
    if rule is None or rule not in WORD_POOL:
        raise Rejected("bad:rule")

    verdict = _clean_text(raw[CODE_FIELD])
    if verdict is None or verdict not in CODE_POOL:
        raise Rejected("bad:verdict")

    numbers = {}
    for name in NUMBERS:
        value = raw[name]
        if not _is_int(value):
            raise Rejected("bad:" + name + "-type")
        low, high = RANGES[name]
        if value < low:
            raise Rejected("bad:" + name + "-low")
        if value > high:
            raise Rejected("bad:" + name + "-high")
        numbers[name] = value

    return {
        ID_FIELD: case,
        WORD_FIELD: rule,
        CODE_FIELD: verdict,
        'shots': numbers['shots'],
        'hits': numbers['hits'],
        'reports': numbers['reports'],
    }


def normalize_request(raw, meter=None):
    """Read one probe: trim/case-fold its words, validate every field.

    Every probe -- accepted or refused -- costs one ``query_ops`` unit, the
    fixed price of reading it.  A refusal goes no further, so it touches
    neither the cache nor the index.
    """
    bump(meter, "query_ops")
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    rid = raw.get("rid")
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected("bad:rid")
    rid = rid.strip()

    facet = _clean_text(raw.get("facet"))
    if facet is None or facet not in FACET_INDEX:
        raise Rejected("bad:facet")

    key = _clean_text(raw.get("key"))
    if key is None or key not in FACET_POOLS[facet]:
        raise Rejected("bad:key")

    want = raw.get("want")
    if not _is_int(want) or want < 1 or want > MAX_HEAD:
        raise Rejected("bad:want")

    return {"rid": rid, "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of records into accepted canonical rows and refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes into accepted requests and refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
