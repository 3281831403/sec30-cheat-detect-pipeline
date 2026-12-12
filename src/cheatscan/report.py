"""Reporting: fold answers and counters into one complete summary mapping.

Contract
--------
``FIELDS``
    The 18 names every summary carries, in a fixed order.
``build(answers, truth=None, metrics=None, extra=None) -> dict``
    Build the operational summary for one answered batch.
"""

from __future__ import annotations

import hashlib

FIELDS = ('cases', 'confirmed', 'dismissed', 'dismissed_by_reason', 'checks',
          'answered', 'rejected', 'matched', 'match_share', 'parse_cost',
          'index_cost', 'scan_cost', 'reads', 'warm', 'cold', 'cells',
          'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _score(answers, truth):
    """Count answers that match the independent ground truth exactly."""
    if not truth:
        return 0
    matched = 0
    for answer in answers:
        wanted = truth.get(answer.get("rid"))
        if wanted is None:
            continue
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            matched += 1
    return matched


def build(answers, truth=None, metrics=None, extra=None):
    """Build the 18-field operational summary for ``answers``."""
    metrics = metrics or {}
    extra = extra or {}
    refused_rows = int(extra.get("rejected_rows", 0))
    seen_cases = int(extra.get("seen_rows", 0))
    refused_probes = int(extra.get("rejected_probes", 0))
    seen_probes = int(extra.get("seen_probes", 0))
    reasons = dict(extra.get("reasons", {}))

    matched = _score(answers, truth)
    total_answers = len(answers)
    share = (float(matched) / total_answers) if total_answers else 0.0
    digest = hashlib.sha256(extra.get("digest_blob", b"")).hexdigest()[:16]

    return {
        SEEN: seen_cases,
        KEPT: seen_cases - refused_rows,
        DISCARDED: refused_rows,
        REASONS: reasons,
        PROBES: seen_probes,
        ANSWERED: total_answers,
        REFUSED: refused_probes,
        MATCHED: matched,
        SHARE: round(share, 6),
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(extra.get("cells", 0)),
        DIGEST: digest,
        BYTES: int(extra.get("bytes", 0)),
    }
