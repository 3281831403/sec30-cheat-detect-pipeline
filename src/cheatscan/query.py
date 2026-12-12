"""Probe answering: turn validated probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one already-normalized probe.
``answer_all(index, cache, requests, meter=None) -> {"answered": [...],
"rejected": [...]}``
    One answer per *valid* probe, in input order; dirty probes are refused and
    never reach the cache or the index.

Cost model
----------
Normalizing a probe costs one ``query_ops`` unit (charged inside
:func:`cheatscan.ingest.normalize_request`), whether the probe is accepted or
refused.  A cache hit adds nothing; a miss adds one ``query_ops`` unit for the
index cell read plus one ``index_reads`` unit.  A warm repeat pass therefore
costs far less than the first, cold pass.
"""

from __future__ import annotations

from .ingest import request_batch, bump


def answer(index, cache, request, meter=None):
    """Answer one normalized probe, serving repeats from the cache."""
    kind = request["facet"]
    value = request["key"]
    want = request["want"]

    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    if stat is None:
        bump(meter, "query_ops")
        stat = index.examine(kind, value, meter)
        if cache is not None:
            cache.store(kind, value, stat, meter)

    top = list(stat["top"])
    return {"rid": request["rid"], "total": int(stat["n"]),
            "head": sorted(top)[:want]}


def answer_all(index, cache, requests, meter=None):
    """Validate every probe and answer the ones that survive."""
    batch = request_batch(requests, meter)
    answered = [answer(index, cache, request, meter)
                for request in batch["accepted"]]
    return {"answered": answered, "rejected": batch["rejected"]}
