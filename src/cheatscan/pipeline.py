"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model, refusing every dirty row.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per *valid* probe, in input order; dirty probes are
    refused and answered nowhere.
``Pipeline.snapshot() -> bytes``
    One deterministic byte string for the whole model state.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    The 18-field summary over the current state.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

SNAPSHOT_HEADER = b"CHP1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._seen_rows = 0
        self._rejected_rows = 0
        self._reasons = {}
        self._seen_probes = 0
        self._rejected_probes = 0

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        self._seen_rows += len(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        refused = batch["rejected"]
        self._rejected_rows += len(refused)
        for item in refused:
            reason = item["reason"]
            self._reasons[reason] = self._reasons.get(reason, 0) + 1
        return {"accepted": len(batch["accepted"]),
                "rejected": len(refused)}

    def query(self, requests):
        requests = list(requests)
        self._seen_probes += len(requests)
        result = query_module.answer_all(
            self._index, self._cache, requests, self._meter)
        self._rejected_probes += len(result["rejected"])
        self._answers = result["answered"]
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def index_blob(self):
        """Canonical bytes of the index alone (the order-free state)."""
        return self._index.dump()

    def snapshot(self):
        return (SNAPSHOT_HEADER + self._index.dump()
                + self._cache.dump())

    def report(self, truth=None):
        blob = self.index_blob()
        extra = {
            "seen_rows": self._seen_rows,
            "rejected_rows": self._rejected_rows,
            "reasons": dict(sorted(self._reasons.items())),
            "seen_probes": self._seen_probes,
            "rejected_probes": self._rejected_probes,
            "cells": self._index.entries(),
            "bytes": len(self.snapshot()),
            "digest_blob": blob,
        }
        return report_module.build(self._answers, truth, self.metrics(), extra)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {"answers": answers, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
