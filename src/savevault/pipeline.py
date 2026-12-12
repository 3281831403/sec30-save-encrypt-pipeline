"""Pipeline: entry point wiring intake, counters, cache, answering, summary.

Contract
--------
``Pipeline(cache_capacity=30)``
    Empty model.  ``cache_capacity=0`` disables the front store; ``1`` keeps
    only the most recent cell.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Validates and folds one batch into the model; refused rows never touch the
    cell table, the byte state or any conclusion.
``Pipeline.query(requests) -> [answer, ...]``
    One answer per *valid* probe, in input order; malformed or duplicated-rid
    probes are refused and never disturb the other answers.
``Pipeline.snapshot() -> bytes``
    One canonical, order-independent byte string for the whole cell state.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    The frozen 18-field summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"SVP1"


class Pipeline:
    """Model state for one archive-slot run."""

    def __init__(self, cache_capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, cache_capacity)
        self._meter = {}
        self._answers = []
        self._reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)

        for record in batch['accepted']:
            self._index.add(record, self._meter)

        for refusal in batch['rejected']:
            reason = refusal['reason']
            self._reasons[reason] = self._reasons.get(reason, 0) + 1

        accepted = len(batch['accepted'])
        rejected = len(batch['rejected'])
        ingest.bump(self._meter, 'rows_seen', len(rows))
        ingest.bump(self._meter, 'accepted', accepted)
        ingest.bump(self._meter, 'rejected', rejected)
        self._meter['rejected_by_reason'] = dict(self._reasons)
        self._meter['cells'] = self._index.entries()

        # The counters changed, so every cached copy is stale.
        self._cache.clear()
        return {'accepted': accepted, 'rejected': rejected}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests)
        self._answers = query_module.answer_all(
            self._index, self._cache, batch['accepted'], self._meter)

        refused = len(batch['rejected'])
        ingest.bump(self._meter, 'requests_seen', len(requests))
        ingest.bump(self._meter, 'requests_refused', refused)
        self._meter['cells'] = self._index.entries()
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        payload = HEADER + self._index.dump()
        self._meter['bytes'] = len(payload)
        return payload

    def report(self, truth=None):
        snapshot = self.snapshot()
        return report_module.build(
            self._answers, truth, self.metrics(),
            {'snapshot': snapshot, 'bytes': len(snapshot)})


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(
        answers, truth, pipe.metrics(),
        {'snapshot': snapshot, 'bytes': len(snapshot)})
    return {'answers': answers, 'report': summary,
            'snapshot': snapshot, 'bytes': len(snapshot)}
