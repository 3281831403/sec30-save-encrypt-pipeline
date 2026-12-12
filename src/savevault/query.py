"""Probe answering: cache-first cell lookups into the indexed counters.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one *validated* probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.  ``requests`` must already have
    passed :func:`savevault.ingest.read_request` validation.

Cost model (``query_ops`` / 格位)
---------------------------------
Every probe pays one base read unit.  A cache miss performs one real index
read (one extra ``query_ops`` unit plus one ``index_reads`` device read).
Every full block of twenty probes pays one bookkeeping unit.  A repeated pass
over the same batch is served entirely from the LRU cache, so its marginal
cost (``P + floor(P/20)``) is strictly below the cold pass
(``P + distinct_cells + floor(P/20)``).
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one validated probe through the cache, falling back to index."""
    kind = request['facet']
    value = request['key']
    want = int(request['want'])

    bump(meter, 'query_ops')  # one base read per probe

    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    if stat is None:
        # A miss is one genuine cell readback, counted separately so the
        # instrumented ``Index.examine`` call budget stays at one per cell.
        bump(meter, 'index_reads')
        bump(meter, 'query_ops')
        stat = index.examine(kind, value, meter)
        if cache is not None:
            cache.store(kind, value, stat, meter)

    top = list(stat.get('top', ()))
    return {
        'rid': request.get('rid'),
        'total': int(stat.get('n', 0)),
        'head': top[:want],
    }


def answer_all(index, cache, requests, meter=None):
    """Answer every validated probe in input order."""
    answers = []
    for position, request in enumerate(requests):
        answers.append(answer(index, cache, request, meter))
        if (position + 1) % 20 == 0:
            bump(meter, 'query_ops')  # one block bookkeeping unit per 20
    return answers
