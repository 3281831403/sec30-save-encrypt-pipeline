"""Reporting: fold answers, refusals and counters into one 18-field summary.

``FIELDS`` is the frozen column order/names for this scene; a summary must
carry exactly these keys, no more and no fewer (the public checks assert the
key set equality).
"""

from __future__ import annotations

import hashlib

FIELDS = ('slots', 'sealed', 'failed', 'failed_by_reason', 'reads', 'resolved',
          'skipped', 'exact', 'exact_share', 'intake_cost', 'seal_cost',
          'read_cost', 'device_reads', 'hit', 'miss', 'cells', 'digest',
          'bytes')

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


def _count_matches(answers, truth):
    """Count answers whose ``(total, head)`` equals the independent truth."""
    if not truth:
        return 0, 0
    matched = 0
    compared = 0
    for answer in answers:
        wanted = truth.get(answer.get('rid'))
        if wanted is None:
            continue
        compared += 1
        if (int(answer['total']) == int(wanted[0])
                and list(answer['head']) == list(wanted[1])):
            matched += 1
    return matched, compared


def build(answers, truth=None, metrics=None, state=None):
    """Build the operational summary for one ingest/query cycle.

    ``state`` optionally carries ``{"snapshot": bytes, "bytes": int}``; when
    absent the byte column falls back to ``metrics["bytes"]``.
    """
    metrics = metrics or {}
    state = state or {}
    answers = list(answers or [])

    matched, compared = _count_matches(answers, truth)
    share = (float(matched) / compared) if compared else 0.0

    snapshot = state.get('snapshot') or b''
    byte_length = state.get('bytes')
    if not isinstance(byte_length, int) or byte_length <= 0:
        byte_length = int(metrics.get('bytes', len(snapshot)) or 0)
    digest = hashlib.sha256(snapshot).hexdigest() if snapshot else ''

    reasons = metrics.get('rejected_by_reason')
    if reasons is None:
        reasons = {}

    return {
        SEEN: int(metrics.get('rows_seen', 0)),
        KEPT: int(metrics.get('accepted', 0)),
        DISCARDED: int(metrics.get('rejected', 0)),
        REASONS: dict(reasons),
        PROBES: int(metrics.get('requests_seen', 0)),
        ANSWERED: len(answers),
        REFUSED: int(metrics.get('requests_refused', 0)),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get('ingest_ops', 0)),
        INDEX_COST: int(metrics.get('index_ops', 0)),
        PROBE_COST: int(metrics.get('query_ops', 0)),
        READS: int(metrics.get('index_reads', 0)),
        WARM: int(metrics.get('cache_hits', 0)),
        COLD: int(metrics.get('cache_misses', 0)),
        KEYS_FIELD: int(metrics.get('cells', 0)),
        DIGEST: digest,
        BYTES: int(byte_length),
    }
