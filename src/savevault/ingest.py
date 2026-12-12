"""Intake for the 存档加密 (save-slot encryption) pipeline.

Records are encrypted archive-slot events.  A raw record is accepted only when
every schema field is present and well formed; textual families are canonical
(trimmed and lower-cased) and validated against the fixed value pools, while
numeric fields must be real integers inside their published ranges.

Contract
--------
``SCHEMA``
    Record fields, in order: (slot, region, state, pages, epoch, quota).
``FACETS``
    The five queryable families: (region, state, pageb, epochb, shiftb).
``normalize_record(raw, meter=None) -> dict``
    Strictly validated, canonical record with the keys in :data:`SCHEMA`.
``normalize_request(raw, meter=None) -> dict``
    Strictly validated, canonical probe with ``rid``, ``facet``, ``key``
    and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the readable items and the refusals, keeping the
    position and the reason of every refusal.

Cost model
----------
Every schema field that is read costs one ``ingest_ops`` unit (the bump is
charged before the field is validated, so a refused row pays for the fields
processed up to and including the failing one).  The index fold is priced
separately in :mod:`savevault.index`.
"""

from __future__ import annotations

SCHEMA = ('slot', 'region', 'state', 'pages', 'epoch', 'quota')
FACETS = ('region', 'state', 'pageb', 'epochb', 'shiftb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'slot'

#: Names of the two textual record fields (kept for the documented contract).
WORDS = ('region', 'state')
NUMBERS = ('pages', 'epoch', 'quota')

#: Canonical value pools for the two word/code families.
REGION_VALUES = ('useast', 'euwest', 'apsg', 'cn1', 'sa1')
STATE_VALUES = ('sealed', 'rotated', 'broken')
REGION_SET = frozenset(REGION_VALUES)
STATE_SET = frozenset(STATE_VALUES)

#: All five queryable families and their canonical key pools (20 cells).
FACET_POOLS = {
    'region': REGION_VALUES,
    'state': STATE_VALUES,
    'pageb': ('p0', 'p1', 'p2', 'p3'),
    'epochb': ('e0', 'e1', 'e2', 'e3'),
    'shiftb': ('h0', 'h1', 'h2', 'h3'),
}

#: Banded families: source expression, ascending edges, bucket codes.  The
#: comparison is strictly ``value < edge``, matching the scene generator.
BAND_RULES = {
    'pageb': ('pages', (2, 5, 8), ('p0', 'p1', 'p2', 'p3')),
    'epochb': ('epoch', (3, 6, 8), ('e0', 'e1', 'e2', 'e3')),
    'shiftb': ('|pages-epoch|', (1, 4, 7), ('h0', 'h1', 'h2', 'h3')),
}

RANGES = {
    'pages': (0, 9),
    'epoch': (0, 9),
    'quota': (1, 64),
}

_PUNCTUATION = set("!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~")


class Rejected(ValueError):
    """Raised when a raw 存档加密 record or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def band(value, edges, codes):
    """Code of ``value`` in one banded family (strict edge comparison)."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def source_value(source, record):
    """Evaluate a BAND_RULES source expression against a canonical record."""
    if source.startswith('|'):
        left, right = source.strip('|').split('-')
        return abs(int(record[left]) - int(record[right]))
    return int(record[source])


def key_of(facet, record):
    """Canonical value one canonical record contributes to ``facet``."""
    rule = BAND_RULES.get(facet)
    if rule is None:
        return record[facet]
    source, edges, codes = rule
    return band(source_value(source, record), edges, codes)


def _clean_word(value, field, allowed):
    """Canonicalize a region/state word and enforce its fixed vocabulary."""
    if not isinstance(value, str):
        raise Rejected('bad:' + field)
    text = value.strip().lower()
    if not text or any(ch in _PUNCTUATION for ch in text):
        raise Rejected('bad:' + field)
    if text not in allowed:
        raise Rejected('bad:' + field)
    return text


def _clean_number(value, field):
    """Strict integer reader: booleans and numeric text are refused."""
    if type(value) is not int:
        raise Rejected('type:' + field)
    low, high = RANGES[field]
    if value < low or value > high:
        raise Rejected('range:' + field)
    return value


def normalize_record(raw, meter=None):
    """Copy one raw record into a validated canonical record.

    Charges one ``ingest_ops`` unit per schema field as it is read.  Raises
    :class:`Rejected` with a stable, non-empty reason on the first bad field.
    """
    if not isinstance(raw, dict):
        bump(meter, 'ingest_ops', len(SCHEMA))
        raise Rejected('not-a-mapping')

    out = {}
    for name in SCHEMA:
        bump(meter, 'ingest_ops')
        if name not in raw:
            raise Rejected('missing:' + name)
        value = raw[name]
        if name == ID_FIELD:
            out[name] = _clean_id_value(value)
        elif name == 'region':
            out[name] = _clean_word(value, name, REGION_SET)
        elif name == 'state':
            out[name] = _clean_word(value, name, STATE_SET)
        else:
            out[name] = _clean_number(value, name)
    return out


def _clean_id_value(value):
    """Validate a slot value already known to be present."""
    if not isinstance(value, str):
        raise Rejected('bad:' + ID_FIELD)
    text = value.strip()
    if not text or len(text) > MAX_ID:
        raise Rejected('bad:' + ID_FIELD)
    if any(ch.isspace() for ch in text):
        raise Rejected('bad:' + ID_FIELD)
    return text


def read_request(raw, seen_rids=None):
    """Validate one raw probe, optionally enforcing unique rids in a batch."""
    if not isinstance(raw, dict):
        raise Rejected('not-a-mapping')

    rid = raw.get('rid')
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected('bad:rid')
    rid = rid.strip()
    if seen_rids is not None:
        if rid in seen_rids:
            raise Rejected('dup:rid')
        seen_rids.add(rid)

    facet = raw.get('facet')
    if not isinstance(facet, str):
        raise Rejected('bad:facet')
    facet = facet.strip().lower()
    if facet not in FACET_POOLS:
        raise Rejected('bad:facet')

    key = raw.get('key')
    if not isinstance(key, str):
        raise Rejected('bad:key')
    key = key.strip().lower()
    if key not in FACET_POOLS[facet]:
        raise Rejected('bad:key')

    want = raw.get('want')
    if type(want) is not int:  # bool is not a valid want either
        raise Rejected('bad:want')
    if want < 1 or want > MAX_HEAD:
        raise Rejected('range:want')

    return {'rid': rid, 'facet': facet, 'key': key, 'want': want}


def normalize_request(raw, meter=None):
    """Validate one raw probe; kept for the documented public contract."""
    return read_request(raw)


def ingest_batch(rows, meter=None):
    """Read a batch of records, splitting accepted and rejected items."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({'index': position, 'reason': str(exc)})
    return {'accepted': accepted, 'rejected': rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, refusing malformed and duplicated rids."""
    accepted = []
    rejected = []
    seen_rids = set()
    for position, raw in enumerate(requests):
        try:
            accepted.append(read_request(raw, seen_rids))
        except Rejected as exc:
            rejected.append({'index': position, 'reason': str(exc)})
    return {'accepted': accepted, 'rejected': rejected}
