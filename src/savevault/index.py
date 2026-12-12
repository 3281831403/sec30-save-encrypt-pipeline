"""Counters per ``(family, value)`` cell, with canonical order-independent state.

Contract
--------
``KINDS``
    The five families this index counts.
``key_of(kind, record) -> str``
    The canonical value one record contributes to ``kind`` (re-exported from
    :mod:`savevault.ingest`).
``TOP``
    Number of leading identifiers a cell keeps (six, the largest probe want).
``Index.add(record, meter=None) -> None``
    Folds one canonical record into all five family cells.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and lexicographically leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored cells and the canonical ``(kind, value)`` list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact canonical encoding of the cell table; bytes depend only on the
    counters, never on ingestion order.

The index never keeps raw records: only per-cell counts and the six smallest
slot identifiers, which is everything a probe can ask for.

Cost model
----------
Folding one record costs five ``index_ops`` units (one per family); every fourth
record adds one bookkeeping unit, so an 820-record fold costs
``5*820 + 205 = 4305`` units.
"""

from __future__ import annotations

from .ingest import (FACET_POOLS, ID_FIELD, MAX_HEAD, bump, key_of)

KINDS = tuple(FACET_POOLS)
TOP = MAX_HEAD
HEADER = b"SVI1"

#: Fixed canonical slot layout: every possible (family, value) pair.
CELLS = tuple((kind, value)
              for kind in KINDS
              for value in FACET_POOLS[kind])
_CODE = {cell: position for position, cell in enumerate(CELLS)}


def _put_varint(out, value):
    """Append ``value`` as an unsigned LEB128 varint."""
    value = int(value)
    while True:
        chunk = value & 0x7F
        value >>= 7
        if value:
            out.append(chunk | 0x80)
        else:
            out.append(chunk)
            return


def _get_varint(data, position):
    value = 0
    shift = 0
    while True:
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7


def _common_prefix(left, right):
    limit = min(len(left), len(right))
    index = 0
    while index < limit and left[index] == right[index]:
        index += 1
    return index


class Index:
    """Counters keyed by ``(family, value)`` with a bounded leading table."""

    def __init__(self):
        self._stats = {}
        # Compatibility with the original scaffold's attribute; raw records
        # are intentionally not retained (the cell table is the whole state).
        self.records = []
        self._frames = 0

    def add(self, record, meter=None):
        bump(meter, 'index_ops', len(KINDS))
        slot_id = record[ID_FIELD]
        for kind in KINDS:
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            top = cell[1]
            if len(top) < TOP or slot_id < top[-1]:
                top.append(slot_id)
                top.sort()
                del top[TOP:]
        self._frames += 1
        if self._frames % 4 == 0:
            bump(meter, 'index_ops', 1)

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {'n': 0, 'top': []}
        return {'n': int(cell[0]), 'top': list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return [cell for cell in CELLS if cell in self._stats]

    # ------------------------------------------------------------------ codec
    def dump(self, meter=None):
        """Canonical compact encoding of the present cells.

        A front-coded table of every leading slot identifier is written first;
        each cell then carries its fixed slot code, count, top length and the
        bit-packed indices of its leading identifiers into that table.  All
        ordering is canonical, so reversed or split ingestion yields identical
        bytes.
        """
        present = [cell for cell in CELLS if cell in self._stats]
        names = sorted({rid for cell in present
                        for rid in self._stats[cell][1]})
        index_of = {rid: position for position, rid in enumerate(names)}

        out = bytearray(HEADER)
        _put_varint(out, len(names))

        table = bytearray()
        previous = b''
        for rid in names:
            raw = rid.encode('utf-8')
            shared = _common_prefix(previous, raw)
            table.append(shared)
            suffix = raw[shared:]
            _put_varint(table, len(suffix))
            table.extend(suffix)
            previous = raw
        _put_varint(out, len(table))
        out.extend(table)

        width = max(1, (len(names) - 1).bit_length()) if names else 1
        out.append(width)
        _put_varint(out, len(present))

        mask = (1 << width) - 1
        for cell in present:
            count, top = self._stats[cell]
            out.append(_CODE[cell])
            _put_varint(out, count)
            _put_varint(out, len(top))
            bits = 0
            spare = 0
            for rid in top:
                value = index_of[rid] & mask
                for shift in range(width):
                    bits = (bits << 1) | ((value >> (width - 1 - shift)) & 1)
                    spare += 1
                    if spare == 8:
                        out.append(bits & 0xFF)
                        bits = 0
                        spare = 0
            if spare:
                out.append((bits << (8 - spare)) & 0xFF)
        return bytes(out)

    @classmethod
    def load(cls, data):
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError('bad index header')
        try:
            return cls._decode(bytes(data))
        except (IndexError, KeyError, ValueError, UnicodeDecodeError) as exc:
            raise ValueError('bad index payload') from exc

    @classmethod
    def _decode(cls, data):
        position = len(HEADER)
        total_names, position = _get_varint(data, position)
        table_size, position = _get_varint(data, position)
        if table_size < 0 or position + table_size > len(data):
            raise ValueError('bad name table')
        table = data[position:position + table_size]
        position += table_size

        names = []
        previous = b''
        spot = 0
        for _ in range(total_names):
            if spot >= len(table):
                raise ValueError('truncated name table')
            shared = table[spot]
            spot += 1
            size, spot = _get_varint(table, spot)
            if spot + size > len(table) or shared > len(previous):
                raise ValueError('bad name entry')
            raw = previous[:shared] + table[spot:spot + size]
            spot += size
            previous = raw
            names.append(raw.decode('utf-8'))

        if position >= len(data):
            raise ValueError('missing width')
        width = data[position]
        position += 1
        if width < 1 or width > 64:
            raise ValueError('bad bit width')
        total_cells, position = _get_varint(data, position)
        mask = (1 << width) - 1

        instance = cls()
        for _ in range(total_cells):
            code = data[position]
            position += 1
            if code >= len(CELLS):
                raise ValueError('bad cell code')
            count, position = _get_varint(data, position)
            refs, position = _get_varint(data, position)
            if refs > TOP:
                raise ValueError('too many heads')
            nbytes = (refs * width + 7) // 8
            if position + nbytes > len(data):
                raise ValueError('truncated heads')
            packed = int.from_bytes(data[position:position + nbytes], 'big')
            position += nbytes
            padding = nbytes * 8 - refs * width
            packed >>= padding
            top = []
            for step in range(refs - 1, -1, -1):
                name_index = (packed >> (step * width)) & mask
                if name_index >= len(names):
                    raise ValueError('bad name reference')
                top.append(names[name_index])
            kind, value = CELLS[code]
            instance._stats[(kind, value)] = [int(count), top]
        instance._frames = sum(cell[0] for cell in instance._stats.values()) // len(KINDS)
        return instance
