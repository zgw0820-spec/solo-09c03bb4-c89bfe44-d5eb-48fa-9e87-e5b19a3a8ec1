"""CRC32C (Castagnoli) in pure Python.

Kafka magic v2 record batches store a CRC32C checksum covering the batch
bytes after the 4-byte crc field (i.e. starting at byte 21 of the batch).
The reference polynomial is 0x1EDC6F41 (reflected 0x82F63B78).

A table-driven implementation is fast enough for the segment sizes handled
by this workbench (the hard limit is 8 MiB per batch).
"""

_POLY = 0x82F63B78
_MASK = 0xFFFFFFFF


def _build_table():
    table = []
    for i in range(256):
        crc = i
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ _POLY
            else:
                crc >>= 1
        table.append(crc & _MASK)
    return table


_TABLE = _build_table()

# Prefer a hardware/vectorized implementation when the optional module is
# present; the pure-Python table version is always available as fallback so
# the workbench has no hard third-party dependency.
try:  # pragma: no cover - environment dependent
    from google_crc32c import value as _ext_crc32c  # type: ignore

    def crc32c(data, crc: int = 0) -> int:
        if crc == 0:
            return _ext_crc32c(data)
        # Extend path is rare here; fall back to the table implementation.
        return _crc32c_py(data, crc)
except Exception:  # pragma: no cover
    def crc32c(data, crc: int = 0) -> int:
        return _crc32c_py(data, crc)


def _crc32c_py(data, crc: int = 0) -> int:
    """Return the CRC32C of *data*, continuing from *crc* when given."""
    crc ^= _MASK
    table = _TABLE
    # Bind locals and iterate a view: for mmap/bytes this avoids building
    # an intermediate byte list on every call.
    view = memoryview(data)
    for b in view:
        crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc ^ _MASK
