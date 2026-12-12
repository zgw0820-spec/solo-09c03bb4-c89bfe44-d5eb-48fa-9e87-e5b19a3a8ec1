"""Kafka magic v2 (RecordBatch / DefaultRecord) encoder and decoder.

Only the compression codecs required by the workbench are supported:
none (0) and gzip (2). Every encoded/decoded batch keeps the on-disk
layout used by Kafka log segments:

    baseOffset        int64
    batchLength       int32   (total batch size minus these 12 bytes)
    partitionLeaderEpoch int32
    magic             int8    (always 2 here)
    crc               uint32  (CRC32C of bytes 21..end)
    attributes        int16
    lastOffsetDelta   int32
    baseTimestamp     int64
    maxTimestamp      int64
    producerId        int64
    producerEpoch     int16
    baseSequence      int32
    recordsCount      int32
    records...
"""

import gzip
import io
import struct

from .crc32c import crc32c

MAGIC_V2 = 2

HEADER_SIZE = 61
# batchLength excludes the 12-byte baseOffset/batchLength prefix.
LENGTH_DELTA = 12

COMPRESSION_NONE = 0
COMPRESSION_GZIP = 2
SUPPORTED_COMPRESSION = (COMPRESSION_NONE, COMPRESSION_GZIP)
MAX_BATCH_BYTES = 8 * 1024 * 1024

ATTR_COMPRESSION_MASK = 0x07
ATTR_TIMESTAMP_TYPE_MASK = 0x08
ATTR_TRANSACTIONAL_MASK = 0x10
ATTR_CONTROL_MASK = 0x20

NO_PRODUCER_ID = -1
NO_PRODUCER_EPOCH = -1
NO_SEQUENCE = -1

CONTROL_ABORT = 0
CONTROL_COMMIT = 1


class CodecError(Exception):
    """Raised on an undecodable varint, record or batch payload."""


# ---------------------------------------------------------------------------
# Zig-zag variable length integers
# ---------------------------------------------------------------------------

def encode_zigzag(value: int) -> int:
    return (value << 1) ^ (value >> 63)


def decode_zigzag(n: int) -> int:
    return (n >> 1) ^ -(n & 1)


def encode_varint(value: int, signed: bool = True) -> bytes:
    """Encode *value*.

    Kafka writes most scalar lengths with zig-zag varints; record-level
    attributes use an *unsigned* varint.
    """
    if signed:
        value = encode_zigzag(value)
    out = bytearray()
    while (value & ~0x7F) != 0:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value & 0x7F)
    return bytes(out)


def decode_varint(buf, pos: int, signed: bool = True):
    result = 0
    shift = 0
    while True:
        if pos >= len(buf):
            raise CodecError("truncated varint")
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            break
        shift += 7
        if shift > 63:
            raise CodecError("varint too long")
    if signed:
        result = decode_zigzag(result)
    return result, pos


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------

class Record:
    __slots__ = ("offset", "timestamp", "key", "value", "headers",
                 "attributes")

    def __init__(self, offset, timestamp, key, value, headers=(),
                 attributes=0):
        self.offset = offset
        self.timestamp = timestamp
        self.key = key
        self.value = value
        # list of (header_key:str, header_value:bytes|None)
        self.headers = list(headers)
        self.attributes = attributes

    @property
    def is_tombstone(self):
        return self.key is not None and self.value is None


def _encode_bytes(value):
    if value is None:
        return encode_varint(-1)
    return encode_varint(len(value)) + value


def encode_record(record: Record, base_offset: int,
                  base_timestamp: int) -> bytes:
    offset_delta = record.offset - base_offset
    timestamp_delta = record.timestamp - base_timestamp
    body = bytearray()
    body.append(record.attributes & 0xFF)
    body += encode_varint(timestamp_delta)
    body += encode_varint(offset_delta)
    body += _encode_bytes(record.key)
    body += _encode_bytes(record.value)
    body += encode_varint(len(record.headers))
    for hkey, hvalue in record.headers:
        hkey_b = hkey.encode("utf-8")
        body += encode_varint(len(hkey_b)) + hkey_b
        body += _encode_bytes(hvalue)
    return encode_varint(len(body)) + bytes(body)


def iter_records(payload, base_offset: int, base_timestamp: int,
                 count: int):
    """Stream records one at a time without retaining the whole batch.

    Used during recovery validation so peak memory stays bounded by the
    size of a single record rather than the whole segment.
    """
    pos = 0
    for _ in range(count):
        length, pos = decode_varint(payload, pos)
        if length < 0 or pos + length > len(payload):
            raise CodecError("record length exceeds batch payload")
        end = pos + length
        attributes = payload[pos]
        p = pos + 1
        ts_delta, p = decode_varint(payload, p)
        off_delta, p = decode_varint(payload, p)
        key_len, p = decode_varint(payload, p)
        if key_len == -1:
            key = None
        elif key_len < 0 or p + key_len > end:
            raise CodecError("invalid record key length")
        else:
            key = bytes(payload[p:p + key_len])
            p += key_len
        val_len, p = decode_varint(payload, p)
        if val_len == -1:
            value = None
        elif val_len < 0 or p + val_len > end:
            raise CodecError("invalid record value length")
        else:
            value = bytes(payload[p:p + val_len])
            p += val_len
        header_count, p = decode_varint(payload, p)
        if header_count < 0:
            raise CodecError("invalid record header count")
        headers = []
        for _h in range(header_count):
            hk_len, p = decode_varint(payload, p)
            if hk_len < 0 or p + hk_len > end:
                raise CodecError("invalid header key length")
            hkey = bytes(payload[p:p + hk_len]).decode("utf-8")
            p += hk_len
            hv_len, p = decode_varint(payload, p)
            if hv_len == -1:
                hvalue = None
            elif hv_len < 0 or p + hv_len > end:
                raise CodecError("invalid header value length")
            else:
                hvalue = bytes(payload[p:p + hv_len])
                p += hv_len
            headers.append((hkey, hvalue))
        if p != end:
            raise CodecError("record has %d trailing bytes" % (end - p))
        pos = end
        yield Record(base_offset + off_delta,
                     base_timestamp + ts_delta, key, value,
                     headers, attributes)
    if pos != len(payload):
        raise CodecError("batch payload has %d trailing bytes"
                         % (len(payload) - pos))


def decode_records(payload, base_offset: int, base_timestamp: int,
                   count: int):
    return list(iter_records(payload, base_offset, base_timestamp, count))


# ---------------------------------------------------------------------------
# Batches
# ---------------------------------------------------------------------------

class Batch:
    """A lightweight, zero-copy view of one batch inside a segment buffer.

    Header scalars are read on demand from the backing buffer (an mmap or
    bytes object) rather than stored as Python ints, so a segment made of
    tens of thousands of small batches only keeps three integers per
    batch.  Records are never retained: call :meth:`records` when needed
    and the payload is read straight from the backing storage.
    """

    __slots__ = ("file_start", "file_end", "_buf", "_records")

    def __init__(self, buf, file_start, file_end):
        self._buf = buf
        self.file_start = file_start
        self.file_end = file_end
        self._records = None

    # -- header scalars, read straight from the backing buffer -----------
    @property
    def base_offset(self):
        return _HEADER_PREFIX.unpack_from(self._buf, self.file_start)[0]

    @property
    def length(self):
        return _HEADER_PREFIX.unpack_from(self._buf, self.file_start)[1]

    @property
    def leader_epoch(self):
        return _HEADER_PREFIX.unpack_from(self._buf, self.file_start)[2]

    @property
    def magic(self):
        return self._buf[self.file_start + 16]

    @property
    def crc(self):
        return struct.unpack_from(">I", self._buf,
                                  self.file_start + 17)[0]

    @property
    def attributes(self):
        return _HEADER_TAIL.unpack_from(self._buf,
                                        self.file_start + 21)[0]

    @property
    def last_offset_delta(self):
        return _HEADER_TAIL.unpack_from(self._buf,
                                        self.file_start + 21)[1]

    @property
    def base_timestamp(self):
        return _HEADER_TAIL.unpack_from(self._buf,
                                        self.file_start + 21)[2]

    @property
    def max_timestamp(self):
        return _HEADER_TAIL.unpack_from(self._buf,
                                        self.file_start + 21)[3]

    @property
    def producer_id(self):
        return _HEADER_TAIL.unpack_from(self._buf,
                                        self.file_start + 21)[4]

    @property
    def producer_epoch(self):
        return _HEADER_TAIL.unpack_from(self._buf,
                                        self.file_start + 21)[5]

    @property
    def base_sequence(self):
        return _HEADER_TAIL.unpack_from(self._buf,
                                        self.file_start + 21)[6]

    @property
    def records_count(self):
        return _HEADER_TAIL.unpack_from(self._buf,
                                        self.file_start + 21)[7]

    @property
    def last_offset(self):
        return self.base_offset + self.last_offset_delta

    @property
    def compression(self):
        return self.attributes & ATTR_COMPRESSION_MASK

    @property
    def is_transactional(self):
        return bool(self.attributes & ATTR_TRANSACTIONAL_MASK)

    @property
    def is_control(self):
        return bool(self.attributes & ATTR_CONTROL_MASK)

    @property
    def timestamp_type(self):
        return 1 if self.attributes & ATTR_TIMESTAMP_TYPE_MASK else 0

    @property
    def raw_bytes(self):
        """The exact on-disk bytes for this batch."""
        return bytes(self._buf[self.file_start:self.file_end])

    def payload_bytes(self):
        return bytes(self._buf[self.file_start + HEADER_SIZE:
                               self.file_end])

    def decompressed_payload(self):
        payload = self.payload_bytes()
        if self.compression == COMPRESSION_GZIP:
            try:
                return gzip.decompress(payload)
            except Exception as exc:
                # gzip/zlib surface corruption as OSError, EOFError or
                # zlib.error; normalize all of them to a CodecError.
                raise CodecError("gzip decompression failed: %s" % exc)
        return payload

    def records(self):
        if self._records is None:
            payload = self.decompressed_payload()
            self._records = list(iter_records(
                payload, self.base_offset, self.base_timestamp,
                self.records_count))
        return self._records

    def iter_records_streaming(self):
        """Yield records without caching them (recovery/validation path)."""
        payload = self.decompressed_payload()
        return iter_records(payload, self.base_offset,
                            self.base_timestamp, self.records_count)

    def release_records(self):
        """Drop any cached decoded records (memory hygiene for big logs)."""
        self._records = None


_HEADER_PREFIX = struct.Struct(">qii")      # baseOffset, length, leaderEpoch
_HEADER_TAIL = struct.Struct(">h i q q q h i i")
# attributes(h), lastOffsetDelta(i), baseTimestamp(q), maxTimestamp(q),
# producerId(q), producerEpoch(h), baseSequence(i), recordsCount(i)


def _pack_header_fields(*, base_offset, length, leader_epoch, magic, crc,
                        attributes, last_offset_delta, base_timestamp,
                        max_timestamp, producer_id, producer_epoch,
                        base_sequence, records_count):
    out = bytearray()
    out += _HEADER_PREFIX.pack(base_offset, length, leader_epoch)
    out.append(magic)
    out += struct.pack(">I", crc)
    out += _HEADER_TAIL.pack(attributes, last_offset_delta,
                             base_timestamp, max_timestamp,
                             producer_id, producer_epoch,
                             base_sequence, records_count)
    return bytes(out)


def read_batch_header(buf, start: int) -> Batch:
    """Parse just the 61-byte header; *buf* must contain the full batch."""
    if start + HEADER_SIZE > len(buf):
        raise CodecError("truncated batch header")
    length = _HEADER_PREFIX.unpack_from(buf, start)[1]
    total = length + LENGTH_DELTA
    return Batch(buf, start, start + total)


def read_batch(buf, start: int) -> Batch:
    """Parse a full batch (header + payload) from *buf* at *start*."""
    batch = read_batch_header(buf, start)
    total = batch.length + LENGTH_DELTA
    if total < HEADER_SIZE:
        raise CodecError("batch length %d smaller than header" % total)
    if start + total > len(buf):
        raise CodecError("batch extends past end of segment")
    return batch


def expected_crc(raw) -> int:
    """CRC32C of a serialized batch, computed over bytes 21..end.

    Accepts a bytes-like object (including memoryview / mmap slices).
    """
    return crc32c(raw[21:])


def make_control_record(marker_type: int, coordinator_epoch: int =0,
                        metadata: bytes = b"", offset: int = 0,
                        timestamp: int = 0) -> Record:
    # Control record key: version (int8) only. Value: coordinator epoch
    # (int16) followed by marker metadata.
    key = bytes([0])
    value = struct.pack(">h", coordinator_epoch) + metadata + \
        struct.pack(">B", marker_type)
    return Record(offset, timestamp, key, value)


def control_marker(record: Record):
    """Return (version, coordinator_epoch, marker_type) for a control rec."""
    if record.key is None or len(record.key) != 1:
        raise CodecError("malformed control record key")
    version = record.key[0]
    if record.value is None or len(record.value) < 3:
        raise CodecError("malformed control record value")
    coordinator_epoch = struct.unpack_from(">h", record.value, 0)[0]
    marker_type = record.value[-1]
    return version, coordinator_epoch, marker_type


def build_batch(records, *, base_offset=None, compression=COMPRESSION_NONE,
                producer_id=NO_PRODUCER_ID,
                producer_epoch=NO_PRODUCER_EPOCH,
                base_sequence=NO_SEQUENCE,
                is_transactional=False, is_control=False,
                partition_leader_epoch=0, base_timestamp=None,
                max_timestamp=None, timestamp_type=0,
                magic=MAGIC_V2) -> bytes:
    """Serialize magic v2 records into a complete on-disk batch."""
    if compression not in SUPPORTED_COMPRESSION:
        raise CodecError("unsupported compression codec %d" % compression)
    if not records:
        raise CodecError("a batch must contain at least one record")
    if base_offset is None:
        base_offset = records[0].offset
    if base_timestamp is None:
        base_timestamp = records[0].timestamp
    if max_timestamp is None:
        max_timestamp = max(r.timestamp for r in records)

    body = bytearray()
    last_delta = 0
    for record in records:
        last_delta = record.offset - base_offset
        if last_delta < 0:
            raise CodecError("record offset below batch base offset")
        body += encode_record(record, base_offset, base_timestamp)
    payload = bytes(body)
    if compression == COMPRESSION_GZIP:
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
            gz.write(payload)
        payload = buf.getvalue()

    attributes = (compression & ATTR_COMPRESSION_MASK)
    if timestamp_type:
        attributes |= ATTR_TIMESTAMP_TYPE_MASK
    if is_transactional:
        attributes |= ATTR_TRANSACTIONAL_MASK
    if is_control:
        attributes |= ATTR_CONTROL_MASK

    length = HEADER_SIZE - LENGTH_DELTA + len(payload)
    # Pack once with a placeholder CRC to compute the real CRC32C.
    header = _pack_header_fields(
        base_offset=base_offset, length=length,
        leader_epoch=partition_leader_epoch, magic=magic, crc=0,
        attributes=attributes, last_offset_delta=last_delta,
        base_timestamp=base_timestamp, max_timestamp=max_timestamp,
        producer_id=producer_id, producer_epoch=producer_epoch,
        base_sequence=base_sequence, records_count=len(records))
    crc = crc32c(header[21:] + payload)
    header = _pack_header_fields(
        base_offset=base_offset, length=length,
        leader_epoch=partition_leader_epoch, magic=magic, crc=crc,
        attributes=attributes, last_offset_delta=last_delta,
        base_timestamp=base_timestamp, max_timestamp=max_timestamp,
        producer_id=producer_id, producer_epoch=producer_epoch,
        base_sequence=base_sequence, records_count=len(records))
    return header + payload
