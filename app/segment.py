"""Segment parsing, validation and transaction analysis for magic v2 logs.

The parser is defensive by design: a corrupt batch must never crash the
workbench.  Every structural problem is reported as a :class:`SegmentError`
with a machine-readable reason, the byte position and the batch offset.
Parsing stops at the first fatal error, mirroring Kafka recovery which
would rebuild the log up to that point.
"""

import mmap

from . import codec
from .codec import (Batch, CodecError, HEADER_SIZE, LENGTH_DELTA,
                    MAX_BATCH_BYTES,
                    SUPPORTED_COMPRESSION, CONTROL_ABORT, CONTROL_COMMIT,
                    control_marker)

# Fatal error reasons (parsing stops, process stays alive, state untouched).
REASON_TRUNCATED = "TRUNCATED_TAIL"
REASON_BAD_MAGIC = "BAD_MAGIC"
REASON_CRC = "CRC32C_MISMATCH"
REASON_OUT_OF_BOUNDS = "BATCH_OUT_OF_BOUNDS"
REASON_BAD_LENGTH = "BAD_BATCH_LENGTH"
REASON_UNSUPPORTED_COMPRESSION = "UNSUPPORTED_COMPRESSION"
REASON_BATCH_TOO_LARGE = "BATCH_TOO_LARGE"
REASON_OFFSET_REGRESSION = "OFFSET_REGRESSION"
REASON_BAD_RECORD = "MALFORMED_RECORD"
REASON_NULL_KEY = "NULL_KEY_FORBIDDEN"
REASON_BAD_CONTROL = "MALFORMED_CONTROL_BATCH"
REASON_BAD_GZIP = "GZIP_DECOMPRESSION_FAILED"
REASON_EMPTY = "EMPTY_SEGMENT"

# Non-fatal warning reasons (batch is kept but hidden from committed view).
WARN_LOW_EPOCH = "LOW_PRODUCER_EPOCH"
WARN_TXN_ABORTED = "TRANSACTION_ABORTED"
WARN_TXN_PENDING = "TRANSACTION_PENDING"
WARN_TXN_SUPERSEDED = "TRANSACTION_EPOCH_SUPERSEDED"


class SegmentError(Exception):
    def __init__(self, reason, message, *, position=None, offset=None,
                 batch_index=None):
        super().__init__(message)
        self.reason = reason
        self.message = message
        self.position = position
        self.offset = offset
        self.batch_index = batch_index

    def to_dict(self):
        return {
            "reason": self.reason,
            "message": str(self.message),
            "position": self.position,
            "offset": self.offset,
            "batch_index": self.batch_index,
        }


class Transaction:
    """A group of transactional batches plus its control marker."""

    __slots__ = ("producer_id", "producer_epoch", "first_offset",
                 "last_offset", "marker_offset", "marker_type",
                 "batch_indexes", "data_batches", "dangling_marker")

    def __init__(self, producer_id, producer_epoch, first_offset):
        self.producer_id = producer_id
        self.producer_epoch = producer_epoch
        self.first_offset = first_offset
        self.last_offset = first_offset
        self.marker_offset = None
        self.marker_type = None
        self.batch_indexes = []
        self.data_batches = []
        self.dangling_marker = False

    @property
    def state(self):
        if self.marker_type is None:
            return "PENDING"
        if self.marker_type == CONTROL_COMMIT:
            return "COMMITTED"
        return "ABORTED"

    def to_dict(self):
        return {
            "producer_id": self.producer_id,
            "producer_epoch": self.producer_epoch,
            "first_offset": self.first_offset,
            "last_offset": self.last_offset,
            "marker_offset": self.marker_offset,
            "state": self.state,
            "batch_indexes": list(self.batch_indexes),
        }


class SegmentView:
    def __init__(self, path=None, bytes_data=None):
        self.path = path
        self._mm = None
        self._fh = None
        if bytes_data is not None:
            self.buf = bytes_data
            self._owns = False
        else:
            self._fh = open(path, "rb")
            self._mm = mmap.mmap(self._fh.fileno(), 0,
                                 access=mmap.ACCESS_READ)
            self.buf = self._mm
            self._owns = True
        self.batches = []
        self.warnings = []
        self.fatal = None
        self.file_size = len(self.buf)
        self.transactions = {}
        # producer_id -> maximum epoch seen on any data batch
        self.max_epoch = {}
        # (pid, epoch) -> Transaction; a resolved group is removed from the
        # open dict but retained in transactions, so a late re-use of the
        # same epoch starts a *new* group.
        self.open_txns = {}
        # batch index -> transaction id (populated for txn/control batches)
        self.batch_txn = {}
        # batch object id -> index, so batch_state stays O(1) while Batch
        # objects themselves keep no per-batch Python int fields.
        self._index_by_id = {}
        self.parsed_bytes = 0

    def close(self):
        if self._mm is not None:
            self._mm.close()
            self._mm = None
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # ------------------------------------------------------------------
    @property
    def next_offset(self):
        if not self.batches:
            return 0
        return self.batches[-1].last_offset + 1

    def _warn(self, reason, message, batch, index):
        self.warnings.append({
            "reason": reason,
            "message": message,
            "position": batch.file_start,
            "offset": batch.base_offset,
            "batch_index": index,
        })

    def _stream_records(self, batch, index):
        """Streaming decode used by recovery validation (low peak memory)."""
        try:
            return batch.iter_records_streaming()
        except CodecError as exc:
            reason = (REASON_BAD_GZIP if "gzip decompression failed"
                      in str(exc) else REASON_BAD_RECORD)
            raise SegmentError(reason, str(exc),
                               position=batch.file_start,
                               offset=batch.base_offset,
                               batch_index=index)

    def _validate_control(self, batch, records, index):
        if batch.records_count != 1 or len(records) != 1:
            raise SegmentError(
                REASON_BAD_CONTROL,
                "control batch must contain exactly one record",
                position=batch.file_start, offset=batch.base_offset,
                batch_index=index)
        rec = records[0]
        try:
            _version, _epoch, marker = control_marker(rec)
        except CodecError as exc:
            raise SegmentError(REASON_BAD_CONTROL, str(exc),
                               position=batch.file_start,
                               offset=batch.base_offset,
                               batch_index=index)
        if marker not in (CONTROL_ABORT, CONTROL_COMMIT):
            raise SegmentError(
                REASON_BAD_CONTROL,
                "unknown control marker type %d" % marker,
                position=batch.file_start, offset=batch.base_offset,
                batch_index=index)
        return marker

    def _track_transaction(self, batch, index):
        pid = batch.producer_id
        epoch = batch.producer_epoch
        prev_max = self.max_epoch.get(pid)
        if prev_max is not None and epoch < prev_max:
            self._warn(WARN_LOW_EPOCH,
                       "producer %d epoch %d is below max epoch %d"
                       % (pid, epoch, prev_max), batch, index)
        else:
            self.max_epoch[pid] = epoch
        key = (pid, epoch)
        txn = self.open_txns.get(key)
        if txn is None:
            txn = Transaction(pid, epoch, batch.base_offset)
            self.open_txns[key] = txn
            self.transactions[id(txn)] = txn
        txn.batch_indexes.append(index)
        txn.data_batches.append(index)
        txn.last_offset = batch.last_offset
        self.batch_txn[index] = id(txn)

    def _track_marker(self, batch, marker, index):
        pid = batch.producer_id
        epoch = batch.producer_epoch
        key = (pid, epoch)
        txn = self.open_txns.pop(key, None)
        if txn is None:
            # Marker without preceding data: a dangling marker, kept as its
            # own (empty) group but never allowed to drive compaction.
            txn = Transaction(pid, epoch, batch.base_offset)
            txn.dangling_marker = True
            self.transactions[id(txn)] = txn
        txn.marker_offset = batch.base_offset
        txn.marker_type = marker
        txn.batch_indexes.append(index)
        self.batch_txn[index] = id(txn)
        if pid not in self.max_epoch or epoch > self.max_epoch[pid]:
            self.max_epoch[pid] = epoch

    def parse(self):
        buf = self.buf
        size = len(buf)
        if size == 0:
            self.fatal = SegmentError(REASON_EMPTY, "segment file is empty",
                                      position=0).to_dict()
            return self
        pos = 0
        index = 0
        try:
            while pos < size:
                if pos + HEADER_SIZE > size:
                    raise SegmentError(
                        REASON_TRUNCATED,
                        "only %d of %d header bytes present at %d"
                        % (size - pos, HEADER_SIZE, pos),
                        position=pos, batch_index=index)
                try:
                    batch = codec.read_batch_header(buf, pos)
                except CodecError as exc:
                    raise SegmentError(REASON_TRUNCATED, str(exc),
                                       position=pos, batch_index=index)
                total = batch.length + LENGTH_DELTA

                if batch.magic != codec.MAGIC_V2:
                    raise SegmentError(
                        REASON_BAD_MAGIC,
                        "magic byte is %d, only magic=2 is supported"
                        % batch.magic,
                        position=pos, offset=batch.base_offset,
                        batch_index=index)
                if total < HEADER_SIZE:
                    raise SegmentError(
                        REASON_BAD_LENGTH,
                        "declared batch length %d is smaller than header"
                        % total,
                        position=pos, offset=batch.base_offset,
                        batch_index=index)
                if pos + total > size:
                    raise SegmentError(
                        REASON_OUT_OF_BOUNDS,
                        "batch at %d declares %d bytes but only %d remain"
                        % (pos, total, size - pos),
                        position=pos, offset=batch.base_offset,
                        batch_index=index)
                if total > MAX_BATCH_BYTES:
                    raise SegmentError(
                        REASON_BATCH_TOO_LARGE,
                        "batch is %d bytes, limit is %d"
                        % (total, MAX_BATCH_BYTES),
                        position=pos, offset=batch.base_offset,
                        batch_index=index)
                if batch.compression not in SUPPORTED_COMPRESSION:
                    raise SegmentError(
                        REASON_UNSUPPORTED_COMPRESSION,
                        "compression codec %d is not supported"
                        % batch.compression,
                        position=pos, offset=batch.base_offset,
                        batch_index=index)

                if codec.expected_crc(buf[pos:pos + total]) != batch.crc:
                    raise SegmentError(
                        REASON_CRC,
                        "stored CRC32C 0x%08x does not match computed value"
                        % batch.crc,
                        position=pos, offset=batch.base_offset,
                        batch_index=index)

                if self.batches and batch.base_offset <= \
                        self.batches[-1].base_offset:
                    raise SegmentError(
                        REASON_OFFSET_REGRESSION,
                        "batch base offset %d is not greater than previous "
                        "base offset %d"
                        % (batch.base_offset,
                           self.batches[-1].base_offset),
                        position=pos, offset=batch.base_offset,
                        batch_index=index)
                if batch.last_offset_delta < 0:
                    raise SegmentError(
                        REASON_OFFSET_REGRESSION,
                        "last offset delta %d is negative"
                        % batch.last_offset_delta,
                        position=pos, offset=batch.base_offset,
                        batch_index=index)

                # Stream records for validation one at a time and never
                # retain them: the only persisted per-batch state is the
                # lightweight header view, keeping peak memory bounded.
                record_iter = self._stream_records(batch, index)
                count = 0
                first_record = None
                for rec in record_iter:
                    if first_record is None:
                        first_record = rec
                    count += 1
                    if not batch.is_control:
                        if rec.offset < batch.base_offset or \
                                rec.offset > batch.last_offset:
                            raise SegmentError(
                                REASON_OFFSET_REGRESSION,
                                "record offset %d outside batch range "
                                "[%d, %d]" % (rec.offset,
                                              batch.base_offset,
                                              batch.last_offset),
                                position=pos, offset=batch.base_offset,
                                batch_index=index)
                        if rec.key is None or len(rec.key) == 0:
                            raise SegmentError(
                                REASON_NULL_KEY,
                                "record at offset %d has a null/empty "
                                "key; the workbench requires non-empty "
                                "keys" % rec.offset,
                                position=pos, offset=rec.offset,
                                batch_index=index)
                if count != batch.records_count:
                    raise SegmentError(
                        REASON_BAD_RECORD,
                        "declared %d records but decoded %d"
                        % (batch.records_count, count),
                        position=pos, offset=batch.base_offset,
                        batch_index=index)
                if batch.is_control:
                    if first_record is None:
                        raise SegmentError(
                            REASON_BAD_CONTROL,
                            "control batch contains no record",
                            position=pos, offset=batch.base_offset,
                            batch_index=index)
                    marker = self._validate_control(
                        batch, [first_record], index)
                    self._track_marker(batch, marker, index)
                elif batch.is_transactional:
                    self._track_transaction(batch, index)
                self.batches.append(batch)
                self._index_by_id[id(batch)] = index
                pos += total
                index += 1
            self.parsed_bytes = pos
        except SegmentError as exc:
            self.fatal = exc.to_dict()
            self.parsed_bytes = pos
        self._finalize_transactions()
        return self

    def _finalize_transactions(self):
        # Any still-open group is a pending transaction.
        pass

    # ------------------------------------------------------------------
    def batch_index(self, batch):
        return self._index_by_id[id(batch)]

    def batch_state(self, batch):
        """Committed-view state for one parsed batch."""
        if batch.is_control:
            return "CONTROL"
        if not batch.is_transactional:
            return "COMMITTED"
        index = self._index_by_id[id(batch)]
        txn = self.transactions.get(self.batch_txn.get(index))
        if txn is None or txn.state == "PENDING":
            return "PENDING"
        if txn.state == "ABORTED":
            return "ABORTED"
        if self.max_epoch.get(txn.producer_id, txn.producer_epoch) > \
                txn.producer_epoch:
            return "SUPERSEDED"
        return "COMMITTED"

    def is_batch_visible(self, batch):
        return self.batch_state(batch) == "COMMITTED"

    def warning_reasons_for(self, batch):
        index = self._index_by_id[id(batch)]
        return [w["reason"] for w in self.warnings
                if w["batch_index"] == index]

    def committed_kv(self):
        """Latest visible record per key (tombstones included)."""
        latest = {}
        for batch in self.batches:
            if not self.is_batch_visible(batch):
                continue
            for rec in batch.records():
                latest[rec.key] = rec
        return sorted(latest.values(), key=lambda r: r.offset)

    def iter_records(self):
        for batch in self.batches:
            for rec in batch.records():
                yield batch, rec

    def transaction_list(self):
        return sorted(self.transactions.values(),
                      key=lambda t: (t.producer_id, t.producer_epoch,
                                     t.first_offset))

    def pending_transactions(self):
        return [t for t in self.transactions.values()
                if t.state == "PENDING"]

    def to_summary(self):
        return {
            "file_size": self.file_size,
            "parsed_bytes": self.parsed_bytes,
            "batch_count": len(self.batches),
            "next_offset": self.next_offset,
            "fatal": self.fatal,
            "warnings": self.warnings,
            "transaction_count": len(self.transactions),
        }


def open_segment(path):
    view = SegmentView(path=path)
    return view.parse()


def parse_bytes(data):
    view = SegmentView(bytes_data=bytes(data))
    return view.parse()
