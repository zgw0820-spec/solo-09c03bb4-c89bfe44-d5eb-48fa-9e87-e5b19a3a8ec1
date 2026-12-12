"""Log compaction planning and streaming export.

Safety rules implemented here:

* The compaction upper bound is the minimum of
  (a) the earliest consumer-group unread offset and
  (b) the first offset of every pending transaction or transaction whose
      data/control batches straddle that unread offset.
* Only batches fully below the upper bound are eligible.
* Aborted transactions and superseded producer epochs are removed before
  the bound; empty committed transactions are removed together with their
  COMMIT marker.
* For each key, only the highest-offset committed non-tombstone record
  survives (tombstones before the bound have already served their purpose).
* Untouched batches and the whole tail (anything from the upper bound on)
  are copied byte-for-byte.  Rewritten batches keep their base offset and
  all header fields except length / lastOffsetDelta / maxTimestamp / CRC,
  which are recomputed.
"""

import os

from .codec import build_batch
from .segment import SegmentView, SegmentError


class CompactionPlan:
    def __init__(self, view: SegmentView, earliest_unread):
        self.view = view
        self.earliest_unread = earliest_unread
        self.upper_bound = earliest_unread
        self.bound_reasons = []
        self.actions = []          # per eligible batch
        self.kept_batches = set()  # indexes copied verbatim
        self.dropped_batches = set()
        self.rewritten_batches = set()
        self.survivors_by_batch = {}
        self.dropped_keys = 0
        self.removed_tombstones = 0
        self._bound_seen = set()

    # ------------------------------------------------------------------
    def _compute_bound(self):
        view = self.view
        bound = self.earliest_unread
        for txn in view.transaction_list():
            if getattr(txn, "dangling_marker", False):
                continue
            first = txn.first_offset
            straddles = False
            if txn.state == "PENDING":
                straddles = True
                reason = "pending transaction"
            else:
                marker = txn.marker_offset
                # A resolved transaction straddles the read position when
                # its data is before it but the COMMIT/ABORT marker is at
                # or after it: consumers past the marker must still see a
                # stable log.
                if marker is not None and first < \
                        self.earliest_unread <= marker:
                    straddles = True
                    reason = "transaction straddles unread position"
            if straddles and first < bound:
                bound = first
                reason_key = (txn.producer_id, txn.producer_epoch,
                              txn.first_offset)
                if reason_key not in self._bound_seen:
                    self._bound_seen.add(reason_key)
                    self.bound_reasons.append({
                        "producer_id": txn.producer_id,
                        "producer_epoch": txn.producer_epoch,
                        "state": txn.state,
                        "first_offset": first,
                        "reason": reason,
                    })
        self.upper_bound = bound
        return bound

    def build(self):
        view = self.view
        bound = self._compute_bound()
        batches = view.batches

        # Phase 1: classify every data batch.  Decisions are collected in a
        # single map first so the keep/drop/rewrite sets stay disjoint.
        decision = {}                       # batch index -> action string
        eligible = set()
        for idx, batch in enumerate(batches):
            if batch.is_control or batch.base_offset >= bound:
                continue
            state = view.batch_state(batch)
            if state != "COMMITTED":
                decision[idx] = ("drop", state)
            else:
                eligible.add(idx)

        # Highest-offset committed non-tombstone record per key, restricted
        # to eligible (pre-bound, visible) batches.  A later tombstone for
        # the same key removes the key from the export entirely.
        latest = {}
        latest_tombstone = {}
        for idx, batch in enumerate(batches):
            if idx not in eligible:
                continue
            for rec in batch.records():
                if rec.value is None:
                    if rec.key not in latest_tombstone or \
                            rec.offset > latest_tombstone[rec.key]:
                        latest_tombstone[rec.key] = rec.offset
                elif rec.key not in latest or \
                        rec.offset > latest[rec.key].offset:
                    latest[rec.key] = rec
            # Keep only the surviving Record objects in `latest`; release
            # the per-batch decoded list to bound peak memory.
            batch.release_records()
        for key, tomb_off in latest_tombstone.items():
            if key in latest and latest[key].offset < tomb_off:
                del latest[key]
        surviving_record_ids = {(r.offset, r.key) for r in latest.values()}

        for idx, batch in enumerate(batches):
            if idx not in eligible:
                continue
            all_records = batch.records()
            survivors = [r for r in all_records
                         if (r.offset, r.key) in surviving_record_ids]
            if not survivors:
                decision[idx] = (
                    "drop", "all records superseded or tombstoned")
                self.dropped_keys += len(all_records)
                batch.release_records()
            elif len(survivors) == len(all_records):
                decision[idx] = ("keep", "all records survive")
                # Verbatim copy does not need decoded records at all.
                batch.release_records()
            else:
                decision[idx] = (
                    "rewrite",
                    "drop %d superseded/tombstone record(s)"
                    % (len(all_records) - len(survivors)))
                # Keep survivors for re-sealing; drop the full decoded list.
                self.survivors_by_batch[idx] = survivors
                self.dropped_keys += len(all_records) - len(survivors)
                batch.release_records()

        self.removed_tombstones = sum(
            1 for idx, b in enumerate(batches) if idx in eligible
            for r in b.records() if r.value is None)

        # Phase 2: control markers below the bound.  A marker survives only
        # when the transaction it closes still has a surviving data batch;
        # aborted, superseded, empty and dangling markers are removed with
        # the data.  Markers at/after the bound, like all tail batches, are
        # copied verbatim.
        for idx, batch in enumerate(batches):
            if not batch.is_control:
                continue
            if batch.base_offset >= bound:
                decision[idx] = ("keep", "tail batch (>= bound)")
                continue
            txn = view.transactions.get(view.batch_txn.get(idx))
            if txn is None or getattr(txn, "dangling_marker", False):
                decision[idx] = (
                    "drop", "dangling control marker")
                continue
            live = [i for i in txn.data_batches
                    if decision.get(i, ("drop",))[0] in
                    ("keep", "rewrite")]
            if live:
                decision[idx] = (
                    "keep", "%s marker for surviving transaction"
                    % txn.state)
            else:
                decision[idx] = (
                    "drop",
                    "transaction has no surviving data "
                    "(aborted/superseded/empty); marker removed")

        # Phase 3: every batch above the bound is an untouched tail batch.
        for idx, batch in enumerate(batches):
            decision.setdefault(
                idx,
                ("keep" if batch.base_offset >= bound else "drop",
                 "tail batch (>= bound)"))

        # Phase 4: materialize the disjoint sets and action list.
        for idx, batch in enumerate(batches):
            action, reason = decision[idx]
            self.actions.append({
                "batch_index": idx,
                "base_offset": batch.base_offset,
                "action": action,
                "reason": reason,
            })
            if action == "keep":
                self.kept_batches.add(idx)
            elif action == "rewrite":
                self.rewritten_batches.add(idx)
            else:
                self.dropped_batches.add(idx)

        self.actions.sort(key=lambda a: a["batch_index"])
        return self

    # ------------------------------------------------------------------
    def _reseal(self, batch, records):
        compression = batch.compression
        return build_batch(
            records,
            base_offset=batch.base_offset,
            compression=compression,
            producer_id=batch.producer_id,
            producer_epoch=batch.producer_epoch,
            base_sequence=batch.base_sequence,
            is_transactional=batch.is_transactional,
            is_control=batch.is_control,
            partition_leader_epoch=batch.leader_epoch,
            base_timestamp=batch.base_timestamp,
            timestamp_type=batch.timestamp_type,
            magic=batch.magic,
        )

    def export_events(self):
        """Yield the compacted output as a deterministic event stream.

        Each event is one of:

        * ``("range", file_start, length)`` — verbatim bytes copied straight
          from the source segment (untouched or tail batch);
        * ``("bytes", data)`` — a fully re-sealed batch.

        Both the file-based export (:meth:`write_export`, used by the CLI)
        and the fragment-based export (:meth:`write_fragment_export`, used by
        the server) consume this single stream, so the two paths can never
        drift apart in their compaction decisions.
        """
        view = self.view
        for idx, batch in enumerate(view.batches):
            if idx in self.rewritten_batches:
                survivors = self.survivors_by_batch[idx]
                data = self._reseal(batch, survivors)
                self.survivors_by_batch[idx] = None
                batch.release_records()
                yield ("bytes", data)
            elif idx in self.dropped_batches:
                continue
            else:
                yield ("range", batch.file_start,
                       batch.file_end - batch.file_start)

    def write_export(self, output_path):
        """Stream the compacted segment to *output_path*.

        Touched batches are re-sealed; every other batch is copied with
        ``sendfile`` (or a chunked fallback) so memory never grows with
        segment size.
        """
        view = self.view
        total_in = total_out = 0
        for batch in view.batches:
            total_in += batch.file_end - batch.file_start
        with open(output_path, "wb") as out:
            src_path = view.path
            src = None
            if src_path is not None:
                src = open(src_path, "rb")
            try:
                for event in self.export_events():
                    if event[0] == "bytes":
                        data = event[1]
                        out.write(data)
                        total_out += len(data)
                    else:
                        _kind, file_start, length = event
                        if src is not None:
                            # Copy through the same buffered writer used for
                            # rewritten batches; mixing out.write() with raw
                            # os.write() on the descriptor would reorder
                            # buffered versus direct writes.
                            _copy_range(out, src, file_start, length)
                        else:
                            out.write(view.buf[file_start:file_start + length])
                        total_out += length
            finally:
                if src is not None:
                    src.close()
            out.flush()
            os.fsync(out.fileno())
        return {
            "input_bytes": total_in,
            "output_bytes": total_out,
            "dropped_batches": sorted(self.dropped_batches),
            "rewritten_batches": sorted(self.rewritten_batches),
            "upper_bound": self.upper_bound,
        }

    def write_fragment_export(self, fragment_store, source_blob,
                              slowdown=0.0):
        """Build a fragment manifest instead of a full-size output file.

        Verbatim batches become ``range`` fragments into the pinned source
        blob (a hard link, so the large tail costs no extra disk blocks);
        re-sealed batches become small content-addressed blobs.  Consecutive
        verbatim batches are coalesced into one range so the manifest stays
        small even for a segment made of tens of thousands of batches.

        ``slowdown`` sleeps after each re-sealed blob; it exists so crash
        tests can reliably kill the process while an export is half written.

        Returns the manifest document (also suitable for JSON persistence).
        """
        import time

        from .fragments import range_fragment, blob_fragment

        fragments = []
        total_out = 0
        range_start = range_end = None

        def flush_range():
            nonlocal range_start, range_end
            if range_start is not None:
                fragments.append(range_fragment(
                    source_blob.name, range_start, range_end))
                range_start = range_end = None

        for event in self.export_events():
            if event[0] == "range":
                _kind, file_start, length = event
                file_end = file_start + length
                # Adjacent kept batches are adjacent on disk too.
                if range_start is not None and range_end == file_start:
                    range_end = file_end
                else:
                    flush_range()
                    range_start, range_end = file_start, file_end
                total_out += length
            else:
                flush_range()
                data = event[1]
                blob = fragment_store.add_data(data)
                fragments.append(blob_fragment(blob))
                total_out += len(data)
                if slowdown:
                    time.sleep(slowdown)
        flush_range()
        return {
            "source_blob": source_blob.name,
            "fragments": fragments,
            "logical_size": total_out,
            "upper_bound": self.upper_bound,
            "stats": {
                "input_bytes": sum(b.file_end - b.file_start
                                   for b in self.view.batches),
                "output_bytes": total_out,
                "dropped_batches": sorted(self.dropped_batches),
                "rewritten_batches": sorted(self.rewritten_batches),
            },
        }

    def to_dict(self):
        return {
            "earliest_unread": self.earliest_unread,
            "upper_bound": self.upper_bound,
            "bound_reasons": self.bound_reasons,
            "actions": self.actions,
            "dropped_key_records": self.dropped_keys,
            "removed_tombstones": self.removed_tombstones,
            "kept_batch_indexes": sorted(self.kept_batches),
            "dropped_batch_indexes": sorted(self.dropped_batches),
            "rewritten_batch_indexes": sorted(self.rewritten_batches),
        }


def _copy_range(dst, src, offset, count):
    """Copy *count* bytes from *src* at *offset* into buffered writer *dst*.

    Both files are Python file objects, so every write goes through the
    same buffering layer and ordering stays deterministic.  Peak memory is
    one 1 MiB chunk regardless of segment size.
    """
    src.seek(offset, os.SEEK_SET)
    remaining = count
    while remaining:
        chunk = src.read(min(remaining, 1024 * 1024))
        if not chunk:
            raise OSError("unexpected EOF during segment copy")
        dst.write(chunk)
        remaining -= len(chunk)


def plan_compaction(view, earliest_unread):
    if view.fatal is not None:
        raise SegmentError(view.fatal["reason"],
                           "cannot compact a segment with a fatal parse "
                           "error", position=view.fatal.get("position"))
    if earliest_unread < 0:
        raise ValueError("earliest unread offset must be >= 0")
    return CompactionPlan(view, earliest_unread).build()
