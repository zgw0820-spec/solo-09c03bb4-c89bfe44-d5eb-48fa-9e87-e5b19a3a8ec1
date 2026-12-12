"""End-to-end and unit tests for the segment workbench.

Run with:  python3 -m unittest discover -s tests -v
"""

import gzip
import io
import json
import os
import shutil
import struct
import sys
import tempfile
import threading
import time
import tracemalloc
import unittest
import urllib.request
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import codec, samples as sample_mod
from app.codec import (Record, build_batch, decode_records, encode_record,
                       encode_varint, decode_varint, crc32c,
                       COMPRESSION_GZIP, COMPRESSION_NONE,
                       CONTROL_COMMIT, CONTROL_ABORT,
                       expected_crc, HEADER_SIZE, make_control_record,
                       control_marker)
from app.segment import (parse_bytes, SegmentError, REASON_BAD_MAGIC,
                         REASON_CRC, REASON_OUT_OF_BOUNDS,
                         REASON_OFFSET_REGRESSION, REASON_BAD_CONTROL,
                         REASON_TRUNCATED, REASON_BAD_GZIP,
                         WARN_LOW_EPOCH)
from app.compaction import plan_compaction
from app.server import build_server


# ---------------------------------------------------------------------------
# Low-level codec
# ---------------------------------------------------------------------------

class CodecTests(unittest.TestCase):
    def test_varint_roundtrip(self):
        for v in [0, 1, -1, 63, 64, -64, 123456, -123456,
                  2 ** 40, -(2 ** 40)]:
            self.assertEqual(decode_varint(encode_varint(v), 0),
                             (v, len(encode_varint(v))))

    def test_crc32c_known_vector(self):
        # RFC 3720-style check vector for CRC32C.
        self.assertEqual(crc32c(b"123456789"), 0xE3069283)

    def test_record_roundtrip_plain_and_gzip(self):
        recs = [
            Record(10, 1000, b"alpha", b"one",
                   headers=[("h1", b"v1"), ("h2", None)]),
            Record(11, 1005, b"beta", None),  # tombstone
            Record(12, 1009, b"gamma", b"\x00\x01\x02binary"),
        ]
        for compression in (COMPRESSION_NONE, COMPRESSION_GZIP):
            raw = build_batch(recs, base_offset=10,
                              compression=compression)
            view = parse_bytes(raw)
            self.assertIsNone(view.fatal, view.fatal)
            batch = view.batches[0]
            self.assertEqual(batch.base_offset, 10)
            self.assertEqual(batch.last_offset, 12)
            self.assertEqual(batch.compression, compression)
            decoded = batch.records()
            self.assertEqual([r.offset for r in decoded], [10, 11, 12])
            self.assertTrue(decoded[1].is_tombstone)
            self.assertEqual(decoded[0].headers[0], ("h1", b"v1"))
            self.assertEqual(batch.crc, expected_crc(raw))
            self.assertEqual(batch.crc,
                             struct.unpack_from(">I", raw, 17)[0])

    def test_reseal_preserves_offsets_and_fields(self):
        recs = [Record(50, 900, b"k", b"v1"),
                Record(51, 901, b"k2", b"v2")]
        raw = build_batch(recs, base_offset=50,
                          compression=COMPRESSION_GZIP,
                          producer_id=7, producer_epoch=3, base_sequence=9,
                          is_transactional=True)
        view = parse_bytes(raw)
        batch = view.batches[0]
        survivors = batch.records()[:1]
        from app.compaction import CompactionPlan
        plan = CompactionPlan(view, 100)
        resealed = plan._reseal(batch, survivors)
        view2 = parse_bytes(resealed)
        b2 = view2.batches[0]
        self.assertIsNone(view2.fatal)
        self.assertEqual(b2.base_offset, 50)
        self.assertEqual(b2.last_offset, 50)
        self.assertEqual(b2.producer_id, 7)
        self.assertEqual(b2.producer_epoch, 3)
        self.assertEqual(b2.base_sequence, 9)
        self.assertTrue(b2.is_transactional)
        self.assertEqual(b2.compression, COMPRESSION_GZIP)
        self.assertEqual(b2.records()[0].key, b"k")


# ---------------------------------------------------------------------------
# Sample segments and validation behavior
# ---------------------------------------------------------------------------

class SampleValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.blobs = {name: builder()
                     for name, _t, _d, builder in sample_mod.SAMPLES}

    def test_good_segment_is_clean(self):
        view = parse_bytes(self.blobs["good-interleaved"])
        self.assertIsNone(view.fatal, view.fatal)
        self.assertEqual(len(view.batches), 13)
        # Visible keys: color=red, shape=hexagon, temp=hot,
        # taste tombstone hidden value but latest is tombstone.
        kv = {r.key: r for r in view.committed_kv()}
        self.assertEqual(kv[b"color"].value, b"red")
        self.assertEqual(kv[b"shape"].value, b"hexagon")
        self.assertEqual(kv[b"temp"].value, b"hot")
        self.assertIsNone(kv[b"taste"].value)  # tombstone retained in view
        self.assertNotIn(b"order", kv)         # pending txn invisible
        # Aborted producer 200 record invisible.
        self.assertNotIn(7, [r.offset for r in kv.values()])

    def test_transaction_states(self):
        view = parse_bytes(self.blobs["good-interleaved"])
        txns = {(t.producer_id, t.producer_epoch): t
                for t in view.transaction_list()}
        self.assertEqual(txns[(100, 0)].state, "COMMITTED")
        self.assertEqual(txns[(100, 1)].state, "COMMITTED")
        self.assertEqual(txns[(200, 1)].state, "ABORTED")
        self.assertEqual(txns[(300, 2)].state, "PENDING")
        # Epoch 0 of producer 100 is superseded by epoch 1.
        states = {i: view.batch_state(b)
                  for i, b in enumerate(view.batches)}
        epoch0_batches = [(i, b) for i, b in enumerate(view.batches)
                          if b.producer_id == 100
                          and b.producer_epoch == 0 and not b.is_control]
        self.assertTrue(all(view.batch_state(b) == "SUPERSEDED"
                            for _i, b in epoch0_batches))
        # The late re-use of epoch 0 (after epoch 1 was seen) carries the
        # non-fatal low-epoch warning; the first epoch-0 batch does not.
        late_i, late = next((i, b) for i, b in epoch0_batches if i >= 10)
        self.assertIn(WARN_LOW_EPOCH, view.warning_reasons_for(late))
        early_i, early = next((i, b) for i, b in epoch0_batches if i < 10)
        self.assertEqual(view.warning_reasons_for(early), [])
        pending_batch = next(b for b in view.batches
                             if b.producer_id == 300 and
                             not b.is_control)
        self.assertEqual(view.batch_state(pending_batch), "PENDING")

    def _expect_fatal(self, name, reason):
        view = parse_bytes(self.blobs[name])
        self.assertIsNotNone(view.fatal, name)
        self.assertEqual(view.fatal["reason"], reason, name)
        # Process stays alive: previously valid batches still parsed.
        return view

    def test_bad_magic(self):
        view = self._expect_fatal("bad-magic", REASON_BAD_MAGIC)
        self.assertEqual(view.fatal["batch_index"], 0)

    def test_bad_crc_keeps_first_batch(self):
        view = self._expect_fatal("bad-crc", REASON_CRC)
        self.assertEqual(view.fatal["batch_index"], 1)
        self.assertEqual(len(view.batches), 1)

    def test_out_of_bounds(self):
        self._expect_fatal("out-of-bounds", REASON_OUT_OF_BOUNDS)

    def test_offset_regression(self):
        self._expect_fatal("offset-regression",
                           REASON_OFFSET_REGRESSION)

    def test_bad_control(self):
        view = self._expect_fatal("bad-control", REASON_BAD_CONTROL)
        self.assertEqual(len(view.batches), 1)

    def test_truncated_tail(self):
        view = self._expect_fatal("truncated-tail", REASON_TRUNCATED)
        # Two complete batches survive.
        self.assertEqual(len(view.batches), 2)

    def test_bad_gzip_payload(self):
        self._expect_fatal("bad-gzip", REASON_BAD_GZIP)

    def test_null_key_rejected(self):
        raw = build_batch([Record(0, 0, b"", b"x")])
        view = parse_bytes(raw)
        self.assertIsNotNone(view.fatal)
        self.assertEqual(view.fatal["reason"], "NULL_KEY_FORBIDDEN")

    def test_oversized_batch_rejected(self):
        big = b"x" * (8 * 1024 * 1024 + 10)
        raw = build_batch([Record(0, 0, b"k", big)])
        view = parse_bytes(raw)
        self.assertEqual(view.fatal["reason"], "BATCH_TOO_LARGE")


# ---------------------------------------------------------------------------
# Compaction semantics
# ---------------------------------------------------------------------------

class CompactionTests(unittest.TestCase):
    def setUp(self):
        self.good = sample_mod.build_good_segment()
        self.view = parse_bytes(self.good)

    def test_bound_limited_by_pending_transaction(self):
        # Pending txn (pid 300) starts at offset 14.
        plan = plan_compaction(self.view, 16).build()
        self.assertEqual(plan.upper_bound, 14)
        self.assertTrue(any(r["state"] == "PENDING"
                            for r in plan.bound_reasons))

    def test_bound_limited_by_straddling_txn(self):
        # Producer 100 epoch1: data 11-12, marker at 13. Unread 13
        # straddles the marker.
        plan = plan_compaction(self.view, 13).build()
        self.assertEqual(plan.upper_bound, 11)

    def test_aborted_and_superseded_removed_before_bound(self):
        plan = plan_compaction(self.view, 14).build()
        dropped = plan.dropped_batches
        # Aborted pid200 data (index 4) and marker (index 5).
        self.assertIn(4, dropped)
        self.assertIn(5, dropped)
        # Superseded pid100 epoch0 data (index 2) and its commit (index 3):
        # no surviving data -> marker removed together with the data.
        self.assertIn(2, dropped)
        self.assertIn(3, dropped)

    def test_key_dedup_keeps_highest_committed_non_tombstone(self):
        plan = plan_compaction(self.view, 14).build()
        # color records at 0,2,10 -> only offset 10 survives.
        survivors = []
        for idx, recs in plan.survivors_by_batch.items():
            survivors.extend(recs)
        color = [r for r in survivors if r.key == b"color"]
        self.assertEqual(len(color), 1)
        self.assertEqual(color[0].offset, 10)
        # taste tombstone at 9 never survives export.
        self.assertTrue(all(r.key != b"taste" for r in survivors))
        self.assertGreaterEqual(plan.removed_tombstones, 1)

    def test_empty_txn_commit_marker_removed_together(self):
        view = parse_bytes(sample_mod.build_empty_txn_segment())
        plan = plan_compaction(view, 4).build()
        # Txn data (index 1) and its COMMIT marker (index 2) both dropped.
        self.assertIn(1, plan.dropped_batches)
        marker = next(b for b in view.batches if b.is_control)
        marker_idx = view.batch_index(marker)
        self.assertIn(marker_idx, plan.dropped_batches)
        self.assertNotIn(marker_idx, plan.kept_batches)

    def test_untouched_and_tail_batches_keep_original_bytes(self):
        plan = plan_compaction(self.view, 14).build()
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "out.log")
            stats = plan.write_export(out)
            raw_out = open(out, "rb").read()
        # Tail batches (base offset at/above the bound) are verbatim.
        for batch in self.view.batches:
            if batch.base_offset >= plan.upper_bound:
                needle = self.good[batch.file_start:batch.file_end]
                self.assertIn(needle, raw_out)
        # Pre-bound batches marked KEEP must also be byte-identical; batches
        # marked REWRITE must not appear with their original bytes.
        for idx in plan.kept_batches:
            b = self.view.batches[idx]
            if b.base_offset >= plan.upper_bound:
                continue
            needle = self.good[b.file_start:b.file_end]
            self.assertIn(needle, raw_out)
        for idx in plan.rewritten_batches:
            b = self.view.batches[idx]
            needle = self.good[b.file_start:b.file_end]
            self.assertNotIn(needle, raw_out)
        self.assertEqual(stats["upper_bound"], 14)

    def test_reimport_consistency_and_visibility(self):
        plan = plan_compaction(self.view, 14).build()
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "out.log")
            plan.write_export(out)
            reimported = parse_bytes(open(out, "rb").read())
        self.assertIsNone(reimported.fatal, reimported.fatal)
        # Batch base offsets must stay strictly increasing in physical
        # file order (regression guard for the writer-ordering bug).
        base_offsets = [b.base_offset for b in reimported.batches]
        self.assertEqual(base_offsets, sorted(set(base_offsets)))
        # Every surviving record must still be visible after re-import.
        kv_before = {r.key: r.value
                     for r in self.view.committed_kv()
                     if r.offset < 14 and r.value is not None}
        kv_after = {r.key: r.value for r in reimported.committed_kv()}
        for key, value in kv_before.items():
            self.assertEqual(kv_after.get(key), value, key)
        # Record offsets are preserved (no renumbering) and sorted.
        offsets_after = [r.offset for b in reimported.batches
                         for r in b.records()]
        self.assertEqual(offsets_after, sorted(offsets_after))

    def test_rewritten_batch_keeps_physical_order(self):
        # Unread 16 forces the pending txn bound to 14 and produces a
        # rewritten batch (index 6) interleaved with verbatim batches.
        plan = plan_compaction(self.view, 16).build()
        self.assertTrue(plan.rewritten_batches)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "out.log")
            plan.write_export(out)
            reimported = parse_bytes(open(out, "rb").read())
        self.assertIsNone(reimported.fatal, reimported.fatal)
        base_offsets = [b.base_offset for b in reimported.batches]
        self.assertEqual(base_offsets, sorted(base_offsets))
        self.assertEqual(len(base_offsets), len(set(base_offsets)))

    def test_noop_compaction_is_byte_identical(self):
        # Unread at 0: upper bound 0, everything is tail.
        plan = plan_compaction(self.view, 0).build()
        self.assertEqual(plan.upper_bound, 0)
        with tempfile.TemporaryDirectory() as td:
            out = os.path.join(td, "out.log")
            plan.write_export(out)
            self.assertEqual(open(out, "rb").read(), self.good)


# ---------------------------------------------------------------------------
# HTTP server: upload, mounts, groups, jobs, download resilience
# ---------------------------------------------------------------------------

class ServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wb-test-")
        cls.data_dir = os.path.join(cls.tmp, "data")
        cls.sample_dir = os.path.join(cls.tmp, "samples")
        cls.server = build_server(
            "127.0.0.1", 0, cls.data_dir, cls.sample_dir)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(
            target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:%d" % cls.port

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.store.shutdown()
        cls.server.server_close()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _req(self, path, method="GET", body=None, headers=None):
        h = headers or {}
        data = None
        if body is not None and not isinstance(body, (bytes, bytearray)):
            data = json.dumps(body).encode()
            h.setdefault("Content-Type", "application/json")
        else:
            data = body
        req = urllib.request.Request(self.base + path, data=data,
                                     method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.headers, e.read()

    def test_01_health_samples_and_mount(self):
        status, _, raw = self._req("/api/health")
        self.assertEqual(status, 200)
        status, _, raw = self._req("/api/samples")
        self.assertEqual(status, 200)
        self.assertGreaterEqual(json.loads(raw)["samples"].__len__(), 9)
        status, _, raw = self._req(
            "/api/samples/good-interleaved/mount", "POST", {})
        self.assertEqual(status, 201)
        self.mount_id = json.loads(raw)["id"]

    def test_02_batches_kv_transactions(self):
        self.test_01_health_samples_and_mount()
        mid = self.mount_id
        for sub in ("", "/batches", "/kv", "/transactions"):
            status, _, raw = self._req("/api/mounts/%s%s" % (mid, sub))
            self.assertEqual(status, 200, raw)
        status, _, raw = self._req("/api/mounts/%s/kv" % mid)
        self.assertTrue(json.loads(raw)["committed"])

    def test_03_bad_sample_mount_reports_fatal_but_lives(self):
        status, _, raw = self._req("/api/samples/bad-crc/mount", "POST",
                                   {})
        self.assertEqual(status, 201)  # mount succeeds, error is inside
        payload = json.loads(raw)
        self.assertEqual(payload["summary"]["fatal"]["reason"],
                         REASON_CRC)
        status, _, _ = self._req("/api/health")
        self.assertEqual(status, 200)

    def test_04_group_offset_and_compaction_job(self):
        self.test_01_health_samples_and_mount()
        mid = self.mount_id
        status, _, raw = self._req(
            "/api/mounts/%s/groups/default" % mid, "PUT", {"offset": 14})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["offset"], 14)
        status, _, raw = self._req(
            "/api/mounts/%s/compact" % mid, "POST", {"group": "default"})
        self.assertEqual(status, 201)
        job = json.loads(raw)
        self.assertEqual(job["status"], "DONE")
        self.assertEqual(job["upper_bound"], 14)
        self.job_id = job["id"]
        # Download full and a Range.
        status, headers, raw = self._req(
            "/api/jobs/%s/download" % self.job_id)
        self.assertEqual(status, 200)
        full = raw
        status, headers, raw = self._req(
            "/api/jobs/%s/download" % self.job_id,
            headers={"Range": "bytes=10-19"})
        self.assertEqual(status, 206)
        self.assertEqual(raw, full[10:20])
        self.assertEqual(headers["Content-Range"].split("/")[1],
                         str(len(full)))

    def test_05_download_survives_unmount_and_offset_change(self):
        self.test_04_group_offset_and_compaction_job()
        path = "/api/jobs/%s/download" % self.job_id
        # Begin a slow-ish download, then unmount and edit offsets.
        req = urllib.request.Request(self.base + path)
        resp = urllib.request.urlopen(req, timeout=10)
        first = resp.read(64)
        self.assertEqual(len(first), 64)
        status, _, _ = self._req(
            "/api/mounts/%s/groups/default" % self.mount_id, "PUT",
            {"offset": 5})
        self.assertEqual(status, 200)
        status, _, _ = self._req("/api/mounts/%s" % self.mount_id,
                                 "DELETE")
        self.assertEqual(status, 200)
        rest = resp.read()
        resp.close()
        # Job file remains available and identical.
        status, _, raw = self._req(path)
        self.assertEqual(status, 200)
        self.assertEqual(first + rest, raw)

    def test_06_upload_multipart(self):
        blob = sample_mod.build_good_segment()
        boundary = "wb-boundary-123"
        body = (
            ("--%s\r\n" % boundary).encode()
            + b'Content-Disposition: form-data; name="file"; '
              b'filename="mylog.log"\r\n'
            b"Content-Type: application/octet-stream\r\n\r\n"
            + blob + ("\r\n--%s--\r\n" % boundary).encode())
        status, _, raw = self._req(
            "/api/uploads", "POST", body,
            {"Content-Type": "multipart/form-data; boundary=%s"
             % boundary})
        self.assertEqual(status, 201, raw)
        payload = json.loads(raw)
        self.assertEqual(payload["summary"]["batch_count"], 13)


# ---------------------------------------------------------------------------
# Memory growth on a 32 MiB segment
# ---------------------------------------------------------------------------

class MemoryTests(unittest.TestCase):
    def test_32mib_segment_memory_growth_under_16mib(self):
        # Build ~32 MiB of small batches (mmap-backed when on disk).
        with tempfile.TemporaryDirectory() as td:
            path = os.path.join(td, "big.log")
            with open(path, "wb") as fh:
                offset = 0
                while fh.tell() < 32 * 1024 * 1024:
                    recs = [Record(offset + i, 1000 + offset + i,
                                   b"key-%d" % (offset + i),
                                   b"v" * 200)
                            for i in range(16)]
                    fh.write(build_batch(recs, base_offset=offset))
                    offset += 16
            size = os.path.getsize(path)
            self.assertGreaterEqual(size, 32 * 1024 * 1024)

            from app.segment import open_segment
            tracemalloc.start()
            base_current, base_peak = tracemalloc.get_traced_memory()
            view = open_segment(path)
            cur, peak = tracemalloc.get_traced_memory()
            growth = peak - base_peak
            # Also run a compaction plan + export while measuring.
            plan = plan_compaction(view, 0).build()
            out = os.path.join(td, "out.log")
            plan.write_export(out)
            cur2, peak2 = tracemalloc.get_traced_memory()
            growth_total = peak2 - base_peak
            tracemalloc.stop()
            view.close()
        self.assertIsNone(view.fatal)
        self.assertLess(growth, 16 * 1024 * 1024,
                        "parse growth %d bytes" % growth)
        self.assertLess(growth_total, 16 * 1024 * 1024,
                        "parse+compact growth %d bytes" % growth_total)


if __name__ == "__main__":
    unittest.main(verbosity=2)
