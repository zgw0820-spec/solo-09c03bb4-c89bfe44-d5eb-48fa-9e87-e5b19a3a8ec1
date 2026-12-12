"""End-to-end and unit tests for the segment workbench.

Run with:  python3 -m unittest discover -s tests -v
"""

import gzip
import io
import json
import os
import shutil
import signal
import struct
import subprocess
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
from app.fragments import ManifestReader
from app.store import Store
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

    def _wait_job(self, job_id, timeout=30.0):
        """Poll until a background compaction job reaches a final state."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            status, _, raw = self._req("/api/jobs/%s" % job_id)
            self.assertEqual(status, 200)
            payload = json.loads(raw)
            if payload["status"] in ("DONE", "FAILED", "INTERRUPTED"):
                return payload
            time.sleep(0.02)
        raise AssertionError("job %s did not finish in %ss"
                             % (job_id, timeout))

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
        created = json.loads(raw)
        self.assertEqual(created["status"], "RUNNING")
        job = self._wait_job(created["id"])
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
# Fragment-store compaction: disk budget, Range, concurrency, crash recovery
# ---------------------------------------------------------------------------

SEG_BATCH_RECORDS = 1800
SEG_BATCH_VALUE = 560
SEG_BATCHES = 32


def build_large_segment():
    """~32 MiB, 32 batches of ~1 MiB; the last 30 batches form a ~31 MiB
    verbatim tail under the tested compaction bounds."""
    parts = []
    base = 0
    for idx in range(SEG_BATCHES):
        recs = [
            Record(base + i, 1000 + base + i,
                   ("key-%04d" % ((base + i) % 400)).encode(),
                   b"v" * SEG_BATCH_VALUE)
            for i in range(SEG_BATCH_RECORDS)
        ]
        parts.append(build_batch(recs, base_offset=base))
        base += SEG_BATCH_RECORDS
    return b"".join(parts)


def _free_bytes(path):
    return os.statvfs(path).f_bavail * os.statvfs(path).f_frsize


def _dir_bytes(path):
    """Allocated blocks (hard links counted once) under *path*."""
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            full = os.path.join(root, name)
            try:
                total += os.stat(full).st_blocks * 512
            except OSError:
                pass
    return total


class FragmentExportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wb-frag-")
        cls.data_dir = os.path.join(cls.tmp, "data")
        cls.sample_dir = os.path.join(cls.tmp, "samples")
        cls.server = build_server(
            "127.0.0.1", 0, cls.data_dir, cls.sample_dir)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(
            target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:%d" % cls.port
        # Build and upload the ~32 MiB segment once for the whole class.
        cls.blob = build_large_segment()
        # The scenario segment is a ~32 MiB .log (kept just under the cap so
        # the no-op export, which is byte-identical, also stays <= 32 MiB).
        assert 31 * 1024 * 1024 <= len(cls.blob) <= 32 * 1024 * 1024, \
            len(cls.blob)
        cls.mount_id = cls._upload(cls.blob, "large.log")

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.store.shutdown()
        cls.server.server_close()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    @classmethod
    def _req(cls, path, method="GET", body=None, headers=None, raw=None):
        h = dict(headers or {})
        data = None
        if raw is not None:
            data = raw
        elif body is not None:
            data = json.dumps(body).encode()
            h.setdefault("Content-Type", "application/json")
        req = urllib.request.Request(cls.base + path, data=data,
                                     method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read()

    @classmethod
    def _upload(cls, blob, filename):
        boundary = "frag-boundary"
        body = (
            ("--%s\r\n" % boundary).encode()
            + b'Content-Disposition: form-data; name="file"; filename="%s"\r\n'
              % filename.encode()
            + b"Content-Type: application/octet-stream\r\n\r\n"
            + blob + ("\r\n--%s--\r\n" % boundary).encode())
        status, _, raw = cls._req(
            "/api/uploads", "POST",
            headers={"Content-Type":
                     "multipart/form-data; boundary=%s" % boundary},
            raw=body)
        assert status == 201, raw
        return json.loads(raw)["id"]

    @classmethod
    def _wait(cls, job_id, timeout=120.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            status, _, raw = cls._req("/api/jobs/%s" % job_id)
            payload = json.loads(raw)
            if payload["status"] in ("DONE", "FAILED", "INTERRUPTED"):
                return payload
            time.sleep(0.03)
        raise AssertionError("job %s never finished" % job_id)

    @classmethod
    def _compact(cls, group, offset):
        cls._req("/api/mounts/%s/groups/%s" % (cls.mount_id, group),
                 "PUT", {"offset": offset})
        status, _, raw = cls._req(
            "/api/mounts/%s/compact" % cls.mount_id, "POST",
            {"group": group})
        assert status == 201, raw
        return json.loads(raw)["id"]

    def test_01_three_exports_share_the_verbatim_tail_under_4mib(self):
        # Baseline: mount complete, no exports yet.
        baseline = _dir_bytes(self.data_dir)
        free_before = _free_bytes(self.data_dir)
        peak_extra = 0
        stop = threading.Event()

        def monitor():
            nonlocal peak_extra
            base_free = free_before
            while not stop.is_set():
                used = base_free - _free_bytes(self.data_dir)
                peak_extra = max(peak_extra, used)
                time.sleep(0.005)

        watcher = threading.Thread(target=monitor, daemon=True)
        watcher.start()
        try:
            # Three consumer groups at different read positions -> three
            # distinct compaction results, each keeping the last 30 batches
            # (~31 MiB) byte-for-byte.
            jobs = []
            offsets = {
                "g1": 2 * SEG_BATCH_RECORDS,
                "g2": 1 * SEG_BATCH_RECORDS,
                "g3": 0,
            }
            for group, offset in offsets.items():
                jobs.append((group, self._compact(group, offset)))
            results = [(g, self._wait(j)) for g, j in jobs]
        finally:
            stop.set()
            watcher.join(timeout=2)

        for group, payload in results:
            self.assertEqual(payload["status"], "DONE", payload)
            # No export can exceed the source segment (and hence 32 MiB).
            self.assertLessEqual(payload["size"], len(self.blob))
            self.assertLessEqual(payload["size"], 32 * 1024 * 1024)
        sizes = [p["size"] for _g, p in results]
        self.assertEqual(len(set(sizes)), 3,
                         "the three compaction results must differ in size")

        # The ~31 MiB tail is pinned once (hard link) and costs nothing extra.
        final_extra = _dir_bytes(self.data_dir) - baseline
        self.assertLess(final_extra, 4 * 1024 * 1024,
                        "steady-state extra usage %d bytes" % final_extra)
        # Peak, including temp files while the third export was being built.
        self.assertLess(peak_extra, 4 * 1024 * 1024,
                        "peak extra usage %d bytes" % peak_extra)

        # Every output reconstructs to a valid segment, preserves the whole
        # tail verbatim, and obeys the 32 MiB size cap.
        view = parse_bytes(self.blob)
        for group, payload in results:
            _status, _h, downloaded = self._req(
                "/api/jobs/%s/download" % payload["id"])
            self.assertEqual(len(downloaded), payload["size"])
            reimported = parse_bytes(downloaded)
            self.assertIsNone(reimported.fatal, reimported.fatal)
            base_offsets = [b.base_offset for b in reimported.batches]
            self.assertEqual(base_offsets, sorted(set(base_offsets)))
            # The last 30 source batches must appear byte-for-byte and in
            # order at the end of every export.
            tail_batches = view.batches[-30:]
            position = len(downloaded)
            for batch in reversed(tail_batches):
                needle = self.blob[batch.file_start:batch.file_end]
                position -= len(needle)
                self.assertEqual(downloaded[position:position + len(needle)],
                                 needle)
            self.assertEqual(position + sum(
                b.file_end - b.file_start for b in tail_batches),
                len(downloaded))

    def test_02_range_requests_are_byte_identical_across_fragments(self):
        job_id = self._compact("range", 2 * SEG_BATCH_RECORDS)
        payload = self._wait(job_id)
        self.assertEqual(payload["status"], "DONE")
        _st, _h, full = self._req("/api/jobs/%s/download" % job_id)
        # Find the logical boundary between the re-sealed prefix and the
        # first verbatim range fragment.
        store = self.server.store.fragments
        manifest = store.read_manifest(job_id)
        boundary = 0
        saw_both = {"blob": 0, "range": 0}
        for frag in manifest["fragments"]:
            saw_both[frag["type"]] += 1
        self.assertGreaterEqual(saw_both["blob"], 1)
        self.assertGreaterEqual(saw_both["range"], 1)
        # Cumulative end of every fragment, including the cross-type seam.
        cumulative = []
        total = 0
        for frag in manifest["fragments"]:
            total += frag["length"]
            cumulative.append(total)
        for point in cumulative[:-1]:
            for lo, hi in ((point - 50, point + 50),
                           (point - 1, point + 1),
                           (point, point + 100),
                           (0, min(200, len(full) - 1))):
                lo = max(lo, 0)
                hi = min(hi, len(full) - 1)
                if lo > hi:
                    continue
                status, headers, chunk = self._req(
                    "/api/jobs/%s/download" % job_id,
                    headers={"Range": "bytes=%d-%d" % (lo, hi)})
                self.assertEqual(status, 206, (lo, hi))
                self.assertEqual(chunk, full[lo:hi + 1], (lo, hi))
                self.assertEqual(
                    headers["Content-Range"],
                    "bytes %d-%d/%d" % (lo, hi, len(full)))

    def test_03_earlier_exports_keep_serving_while_third_is_building(self):
        j1 = self._wait(self._compact("c1", 2 * SEG_BATCH_RECORDS))["id"]
        j2 = self._wait(self._compact("c2", 1 * SEG_BATCH_RECORDS))["id"]
        # A deliberately slow third export, run with per-batch sleeps so it
        # is guaranteed to still be in flight while we read the first two.
        old_sleep = os.environ.get("WORKBENCH_RESEAL_SLEEP")
        os.environ["WORKBENCH_RESEAL_SLEEP"] = "0.2"
        try:
            j3 = self._compact("c3", 0)
            # Give the worker time to enter its re-seal loop.
            deadline = time.time() + 10
            while time.time() < deadline:
                _st, _h, raw = self._req("/api/jobs/%s" % j3)
                if json.loads(raw)["status"] == "RUNNING":
                    break
                time.sleep(0.02)
            _st, _h, state = self._req("/api/jobs/%s" % j3)
            self.assertEqual(json.loads(state)["status"], "RUNNING")
            for jid in (j1, j2):
                _st, _h, full = self._req(
                    "/api/jobs/%s/download" % jid)
                status, _h, chunk = self._req(
                    "/api/jobs/%s/download" % jid,
                    headers={"Range": "bytes=128-1023"})
                self.assertEqual(status, 206)
                self.assertEqual(chunk, full[128:1024])
        finally:
            if old_sleep is None:
                os.environ.pop("WORKBENCH_RESEAL_SLEEP", None)
            else:
                os.environ["WORKBENCH_RESEAL_SLEEP"] = old_sleep
        self.assertEqual(self._wait(j3)["status"], "DONE")

    def test_04_done_job_survives_unmount_via_original_link(self):
        group = "unmount-g"
        job_id = self._compact(group, 1 * SEG_BATCH_RECORDS)
        payload = self._wait(job_id)
        self.assertEqual(payload["status"], "DONE")
        _st, _h, before = self._req(
            "/api/jobs/%s/download" % job_id)
        status, _, _ = self._req(
            "/api/mounts/%s" % self.mount_id, "DELETE")
        self.assertEqual(status, 200)
        # The mount entry is gone, but the pinned blob keeps the job alive.
        status, _h, after = self._req(
            "/api/jobs/%s/download" % job_id)
        self.assertEqual(status, 200)
        self.assertEqual(after, before)
        status, _h, chunk = self._req(
            "/api/jobs/%s/download" % job_id,
            headers={"Range": "bytes=4096-8191"})
        self.assertEqual(status, 206)
        self.assertEqual(chunk, before[4096:8192])


class FragmentRecoveryTests(unittest.TestCase):
    """Crash/restart semantics driven through a fresh Store on the same
    on-disk fragment directory."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wb-rec-")
        self.data_dir = os.path.join(self.tmp, "data")
        self.blob = build_large_segment()
        self.staged = os.path.join(self.tmp, "large.log")
        with open(self.staged, "wb") as fh:
            fh.write(self.blob)
        # A fixed mount id: re-mounting after a "restart" reproduces the
        # production workflow (sample/upload re-mount) while job metadata
        # persists independently in the fragment directory.
        self.mount_id = "m-recovery"
        store = Store(self.data_dir)
        self.mount = store.mount_from_path(
            self.staged, "large.log", mount_id=self.mount_id)
        store.shutdown()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _store(self):
        store = Store(self.data_dir)
        if store.get_mount(self.mount_id) is None:
            store.mount_from_path(self.staged, "large.log",
                                  mount_id=self.mount_id)
        return store

    def test_done_manifests_reload_as_done_after_restart(self):
        store = self._store()
        try:
            job = store.create_compaction_job(self.mount.id, "default")
            self._join(store, job)
            self.assertEqual(job.status, "DONE")
            document = store.fragments.read_manifest(job.id)
            expected = ManifestReader(store.fragments, document).read_all()
        finally:
            store.shutdown()
        # Simulate a full process restart: a brand new registry on the same
        # data directory.  The mount itself does not need to come back.
        store2 = self._store()
        try:
            reloaded = store2.get_job(job.id)
            self.assertIsNotNone(reloaded)
            self.assertEqual(reloaded.status, "DONE")
            document2 = store2.fragments.read_manifest(job.id)
            again = ManifestReader(store2.fragments, document2).read_all()
            self.assertEqual(again, expected)
        finally:
            store2.shutdown()

    def test_interrupted_half_job_is_not_downloadable_across_restarts(self):
        # Build a job, then remove its manifest (simulating a hard stop
        # before the atomic publication) while the RUNNING metadata remains.
        store = self._store()
        try:
            job = store.create_compaction_job(self.mount.id, "default")
            self._join(store, job)
            self.assertEqual(job.status, "DONE")
            os.remove(store.fragments.manifest_path(job.id))
            # Tamper the metadata back to a pre-publication RUNNING state.
            job.status = "RUNNING"
            store._persist_job(job)
        finally:
            store.shutdown()

        for restart in range(2):  # "multiple restarts"
            store = self._store()
            try:
                recovered = store.get_job(job.id)
                self.assertIsNotNone(recovered)
                self.assertEqual(recovered.status, "INTERRUPTED")
                self.assertIsNone(store.fragments.read_manifest(job.id))
            finally:
                store.shutdown()

        # A previously finished job in the same directory still downloads.
        store = self._store()
        try:
            good = store.create_compaction_job(self.mount.id, "default")
            self._join(store, good)
            self.assertEqual(good.status, "DONE")
            doc = store.fragments.read_manifest(good.id)
            self.assertEqual(
                len(ManifestReader(store.fragments, doc).read_all()),
                good.size)
        finally:
            store.shutdown()

    def test_manifest_published_without_metadata_is_committed_on_restart(self):
        store = self._store()
        try:
            job = store.create_compaction_job(self.mount.id, "default")
            self._join(store, job)
            # Crash window: manifest renamed, metadata update not yet done.
            os.remove(store._meta_path(job.id))
        finally:
            store.shutdown()
        store2 = self._store()
        try:
            recovered = store2.get_job(job.id)
            self.assertEqual(recovered.status, "DONE")
            self.assertEqual(recovered.size, job.size)
        finally:
            store2.shutdown()

    def _join(self, store, job, timeout=120.0):
        thread = job.thread
        if thread is not None:
            thread.join(timeout=timeout)
            self.assertFalse(thread.is_alive(), "compaction worker hung")


class GzipBoundaryRangeTests(unittest.TestCase):
    """Range correctness across a re-sealed gzip batch and verbatim tail."""

    def test_range_crosses_resealed_gzip_and_verbatim_tail(self):
        tmp = tempfile.mkdtemp(prefix="wb-gz-")
        try:
            data_dir = os.path.join(tmp, "data")
            sample_dir = os.path.join(tmp, "samples")
            server = build_server("127.0.0.1", 0, data_dir, sample_dir)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever,
                                      daemon=True)
            thread.start()
            base = "http://127.0.0.1:%d" % port

            def req(path, method="GET", body=None, headers=None):
                h = dict(headers or {})
                payload = json.dumps(body).encode() if body else None
                if payload:
                    h["Content-Type"] = "application/json"
                r = urllib.request.Request(base + path, data=payload,
                                           method=method, headers=h)
                try:
                    with urllib.request.urlopen(r, timeout=15) as resp:
                        return resp.status, dict(resp.headers), resp.read()
                except urllib.error.HTTPError as e:
                    return e.code, dict(e.headers), e.read()

            try:
                st, _, raw = req(
                    "/api/samples/good-interleaved/mount", "POST", {})
                self.assertEqual(st, 201)
                mid = json.loads(raw)["id"]
                # Unread 16 -> bound 14: batch index 6 (plain, holds the
                # color@10 update) is rewritten, gzip batch 10 is tail.
                req("/api/mounts/%s/groups/default" % mid, "PUT",
                    {"offset": 16})
                st, _, raw = req("/api/mounts/%s/compact" % mid, "POST",
                                 {"group": "default"})
                jid = json.loads(raw)["id"]
                deadline = time.time() + 15
                while True:
                    st, _, raw = req("/api/jobs/%s" % jid)
                    payload = json.loads(raw)
                    if payload["status"] in ("DONE", "FAILED"):
                        break
                    self.assertLess(time.time(), deadline)
                    time.sleep(0.02)
                self.assertEqual(payload["status"], "DONE")
                st, _h, full = req("/api/jobs/%s/download" % jid)
                self.assertEqual(st, 200)
                manifest = server.store.fragments.read_manifest(jid)
                kinds = [f["type"] for f in manifest["fragments"]]
                self.assertIn("blob", kinds)
                self.assertIn("range", kinds)
                total = 0
                for frag in manifest["fragments"][:-1]:
                    total += frag["length"]
                    for lo, hi in ((total - 32, total + 31),
                                   (total - 1, total),
                                   (total, total + 63)):
                        lo = max(lo, 0)
                        st, _h, chunk = req(
                            "/api/jobs/%s/download" % jid,
                            headers={"Range": "bytes=%d-%d" % (lo, hi)})
                        self.assertEqual(st, 206)
                        self.assertEqual(chunk, full[lo:hi + 1])
            finally:
                server.shutdown()
                server.store.shutdown()
                server.server_close()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------------------
# True process-level hard kill, then multiple restarts
# ---------------------------------------------------------------------------

class HardKillRestartTests(unittest.TestCase):
    """Kill the real server process with SIGKILL while an export is half
    written, restart it repeatedly against the same volume, and verify:

    * previously DONE jobs keep downloading byte-identically;
    * the interrupted half-job is never downloadable;
    * no temp/publish artifacts survive the restarts.
    """

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wb-kill-")
        self.data_dir = os.path.join(self.tmp, "data")
        self.sample_dir = os.path.join(self.tmp, "samples")
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.sample_dir, exist_ok=True)
        self.blob = build_large_segment()
        self.driver = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "crash_server.py")
        self.proc = None
        self.base = None

    def tearDown(self):
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait(timeout=10)
            for stream in (self.proc.stdout, self.proc.stderr):
                try:
                    stream.close()
                except OSError:
                    pass
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _start(self, reseal_sleep=None):
        env = dict(os.environ)
        env["PYTHONPATH"] = os.path.dirname(
            os.path.dirname(os.path.abspath(__file__)))
        if reseal_sleep is not None:
            env["WORKBENCH_RESEAL_SLEEP"] = str(reseal_sleep)
        elif "WORKBENCH_RESEAL_SLEEP" in env:
            del env["WORKBENCH_RESEAL_SLEEP"]
        self.proc = subprocess.Popen(
            [sys.executable, "-I", self.driver, self.data_dir,
             self.sample_dir],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True)
        line = self.proc.stdout.readline()
        self.assertTrue(line.startswith("PORT="),
                        "server did not start: %r" % line)
        port = int(line.strip().split("=", 1)[1])
        self.base = "http://127.0.0.1:%d" % port
        # Wait for health.
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(self.base + "/api/health",
                                            timeout=2) as resp:
                    if resp.status == 200:
                        return
            except (urllib.error.URLError, ConnectionError):
                time.sleep(0.1)
        self.fail("server never became healthy")

    def _stop_hard(self):
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(timeout=15)
        self.proc = None

    def _req(self, path, method="GET", body=None, headers=None):
        h = dict(headers or {})
        data = json.dumps(body).encode() if body is not None else None
        if data:
            h["Content-Type"] = "application/json"
        req = urllib.request.Request(self.base + path, data=data,
                                     method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read()

    def _upload(self):
        boundary = "kill-boundary"
        body = (
            ("--%s\r\n" % boundary).encode()
            + b'Content-Disposition: form-data; name="file"; '
              b'filename="large.log"\r\n'
            b"Content-Type: application/octet-stream\r\n\r\n"
            + self.blob + ("\r\n--%s--\r\n" % boundary).encode())
        req = urllib.request.Request(
            self.base + "/api/uploads", data=body, method="POST",
            headers={"Content-Type":
                     "multipart/form-data; boundary=%s" % boundary})
        with urllib.request.urlopen(req, timeout=60) as resp:
            self.assertEqual(resp.status, 201)
            return json.loads(resp.read())["id"]

    def _wait_status(self, job_id, expected, timeout=120.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            status, _, raw = self._req("/api/jobs/%s" % job_id)
            payload = json.loads(raw)
            if payload["status"] == expected:
                return payload
            time.sleep(0.05)
        raise AssertionError("job %s never reached %s" % (job_id, expected))

    def test_hard_kill_during_third_export_and_two_restarts(self):
        # --- first process: two finished exports -------------------------
        self._start()
        mid = self._upload()
        done_ids = []
        done_bytes = []
        for group, offset in (("g1", 2 * SEG_BATCH_RECORDS),
                              ("g2", 1 * SEG_BATCH_RECORDS)):
            self._req("/api/mounts/%s/groups/%s" % (mid, group),
                      "PUT", {"offset": offset})
            status, _, raw = self._req(
                "/api/mounts/%s/compact" % mid, "POST",
                {"group": group})
            self.assertEqual(status, 201)
            job_id = json.loads(raw)["id"]
            payload = self._wait_status(job_id, "DONE")
            done_ids.append(job_id)
            status, _h, content = self._req(
                "/api/jobs/%s/download" % job_id)
            self.assertEqual(status, 200)
            self.assertEqual(len(content), payload["size"])
            done_bytes.append(content)

        # --- slow third export, killed halfway ---------------------------
        self._stop_hard()
        self._start(reseal_sleep=0.25)
        # Re-mount after the restart (mounts are process-local).
        mid = self._upload()
        # An unread position four batches in gives four re-sealed batches,
        # each gated by the test sleep, so a reliable kill window exists.
        self._req("/api/mounts/%s/groups/g3" % mid, "PUT",
                  {"offset": 4 * SEG_BATCH_RECORDS})
        status, _, raw = self._req(
            "/api/mounts/%s/compact" % mid, "POST", {"group": "g3"})
        self.assertEqual(status, 201)
        half_id = json.loads(raw)["id"]
        # Wait until the worker is demonstrably inside its re-seal loop.
        deadline = time.time() + 15
        blob_dir = os.path.join(self.data_dir, "fragments", "blobs")
        while time.time() < deadline:
            status, _, raw = self._req("/api/jobs/%s" % half_id)
            payload = json.loads(raw)
            resealed = [n for n in os.listdir(blob_dir)
                        if not n.startswith("source-")]
            if payload["status"] == "RUNNING" and resealed:
                break
            time.sleep(0.05)
        else:
            self.fail("slow export never reached a killable state")
        status, _, raw = self._req("/api/jobs/%s" % half_id)
        self.assertEqual(json.loads(raw)["status"], "RUNNING")
        self._stop_hard()

        # No half-written manifest or temp file may be exposed on disk.
        job_dir = os.path.join(self.data_dir, "fragments", "jobs")
        tmp_dir = os.path.join(self.data_dir, "fragments", "tmp")
        self.assertFalse(
            os.path.exists(os.path.join(job_dir, half_id + ".json")))
        leftovers = [n for n in os.listdir(tmp_dir)] if \
            os.path.isdir(tmp_dir) else []
        self.assertEqual(leftovers, [])

        # --- restart #1: DONE jobs resume, half job is blocked -----------
        self._start()
        for job_id, expected in zip(done_ids, done_bytes):
            status, _h, content = self._req(
                "/api/jobs/%s/download" % job_id)
            self.assertEqual(status, 200)
            self.assertEqual(content, expected)
            status, _h, chunk = self._req(
                "/api/jobs/%s/download" % job_id,
                headers={"Range": "bytes=0-1023"})
            self.assertEqual(status, 206)
            self.assertEqual(chunk, expected[:1024])
        status, _h, raw = self._req(
            "/api/jobs/%s/download" % half_id)
        self.assertEqual(status, 409)
        status, _h, raw = self._req("/api/jobs/%s" % half_id)
        self.assertEqual(json.loads(raw)["status"], "INTERRUPTED")

        # --- restart #2: same guarantees, no resurrecting the half job ----
        self._stop_hard()
        self._start()
        for job_id, expected in zip(done_ids, done_bytes):
            status, _h, content = self._req(
                "/api/jobs/%s/download" % job_id)
            self.assertEqual(status, 200)
            self.assertEqual(content, expected)
        status, _h, _raw = self._req(
            "/api/jobs/%s/download" % half_id)
        self.assertEqual(status, 409)
        # Temp directory stays clean after every restart's recovery sweep.
        leftovers = os.listdir(tmp_dir) if os.path.isdir(tmp_dir) else []
        self.assertEqual(leftovers, [])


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
