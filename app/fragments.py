"""Content-addressed fragment store for compacted segment exports.

A compacted export is never materialized as a second full-size copy of the
segment.  Instead every export is a *manifest*: an ordered list of small
fragments that reconstruct the logical ``.log`` byte for byte when streamed
in order.  Two kinds of fragments exist:

``range``
    A byte range inside an immutable blob already held by the store.  The
    mounted source segment is pinned into the store with a hard link, so the
    untouched tail (typically almost the whole file) costs **zero** extra
    disk blocks no matter how many exports reference it.

``blob``
    A self-contained content-addressed blob, used for re-sealed batches.
    Re-sealed output is small (only the pre-bound prefix can change), so the
    extra bytes produced by any number of exports stay bounded by the size of
    the compactable prefix, not by the segment size.

The store is safe for concurrent writers: blobs are published atomically
(temp file + ``os.replace``) and every manifest write is atomic, which makes a
half-written job indistinguishable from "no job yet" after a hard stop.
"""

import bisect
import hashlib
import json
import os
import tempfile
import uuid

# Prefix fragments are re-sealed one batch at a time; an individual magic v2
# batch can never exceed this (segment-wide constraint), so this also bounds
# the size of any temporary file the store creates.
MAX_TEMP_BYTES = 8 * 1024 * 1024

FRAGMENT_VERSION = 1


def _hard_link(src, dst):
    """Link *src* to *dst* (which must not exist yet), copying on failure."""
    try:
        os.link(src, dst)
        return "hardlink"
    except OSError:
        # Different device / unsupported filesystem: a copy is the correct
        # fallback; the pin remains a regular immutable blob afterwards.
        with open(src, "rb") as inp, open(dst, "wb") as out:
            while True:
                chunk = inp.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
            out.flush()
            os.fsync(out.fileno())
        return "copy"


class FragmentStore:
    """Manages immutable blobs and per-job manifests under ``root``."""

    def __init__(self, root):
        self.root = root
        self.blob_dir = os.path.join(root, "blobs")
        self.job_dir = os.path.join(root, "jobs")
        self.tmp_dir = os.path.join(root, "tmp")
        for directory in (self.blob_dir, self.job_dir, self.tmp_dir):
            os.makedirs(directory, exist_ok=True)

    # ------------------------------------------------------------------
    # Immutable blobs
    # ------------------------------------------------------------------
    def pin_source(self, src_path, name):
        """Publish an immutable blob *name* from *src_path*.

        Uses a hard link whenever possible so pinning a mounted segment does
        not consume additional disk blocks.  Idempotent: an existing blob is
        trusted as immutable and left untouched.
        """
        blob_path = os.path.join(self.blob_dir, name)
        if not os.path.exists(blob_path):
            # Unique name that does not exist yet: _hard_link refuses to
            # overwrite, so a hard link cannot silently bind to an empty
            # mkstemp placeholder.
            tmp_path = os.path.join(
                self.tmp_dir, "pin-%d-%s" % (os.getpid(),
                                             uuid.uuid4().hex[:12]))
            try:
                _hard_link(src_path, tmp_path)
                os.replace(tmp_path, blob_path)
            finally:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
        return BlobRef(name, os.path.getsize(blob_path))

    def add_data(self, data):
        """Store *data* as a content-addressed blob; return its BlobRef."""
        digest = hashlib.sha256(data).hexdigest()
        name = digest
        blob_path = os.path.join(self.blob_dir, name)
        if not os.path.exists(blob_path):
            # Write under a unique temp name then atomically publish, so a
            # hard stop never leaves a half-written blob under its final name.
            tmp_fd, tmp_path = tempfile.mkstemp(dir=self.tmp_dir,
                                                prefix="blob-")
            try:
                with os.fdopen(tmp_fd, "wb") as out:
                    out.write(data)
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(tmp_path, blob_path)
            except BaseException:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
                raise
        return BlobRef(name, len(data))

    def blob_path(self, name):
        return os.path.join(self.blob_dir, name)

    def blob_exists(self, name):
        return os.path.exists(self.blob_path(name))

    # ------------------------------------------------------------------
    # Job manifests
    # ------------------------------------------------------------------
    def manifest_path(self, job_id):
        return os.path.join(self.job_dir, job_id + ".json")

    def write_manifest(self, job_id, document):
        """Atomically publish a job manifest (temp file + rename)."""
        document = dict(document)
        document["version"] = FRAGMENT_VERSION
        final = self.manifest_path(job_id)
        tmp_fd, tmp_path = tempfile.mkstemp(dir=self.job_dir,
                                            prefix=job_id + ".",
                                            suffix=".tmp")
        try:
            with os.fdopen(tmp_fd, "w", encoding="utf-8") as out:
                json.dump(document, out, ensure_ascii=False)
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp_path, final)
        except BaseException:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
            raise
        return final

    def read_manifest(self, job_id):
        path = self.manifest_path(job_id)
        try:
            with open(path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except (FileNotFoundError, ValueError):
            return None

    def list_manifests(self):
        """Return job ids that have a published fragment manifest."""
        try:
            names = os.listdir(self.job_dir)
        except FileNotFoundError:
            return []
        return [n[:-len(".json")] for n in names
                if n.endswith(".json") and not n.endswith(".meta.json")]

    def list_all_job_ids(self):
        """Return every known job id (manifest, metadata, or both present)."""
        ids = set()
        try:
            names = os.listdir(self.job_dir)
        except FileNotFoundError:
            return []
        for name in names:
            if name.endswith(".meta.json"):
                ids.add(name[:-len(".meta.json")])
            elif name.endswith(".json"):
                ids.add(name[:-len(".json")])
        return sorted(ids)

    # ------------------------------------------------------------------
    # Crash hygiene
    # ------------------------------------------------------------------
    def cleanup_temp(self):
        """Remove temp files left by a hard stop (never published blobs)."""
        removed = 0
        for directory in (self.tmp_dir, self.job_dir):
            try:
                entries = os.listdir(directory)
            except FileNotFoundError:
                continue
            for name in entries:
                path = os.path.join(directory, name)
                if directory is self.tmp_dir or name.endswith(".tmp"):
                    try:
                        os.remove(path)
                        removed += 1
                    except OSError:
                        pass
        return removed


class BlobRef:
    """A named immutable blob and its length."""

    __slots__ = ("name", "size")

    def __init__(self, name, size):
        self.name = name
        self.size = size


def range_fragment(blob_name, start, end):
    """A fragment covering bytes ``[start, end)`` of a pinned blob."""
    return {"type": "range", "blob": blob_name,
            "start": start, "end": end, "length": end - start}


def blob_fragment(blob_ref):
    """A fragment consisting of a whole content-addressed blob."""
    return {"type": "blob", "blob": blob_ref.name,
            "start": 0, "end": blob_ref.size, "length": blob_ref.size}


class ManifestReader:
    """Streams the logical export described by a fragment manifest.

    The manifest gives an ordered list of fragments; this reader maps a
    logical byte offset onto the underlying (blob, offset) pair so HTTP Range
    requests are served byte-identically to a full download, even when a
    range crosses the boundary between a re-sealed gzip batch and a verbatim
    tail batch stored as a range of the pinned source segment.
    """

    def __init__(self, store, document):
        self.store = store
        self.fragments = document["fragments"]
        self.logical_size = int(document["logical_size"])
        # Cumulative logical end offset of each fragment.
        self._cumulative = []
        total = 0
        for frag in self.fragments:
            total += frag["length"]
            self._cumulative.append(total)
        if total != self.logical_size:
            raise ValueError(
                "manifest fragments cover %d bytes but logical_size is %d"
                % (total, self.logical_size))

    def _locate(self, logical_pos):
        """Return (fragment index, offset inside fragment) for a position."""
        idx = bisect.bisect_right(self._cumulative, logical_pos)
        if idx >= len(self.fragments):
            return idx, 0
        prev = self._cumulative[idx - 1] if idx else 0
        return idx, logical_pos - prev

    def iter_range(self, start, end):
        """Yield chunks for logical bytes ``[start, end)``."""
        if start < 0 or end > self.logical_size or start > end:
            raise ValueError("invalid range [%d, %d) of %d"
                             % (start, end, self.logical_size))
        idx, skip = self._locate(start)
        logical = start
        open_handles = {}
        try:
            while logical < end and idx < len(self.fragments):
                frag = self.fragments[idx]
                blob_name = frag["blob"]
                fh = open_handles.get(blob_name)
                if fh is None:
                    fh = open(self.store.blob_path(blob_name), "rb")
                    open_handles[blob_name] = fh
                # Bytes of this fragment that fall inside the requested span.
                frag_logical_end = self._cumulative[idx]
                frag_take = min(end, frag_logical_end) - logical
                if frag["type"] == "range":
                    physical = frag["start"] + skip
                else:
                    physical = skip
                fh.seek(physical)
                while frag_take > 0:
                    chunk = fh.read(min(frag_take, 1024 * 1024))
                    if not chunk:
                        raise OSError("blob %s ended before fragment %r"
                                      % (blob_name, frag))
                    yield chunk
                    got = len(chunk)
                    frag_take -= got
                    logical += got
                    skip += got
                idx += 1
                skip = 0
        finally:
            for fh in open_handles.values():
                fh.close()

    def read_all(self):
        return b"".join(self.iter_range(0, self.logical_size))
