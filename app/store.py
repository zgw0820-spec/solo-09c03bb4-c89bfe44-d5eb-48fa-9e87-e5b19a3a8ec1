"""Thread-safe registry of mounted partitions, consumer groups and jobs.

Mounted source segments live under ``data/mounts`` and are *pinned* into an
immutable, content-addressed fragment store (``data/fragments/blobs``) using
hard links, so a mount and its pin share the same disk blocks.  Compaction
jobs never produce a second full-size copy of the segment: they persist a
small fragment manifest (see :mod:`app.fragments`) whose verbatim ranges
point back into the pinned source blob and whose re-sealed batches are small
content-addressed blobs.

Consequences that the HTTP layer relies on:

* an unmount removes the mount directory entry but the pinned blob stays as
  long as a job references it, so an export that already returned ``DONE``
  keeps downloading byte-identically afterwards;
* jobs run on background threads, so creating a third export never blocks
  Range downloads of the first two;
* every state transition is persisted atomically.  A hard stop leaves either
  the previous manifest or no manifest at all; a half-written job stays
  ``RUNNING``/``INTERRUPTED`` and is never downloadable.
"""

import json
import os
import threading
import time
import uuid

from .segment import SegmentView
from .compaction import plan_compaction
from .fragments import FragmentStore

MAX_UPLOAD_BYTES = 64 * 1024 * 1024

# Job statuses.
RUNNING = "RUNNING"
DONE = "DONE"
FAILED = "FAILED"
# A job that was still running when the process previously exited; it has no
# complete manifest and the download endpoint refuses to serve it.
INTERRUPTED = "INTERRUPTED"


class Job:
    def __init__(self, job_id, mount_id, group_id, upper_bound):
        self.id = job_id
        self.mount_id = mount_id
        self.group_id = group_id
        self.upper_bound = upper_bound
        self.status = RUNNING
        self.created_at = time.time()
        self.manifest_name = None      # pinned source blob name
        self.size = 0
        self.plan = None
        self.error = None
        self.thread = None

    @classmethod
    def from_dict(cls, doc):
        job = cls(doc["id"], doc["mount_id"], doc["group_id"],
                  doc["upper_bound"])
        job.status = doc["status"]
        job.created_at = doc.get("created_at", job.created_at)
        job.manifest_name = doc.get("manifest_name")
        job.size = doc.get("size", 0)
        job.plan = doc.get("plan")
        job.error = doc.get("error")
        return job

    def to_persist(self):
        return {
            "id": self.id,
            "mount_id": self.mount_id,
            "group_id": self.group_id,
            "upper_bound": self.upper_bound,
            "status": self.status,
            "created_at": self.created_at,
            "manifest_name": self.manifest_name,
            "size": self.size,
            "plan": self.plan,
            "error": self.error,
        }

    def to_dict(self):
        return {
            "id": self.id,
            "mount_id": self.mount_id,
            "group_id": self.group_id,
            "upper_bound": self.upper_bound,
            "status": self.status,
            "created_at": self.created_at,
            "size": self.size,
            "plan": self.plan,
            "error": self.error,
            "download_url": "/api/jobs/%s/download" % self.id,
        }


class Mount:
    def __init__(self, mount_id, source_path, original_name, view,
                 source_blob):
        self.id = mount_id
        self.source_path = source_path
        self.original_name = original_name
        self.view = view
        # Name of the immutable blob this mount is hard-linked to.
        self.source_blob = source_blob
        self.groups = {}          # group_id -> offset
        self.created_at = time.time()

    def default_group(self):
        if "default" not in self.groups:
            # A healthy segment starts reading at the next offset; a
            # damaged one starts after the last fully parsed batch.
            self.groups["default"] = self.view.next_offset
        return self.groups["default"]


class Store:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.mount_dir = os.path.join(data_dir, "mounts")
        self.upload_dir = os.path.join(data_dir, "uploads")
        self.fragments = FragmentStore(os.path.join(data_dir, "fragments"))
        for d in (self.mount_dir, self.upload_dir):
            os.makedirs(d, exist_ok=True)
        self._mounts = {}
        self._jobs = {}
        self._lock = threading.RLock()
        self._recover_jobs()
        self._reclaim_orphan_blobs()

    def _reclaim_orphan_blobs(self):
        """Drop blobs that no recovered job manifest references.

        Runs once at startup, before any new job is created, so it can never
        remove a blob a currently running worker is about to reference.
        """
        referenced = set()
        for job_id in self.fragments.list_manifests():
            manifest = self.fragments.read_manifest(job_id)
            if manifest is None:
                continue
            referenced.update(f["blob"] for f in manifest["fragments"])
        try:
            names = os.listdir(self.fragments.blob_dir)
        except FileNotFoundError:
            return
        for name in names:
            # Source pins are owned by mounts (re-linked on re-mount) and are
            # protected at unmount time; only re-sealed content blobs are
            # reference-counted purely through job manifests.
            if name.startswith("source-"):
                continue
            if name not in referenced:
                try:
                    os.remove(self.fragments.blob_path(name))
                except OSError:
                    pass

    # ------------------------------------------------------------------
    def list_samples(self, manifest):
        return manifest

    def stage_bytes(self, data, prefix="upload"):
        """Persist an uploaded/staged segment and return its path."""
        if len(data) > MAX_UPLOAD_BYTES:
            raise ValueError("upload exceeds %d byte limit"
                             % MAX_UPLOAD_BYTES)
        name = "%s-%d-%s.log" % (prefix, time.time_ns(),
                                 uuid.uuid4().hex[:8])
        path = os.path.join(self.upload_dir, name)
        with open(path, "wb") as fh:
            fh.write(data)
        return path

    def _link_into_mounts(self, src_path, mount_id):
        """Place the mounted segment under mounts/ sharing src's blocks."""
        published = os.path.join(self.mount_dir, mount_id + ".log")
        try:
            os.link(src_path, published)
        except FileExistsError:
            os.remove(published)
            os.link(src_path, published)
        except OSError:
            import shutil
            shutil.copyfile(src_path, published)
        return published

    def mount_from_path(self, path, original_name, mount_id=None):
        """Parse *path* and atomically publish a mount.

        Parsing happens on a detached view first; the registry only changes
        once parsing (fatal or clean) has produced a complete object.  The
        mounted file and its immutable fragment-store pin are hard links to
        the same bytes, so pinning costs no additional disk blocks.
        """
        view = SegmentView(path=path).parse()
        with self._lock:
            mount_id = mount_id or "m-%s" % uuid.uuid4().hex[:10]
            published = self._link_into_mounts(path, mount_id)
            blob_name = "source-%s.log" % mount_id
            source_blob = self.fragments.pin_source(published, blob_name)
            mount = Mount(mount_id, published, original_name, view,
                          blob_name)
            mount.default_group()
            old = self._mounts.get(mount_id)
            self._mounts[mount_id] = mount
            if old is not None:
                try:
                    old.view.close()
                except OSError:
                    pass
            return mount

    def mount_sample(self, sample_path, sample_name, mount_id=None):
        return self.mount_from_path(sample_path, sample_name + ".log",
                                    mount_id=mount_id)

    def unmount(self, mount_id):
        with self._lock:
            mount = self._mounts.pop(mount_id, None)
            if mount is None:
                return False
            try:
                mount.view.close()
            except OSError:
                pass
            # The mount directory entry goes, but the pinned blob survives
            # while any job manifest still references it.
            try:
                os.remove(mount.source_path)
            except OSError:
                pass
            self._garbage_collect_blob(mount.source_blob)
            return True

    def get_mount(self, mount_id):
        with self._lock:
            return self._mounts.get(mount_id)

    def list_mounts(self):
        with self._lock:
            return list(self._mounts.values())

    # ------------------------------------------------------------------
    def set_group_offset(self, mount_id, group_id, offset):
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            if offset < 0:
                raise ValueError("offset must be >= 0")
            mount.groups[group_id] = offset
            return mount.groups[group_id]

    def get_group_offset(self, mount, group_id):
        with self._lock:
            return mount.groups.get(group_id, mount.default_group())

    # ------------------------------------------------------------------
    def create_compaction_job(self, mount_id, group_id):
        with self._lock:
            mount = self._mounts.get(mount_id)
            if mount is None:
                raise KeyError(mount_id)
            if mount.view.fatal is not None:
                raise ValueError(
                    "segment has a fatal parse error (%s); refusing to "
                    "compact" % mount.view.fatal["reason"])
            offset = self.get_group_offset(mount, group_id)
            job_id = "j-%s" % uuid.uuid4().hex[:12]
            job = Job(job_id, mount_id, group_id, offset)
            self._jobs[job_id] = job
            self._persist_job(job)
            # Background execution: a third export must not block Range
            # downloads (or anything else) while it is being produced.
            thread = threading.Thread(
                target=self._run_job, args=(job, mount, offset),
                name="compact-%s" % job_id, daemon=True)
            job.thread = thread
            thread.start()
            return job

    def _run_job(self, job, mount, earliest_unread):
        try:
            # Parsing is read-only; concurrent downloads/plans share the view.
            view = mount.view
            plan = plan_compaction(view, earliest_unread).build()
            job.plan = plan.to_dict()
            with self._lock:
                self._persist_job(job)
            document = plan.write_fragment_export(
                self.fragments, self.fragments.pin_source(
                    mount.source_path, mount.source_blob),
                slowdown=self._reseal_slowdown())
            document["mount_id"] = mount.id
            document["group_id"] = job.group_id
            document["earliest_unread"] = earliest_unread
            # The manifest is the publication point: only after this atomic
            # rename can the job be served.  A crash before it leaves no
            # downloadable artifact at all.
            self.fragments.write_manifest(job.id, document)
            with self._lock:
                job.manifest_name = mount.source_blob
                job.size = document["logical_size"]
                job.status = DONE
                self._persist_job(job)
        except Exception as exc:  # keep process alive; record failure
            with self._lock:
                job.status = FAILED
                job.error = str(exc)
                self._persist_job(job)

    # ------------------------------------------------------------------
    # Persistence and crash recovery
    # ------------------------------------------------------------------
    @staticmethod
    def _reseal_slowdown():
        """Optional per-batch delay (seconds) used by crash tests."""
        raw = os.environ.get("WORKBENCH_RESEAL_SLEEP")
        if not raw:
            return 0.0
        try:
            return float(raw)
        except ValueError:
            return 0.0

    def _meta_path(self, job_id):
        return os.path.join(self.fragments.job_dir, job_id + ".meta.json")

    def _persist_job(self, job):
        """Atomically persist the job's mutable metadata (lock held)."""
        final = self._meta_path(job.id)
        tmp = final + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(job.to_persist(), fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, final)

    def _recover_jobs(self):
        """Reload jobs after a restart and reconcile interrupted runs."""
        self.fragments.cleanup_temp()
        for job_id in sorted(self.fragments.list_all_job_ids()):
            meta_path = self._meta_path(job_id)
            try:
                with open(meta_path, "r", encoding="utf-8") as fh:
                    doc = json.load(fh)
            except (FileNotFoundError, ValueError):
                # No usable metadata: a manifest without metadata is rebuilt
                # as a DONE job from the manifest itself.
                manifest0 = self.fragments.read_manifest(job_id)
                if manifest0 is None:
                    continue
                doc = {
                    "id": job_id,
                    "mount_id": manifest0.get("mount_id", ""),
                    "group_id": manifest0.get("group_id", "default"),
                    "upper_bound": manifest0.get("upper_bound", 0),
                    "status": DONE,
                }
            job = Job.from_dict(doc)
            manifest = self.fragments.read_manifest(job.id)
            if manifest is None or not self._manifest_blobs_present(manifest):
                # The publication never completed or a blob is missing: it is
                # not downloadable.  Mark it INTERRUPTED for observability.
                job.status = INTERRUPTED
                job.error = "interrupted before publication completed"
                self._persist_job(job)
            else:
                # The manifest is intact: the export is downloadable.  This
                # also closes the crash window where the manifest was renamed
                # but the metadata update had not happened yet.
                job.status = DONE
                job.manifest_name = manifest.get("source_blob",
                                                  job.manifest_name)
                job.size = int(manifest["logical_size"])
                self._persist_job(job)
            self._jobs[job.id] = job

    def _manifest_blobs_present(self, manifest):
        names = {f["blob"] for f in manifest["fragments"]}
        return all(self.fragments.blob_exists(name) for name in names)

    def _garbage_collect_blob(self, blob_name):
        """Drop a source blob once no manifest references it anymore."""
        referenced = set()
        for job_id in self.fragments.list_manifests():
            manifest = self.fragments.read_manifest(job_id)
            if manifest is None:
                continue
            referenced.update(f["blob"] for f in manifest["fragments"])
        if blob_name not in referenced:
            try:
                os.remove(self.fragments.blob_path(blob_name))
            except OSError:
                pass

    def get_job(self, job_id):
        with self._lock:
            return self._jobs.get(job_id)

    def list_jobs(self):
        with self._lock:
            return sorted(self._jobs.values(),
                          key=lambda j: j.created_at, reverse=True)

    def shutdown(self):
        with self._lock:
            for mount in self._mounts.values():
                try:
                    mount.view.close()
                except OSError:
                    pass
            # Background workers are daemons; give a brief grace period so a
            # job that is finishing can publish its manifest atomically.
            deadline = time.time() + 5.0
            for job in list(self._jobs.values()):
                thread = job.thread
                if thread is not None and thread.is_alive():
                    remaining = max(0.0, deadline - time.time())
                    thread.join(timeout=remaining)
            self._mounts.clear()
