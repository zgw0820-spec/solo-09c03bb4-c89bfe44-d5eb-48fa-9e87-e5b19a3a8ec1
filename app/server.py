"""HTTP API and static file server for the log segment workbench.

Deliberately built on the Python standard library so the Docker image has
no third-party runtime dependency.  All state-changing endpoints go through
:mod:`app.store`, which is lock-guarded; downloads stream logical bytes from
the immutable fragment store (see :mod:`app.fragments`) and are unaffected by
later offset edits, unmounts or other exports being built concurrently.
"""

import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from .samples import generate_all
from .store import Store, MAX_UPLOAD_BYTES
from .compaction import plan_compaction
from .segment import SegmentView
from .codec import control_marker, CONTROL_COMMIT, CONTROL_ABORT

DATA_DIR = os.environ.get("WORKBENCH_DATA", "/data")
STATIC_DIR = os.path.join(os.path.dirname(__file__), "web")


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------

def _b64(data):
    import base64
    if data is None:
        return None
    return base64.b64encode(data).decode("ascii")


def _preview(data):
    if data is None:
        return None
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


def record_to_dict(rec, is_control=False):
    if is_control:
        try:
            version, coord_epoch, marker = control_marker(rec)
            marker_name = ("COMMIT" if marker == CONTROL_COMMIT
                           else "ABORT" if marker == CONTROL_ABORT
                           else "UNKNOWN(%d)" % marker)
            return {
                "offset": rec.offset,
                "kind": "control",
                "marker": marker_name,
                "coordinator_epoch": coord_epoch,
                "version": version,
            }
        except Exception as exc:
            return {"offset": rec.offset, "kind": "control",
                    "marker_error": str(exc)}
    return {
        "offset": rec.offset,
        "timestamp": rec.timestamp,
        "key_b64": _b64(rec.key),
        "key_text": _preview(rec.key),
        "value_b64": _b64(rec.value),
        "value_text": _preview(rec.value),
        "tombstone": rec.value is None,
        "headers": [
            {"key": k, "value_b64": _b64(v), "value_text": _preview(v)}
            for k, v in rec.headers
        ],
        "attributes": rec.attributes,
    }


def batch_to_dict(view, batch):
    records = []
    control_error = None
    try:
        records = [record_to_dict(r, is_control=batch.is_control)
                   for r in batch.records()]
    except Exception as exc:
        control_error = str(exc)
    return {
        "index": view.batch_index(batch),
        "base_offset": batch.base_offset,
        "last_offset": batch.last_offset,
        "offset_delta": batch.last_offset_delta,
        "file_start": batch.file_start,
        "file_end": batch.file_end,
        "size_bytes": batch.file_end - batch.file_start,
        "magic": batch.magic,
        "crc": "0x%08x" % batch.crc,
        "attributes": batch.attributes,
        "compression": ("gzip" if batch.compression == 2
                        else "none" if batch.compression == 0
                        else "codec-%d" % batch.compression),
        "is_transactional": batch.is_transactional,
        "is_control": batch.is_control,
        "producer_id": batch.producer_id,
        "producer_epoch": batch.producer_epoch,
        "base_sequence": batch.base_sequence,
        "leader_epoch": batch.leader_epoch,
        "records_count": batch.records_count,
        "base_timestamp": batch.base_timestamp,
        "max_timestamp": batch.max_timestamp,
        "state": view.batch_state(batch),
        "warnings": view.warning_reasons_for(batch),
        "records": records,
        "record_error": control_error,
    }


def mount_to_dict(mount):
    view = mount.view
    return {
        "id": mount.id,
        "name": mount.original_name,
        "source_path": mount.source_path,
        "summary": view.to_summary(),
        "groups": dict(mount.groups),
        "transactions": [t.to_dict() for t in view.transaction_list()],
        "max_producer_epoch": view.max_epoch,
    }


# ---------------------------------------------------------------------------
# Multipart parsing (small dependency-free parser for single-file uploads)
# ---------------------------------------------------------------------------

def parse_multipart(body, content_type):
    marker = "boundary="
    idx = content_type.find(marker)
    if idx < 0:
        raise ValueError("missing multipart boundary")
    boundary = content_type[idx + len(marker):].strip().strip('"')
    delim = b"--" + boundary.encode()
    parts = body.split(delim)
    for part in parts:
        if not part or part in (b"--", b"--\r\n"):
            continue
        part = part.strip(b"\r\n")
        header_end = part.find(b"\r\n\r\n")
        if header_end < 0:
            continue
        headers = part[:header_end].decode("latin1")
        content = part[header_end + 4:]
        if "filename=" not in headers:
            continue
        filename = headers.split("filename=", 1)[1].split("\r\n", 1)[0]
        filename = filename.strip('"')
        return filename, content
    raise ValueError("no file part in multipart body")


# ---------------------------------------------------------------------------
# Request handler
# ---------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    server_version = "KafkaSegmentWorkbench/1.0"

    def log_message(self, fmt, *args):
        # Quiet by default; uncomment for debugging.
        return

    # -- response helpers ------------------------------------------------
    def json_response(self, obj, status=HTTPStatus.OK):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def error_response(self, status, message, **extra):
        payload = {"error": message}
        payload.update(extra)
        self.json_response(payload, status)

    def read_json(self):
        length = int(self.headers.get("Content-Length", 0))
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    # -- routing ---------------------------------------------------------
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)
        try:
            if path == "/api/health":
                return self.json_response({"status": "ok"})
            if path == "/api/samples":
                return self.json_response(
                    {"samples": self.server.manifest})
            if path.startswith("/api/samples/"):
                return self._handle_sample_mount(path)
            if path == "/api/mounts":
                return self.json_response(
                    {"mounts": [mount_to_dict(m)
                                for m in self.server.store.list_mounts()]})
            if path == "/api/jobs":
                return self.json_response(
                    {"jobs": [j.to_dict()
                              for j in self.server.store.list_jobs()]})
            if path.startswith("/api/mounts/"):
                return self._route_mount_get(path, query)
            if path.startswith("/api/jobs/"):
                return self._route_job_get(path)
            return self._serve_static(path)
        except KeyError as exc:
            return self.error_response(HTTPStatus.NOT_FOUND,
                                       "not found: %s" % exc)
        except Exception as exc:
            return self.error_response(HTTPStatus.INTERNAL_SERVER_ERROR,
                                       str(exc))

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            if path == "/api/uploads":
                return self._handle_upload()
            if path.startswith("/api/samples/"):
                return self._handle_sample_mount(path)
            if path.startswith("/api/mounts/") and \
                    path.endswith("/compact"):
                return self._handle_compact(path)
            return self.error_response(HTTPStatus.NOT_FOUND,
                                       "unknown endpoint %s" % path)
        except ValueError as exc:
            return self.error_response(HTTPStatus.BAD_REQUEST, str(exc))
        except KeyError as exc:
            return self.error_response(HTTPStatus.NOT_FOUND,
                                       "not found: %s" % exc)
        except Exception as exc:
            return self.error_response(HTTPStatus.INTERNAL_SERVER_ERROR,
                                       str(exc))

    def do_PUT(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            if path.startswith("/api/mounts/") and \
                    "/groups/" in path:
                return self._handle_group_put(path)
            return self.error_response(HTTPStatus.NOT_FOUND,
                                       "unknown endpoint %s" % path)
        except ValueError as exc:
            return self.error_response(HTTPStatus.BAD_REQUEST, str(exc))
        except KeyError as exc:
            return self.error_response(HTTPStatus.NOT_FOUND,
                                       "not found: %s" % exc)

    def do_DELETE(self):
        parsed = urlparse(self.path)
        path = parsed.path
        parts = [p for p in path.split("/") if p]
        if len(parts) == 3 and parts[:2] == ["api", "mounts"]:
            ok = self.server.store.unmount(parts[2])
            if not ok:
                return self.error_response(HTTPStatus.NOT_FOUND,
                                           "mount not found")
            return self.json_response({"unmounted": parts[2]})
        return self.error_response(HTTPStatus.NOT_FOUND, "unknown endpoint")

    # -- mount sub-routes ------------------------------------------------
    def _mount_or_404(self, mount_id):
        mount = self.server.store.get_mount(mount_id)
        if mount is None:
            raise KeyError(mount_id)
        return mount

    def _route_mount_get(self, path, query):
        parts = [p for p in path.split("/") if p]
        # /api/mounts/<id>[/batches|kv|transactions|plan]
        mount_id = parts[2]
        mount = self._mount_or_404(mount_id)
        if len(parts) == 3:
            return self.json_response(mount_to_dict(mount))
        sub = parts[3]
        view = mount.view
        if sub == "batches":
            limit = int(query.get("limit", ["500"])[0])
            serialized = []
            for b in view.batches[:limit]:
                serialized.append(batch_to_dict(view, b))
                # Drop decoded records after serialization so browsing a
                # huge segment does not pin all its keys/values in memory.
                b.release_records()
            return self.json_response({
                "summary": view.to_summary(),
                "batches": serialized,
                "truncated": len(view.batches) > limit,
            })
        if sub == "kv":
            return self.json_response({
                "committed": [record_to_dict(r)
                              for r in view.committed_kv()],
            })
        if sub == "transactions":
            return self.json_response({
                "transactions": [t.to_dict()
                                 for t in view.transaction_list()],
                "max_producer_epoch": view.max_epoch,
            })
        if sub == "plan":
            group = query.get("group", ["default"])[0]
            offset = self.server.store.get_group_offset(mount, group)
            if view.fatal:
                return self.error_response(
                    HTTPStatus.CONFLICT,
                    "segment has fatal parse error",
                    fatal=view.fatal)
            plan = plan_compaction(view, offset)
            return self.json_response(plan.to_dict())
        raise KeyError(sub)

    def _handle_group_put(self, path):
        parts = [p for p in path.split("/") if p]
        # api/mounts/<id>/groups/<gid>
        mount_id = parts[2]
        group_id = parts[4]
        body = self.read_json()
        offset = int(body["offset"])
        new_offset = self.server.store.set_group_offset(
            mount_id, group_id, offset)
        mount = self._mount_or_404(mount_id)
        return self.json_response({
            "group": group_id, "offset": new_offset,
            "groups": mount.groups,
        })

    def _handle_compact(self, path):
        parts = [p for p in path.split("/") if p]
        mount_id = parts[2]
        body = self.read_json() if \
            int(self.headers.get("Content-Length", 0)) > 0 else {}
        group = body.get("group", "default")
        job = self.server.store.create_compaction_job(mount_id, group)
        return self.json_response(job.to_dict(),
                                  HTTPStatus.CREATED)

    def _route_job_get(self, path):
        parts = [p for p in path.split("/") if p]
        job_id = parts[2]
        job = self.server.store.get_job(job_id)
        if job is None:
            raise KeyError(job_id)
        if len(parts) == 3:
            return self.json_response(job.to_dict())
        if parts[3] == "download":
            return self._stream_download(job)
        raise KeyError(parts[3])

    def _stream_download(self, job):
        store = self.server.store
        if job.status != "DONE":
            return self.error_response(HTTPStatus.CONFLICT,
                                       "job has no export file")
        document = store.fragments.read_manifest(job.id)
        if document is None:
            return self.error_response(HTTPStatus.CONFLICT,
                                       "job has no export file")
        from .fragments import ManifestReader
        try:
            reader = ManifestReader(store.fragments, document)
        except (ValueError, KeyError):
            return self.error_response(HTTPStatus.CONFLICT,
                                       "job manifest is unavailable")
        file_size = reader.logical_size
        start, end = 0, file_size - 1
        range_header = self.headers.get("Range")
        status = HTTPStatus.OK
        if range_header and range_header.startswith("bytes="):
            try:
                spec = range_header.split("=", 1)[1].split(",")[0]
                s, e = spec.split("-")
                if s:
                    # bytes=START- or bytes=START-END
                    start = int(s)
                    end = int(e) if e else file_size - 1
                else:
                    # Suffix form bytes=-N: the final N bytes.
                    start = max(0, file_size - int(e))
                    end = file_size - 1
                end = min(end, file_size - 1)
                if start > end or start >= file_size:
                    self.send_response(HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
                    self.send_header("Content-Range",
                                     "bytes */%d" % file_size)
                    self.end_headers()
                    return
                status = HTTPStatus.PARTIAL_CONTENT
            except ValueError:
                pass
        length = end - start + 1
        self.send_response(status)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Disposition",
                         'attachment; filename="%s-compacted.log"'
                         % job.mount_id)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(length))
        if status == HTTPStatus.PARTIAL_CONTENT:
            self.send_header("Content-Range",
                             "bytes %d-%d/%d" % (start, end, file_size))
        self.end_headers()
        # Stream logical bytes straight from immutable fragment blobs in
        # 1 MiB chunks.  The blobs are independent of the mount (the source
        # segment is pinned via a hard link), so an unmount, an offset edit
        # or a concurrently running third job never disturbs the transfer.
        try:
            for chunk in reader.iter_range(start, end + 1):
                self.wfile.write(chunk)
        except (BrokenPipeError, ConnectionResetError):
            return

    # -- upload ----------------------------------------------------------
    def _handle_sample_mount(self, path):
        parts = [p for p in path.split("/") if p]
        name = parts[2]
        entry = next((s for s in self.server.manifest
                      if s["name"] == name), None)
        if entry is None:
            raise KeyError(name)
        sample_path = os.path.join(self.server.sample_dir, entry["file"])
        mount = self.server.store.mount_sample(sample_path, name)
        return self.json_response(mount_to_dict(mount),
                                  HTTPStatus.CREATED)

    def _handle_upload(self):
        length = int(self.headers.get("Content-Length", 0))
        if length <= 0:
            raise ValueError("empty upload body")
        if length > MAX_UPLOAD_BYTES + 1024 * 1024:
            raise ValueError("upload larger than %d byte limit"
                             % MAX_UPLOAD_BYTES)
        ctype = self.headers.get("Content-Type", "")
        body = self.rfile.read(length)
        if len(body) > MAX_UPLOAD_BYTES:
            raise ValueError("upload larger than %d byte limit"
                             % MAX_UPLOAD_BYTES)
        if "multipart/form-data" in ctype:
            filename, content = parse_multipart(body, ctype)
        else:
            filename = "uploaded.log"
            content = body
        store = self.server.store
        staged = store.stage_bytes(content, prefix="upload")
        # Parse before mounting so a rejected upload never replaces state.
        view = SegmentView(path=staged).parse()
        if view.fatal and view.fatal["reason"] == "EMPTY_SEGMENT":
            view.close()
            os.remove(staged)
            raise ValueError("uploaded file is empty")
        view.close()
        mount = store.mount_from_path(staged, filename)
        # The staged upload and the published mount share disk blocks via a
        # hard link; drop the staging entry once the mount is published.
        try:
            os.remove(staged)
        except OSError:
            pass
        return self.json_response(mount_to_dict(mount),
                                  HTTPStatus.CREATED)

    # -- static files ----------------------------------------------------
    def _serve_static(self, path):
        if path == "/":
            path = "/index.html"
        safe = os.path.normpath(path).lstrip("/")
        full = os.path.join(STATIC_DIR, safe)
        if not full.startswith(STATIC_DIR) or not os.path.isfile(full):
            return self.error_response(HTTPStatus.NOT_FOUND,
                                       "no such page: %s" % path)
        ext = os.path.splitext(full)[1]
        ctype = {".html": "text/html; charset=utf-8",
                 ".js": "application/javascript; charset=utf-8",
                 ".css": "text/css; charset=utf-8",
                 ".svg": "image/svg+xml"}.get(ext, "application/octet-stream")
        with open(full, "rb") as fh:
            data = fh.read()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class WorkbenchServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, data_dir, sample_dir):
        super().__init__(addr, Handler)
        self.store = Store(data_dir)
        self.sample_dir = sample_dir
        self.manifest = generate_all(sample_dir)


def build_server(host="0.0.0.0", port=8080, data_dir=None,
                 sample_dir=None):
    data_dir = data_dir or os.environ.get("WORKBENCH_DATA",
                                          os.path.join(os.getcwd(), "data"))
    sample_dir = sample_dir or os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "data", "samples")
    return WorkbenchServer((host, port), data_dir, sample_dir)


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Kafka magic v2 log "
                                                 "segment workbench")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--data-dir", default=None)
    parser.add_argument("--sample-dir", default=None)
    args = parser.parse_args()
    server = build_server(args.host, args.port, args.data_dir,
                          args.sample_dir)
    print("Kafka segment workbench listening on %s:%d"
          % (args.host, args.port))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.store.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
