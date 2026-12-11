"""Persistent, MVCC segment store for raw BSON documents.

Layout under ``DATA_DIR`` (a Docker named volume in production)::

    tmp/                 # staging spools / rewrite files (atomic rename)
    segments/vNNN.bson   # immutable per-version delta payloads
    compact/cGGG.bson    # immutable full-state compaction files
    meta/vNNN.json       # version commit record == idempotency receipt
    meta/cGGG.json       # compaction manifest

Design guarantees relevant to the task:

* Every acknowledged commit is fsynced (data file, manifest, directory)
  before the HTTP response is sent, so ``kill -9`` + restart keeps the
  acknowledged receipt and the version counter only moves forward.
* Exports acquire a :class:`Snapshot` that copies the current ``_id -> Loc``
  index and pins every immutable data file it references.  Concurrent writes
  append new versions and compaction switches the index to a new compact
  file; pinned files are never unlinked until the export drains.
* Compaction rewrites the live state into one compact file, switches the
  index atomically under the state lock, replays tail commits, then garbage
  collects unreferenced, unpinned files.  Once drained, on-disk bytes are
  ≈ ``live_bytes`` plus small JSON metadata (the 1.2× + 2 MiB budget).
* Parsing / copying is streaming; the only per-document memory is bounded by
  ``max_doc_bytes`` and the rewrite path streams one document at a time.
"""

from __future__ import annotations

import bisect
import hashlib
import json
import os
import re
import shutil
import struct
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from .bson import (BSONError, DocRecord, T_INT32, T_INT64, T_STRING,
                   delete_dot_path, lookup_path_value)


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def fsync_dir(path: str) -> None:
    """Fsync a directory so renames/creates are durable."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def fsync_file(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


@dataclass(frozen=True)
class Loc:
    """Pointer to one raw BSON document inside an immutable data file."""

    file: str  # path relative to DATA_DIR, e.g. segments/v0000000001.bson
    offset: int
    length: int


# ---------------------------------------------------------------------------
# Secondary index value encoding
# ---------------------------------------------------------------------------
#
# A point-path value is encoded into a sortable 8-byte key plus a width flag:
#
#   int32/int64 -> 8-byte big-endian signed integer (both widths share one
#                  ordering, so 32- and 64-bit integers co-sort correctly)
#   string      -> its strict UTF-8 bytes (Python bytes comparison == UTF-8
#                  code-unit order)
#
# Anything else (missing path, other value types, bad UTF-8) is simply not
# indexed.  ``index_key`` returns ``None`` for those cases.

INDEX_TYPE_INT = "int"
INDEX_TYPE_STRING = "string"
INDEX_TYPES = (INDEX_TYPE_INT, INDEX_TYPE_STRING)


def index_key(doc: bytes, path: str, itype: str) -> bytes | None:
    """Return the sortable index key for ``path`` in ``doc`` or ``None``."""
    found = lookup_path_value(doc, path)
    if found is None:
        return None
    t, raw = found
    if itype == INDEX_TYPE_INT:
        if t == T_INT32 and len(raw) == 4:
            value = struct.unpack("<i", raw)[0]
            return _int_key(value)
        if t == T_INT64 and len(raw) == 8:
            value = struct.unpack("<q", raw)[0]
            return _int_key(value)
        return None
    if itype == INDEX_TYPE_STRING:
        if t != T_STRING or len(raw) < 5:
            return None
        slen = struct.unpack_from("<i", raw, 0)[0]
        if slen != len(raw) - 4 or raw[-1] != 0:
            return None
        try:
            body = raw[4:-1].decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            return None
        return body.encode("utf-8")
    return None


def _int_key(value: int) -> bytes:
    # Flip the sign bit so two's-complement integers sort correctly when
    # compared as unsigned big-endian bytes (int32 and int64 share this
    # 8-byte encoding, so both widths co-sort).
    return struct.pack(">Q", value + (1 << 63))


def _pack_entry(key: bytes, doc_id: str) -> bytes:
    id_b = doc_id.encode("utf-8")
    return (struct.pack(">I", len(key)) + key
            + struct.pack(">I", len(id_b)) + id_b)


def _unpack_entry(buf: bytes, pos: int) -> tuple[bytes, str, int]:
    if pos + 4 > len(buf):
        raise ValueError("truncated index entry length")
    klen = struct.unpack_from(">I", buf, pos)[0]
    pos += 4
    if pos + klen + 4 > len(buf):
        raise ValueError("truncated index entry key")
    key = buf[pos:pos + klen]
    pos += klen
    ilen = struct.unpack_from(">I", buf, pos)[0]
    pos += 4
    if pos + ilen > len(buf):
        raise ValueError("truncated index entry document id")
    doc_id = buf[pos:pos + ilen].decode("utf-8", errors="strict")
    pos += ilen
    return key, doc_id, pos


@dataclass
class IndexState:
    """In-memory sorted (key, _id) entries for one persistent index."""

    path: str
    itype: str
    version: int          # document version the entries are complete through
    gen: int
    entries: list[tuple[bytes, str]] = field(default_factory=list)
    keys_by_id: dict[str, bytes] = field(default_factory=dict)
    dirty: set[str] = field(default_factory=set)
    _built: bool = False

    def _insert(self, key: bytes, doc_id: str) -> None:
        if not self._built:
            self.entries.append((key, doc_id))
            return
        i = bisect.bisect_left(self.entries, (key, doc_id))
        if i >= len(self.entries) or self.entries[i] != (key, doc_id):
            self.entries.insert(i, (key, doc_id))

    def _delete(self, key: bytes, doc_id: str) -> None:
        if not self._built:
            try:
                self.entries.remove((key, doc_id))
            except ValueError:
                pass
            return
        i = bisect.bisect_left(self.entries, (key, doc_id))
        if i < len(self.entries) and self.entries[i] == (key, doc_id):
            del self.entries[i]

    def set_value(self, doc_id: str, key: bytes | None) -> None:
        """Replace this document's index entry (``None`` removes it)."""
        old = self.keys_by_id.pop(doc_id, None)
        if old is not None:
            self._delete(old, doc_id)
        if key is not None:
            self.keys_by_id[doc_id] = key
            self._insert(key, doc_id)

    def finish_build(self) -> None:
        self.entries.sort()
        self._built = True

    def range_scan(self, key_min: bytes | None,
                   key_max: bytes | None) -> list[str]:
        """Return ``_id`` values with ``key_min <= key <= key_max`` sorted."""
        lo = 0 if key_min is None else bisect.bisect_left(self.entries,
                                                          (key_min, ""))
        if key_max is None:
            hi = len(self.entries)
        else:
            hi = bisect.bisect_right(self.entries, (key_max, "\U0010ffff"))
        return [doc_id for _key, doc_id in self.entries[lo:hi]]

    def to_bytes(self) -> bytes:
        return b"".join(_pack_entry(k, i) for k, i in self.entries)


class StoreError(Exception):
    def __init__(self, status: int, code: str, reason: str, **extra: Any):
        super().__init__(reason)
        self.status = status
        self.code = code
        self.reason = reason
        self.extra = extra

    def to_dict(self) -> dict[str, Any]:
        d = {"ok": False, "error": self.code, "code": self.code,
             "reason": self.reason}
        d.update(self.extra)
        return d


class TicketConflict(StoreError):
    def __init__(self, manifest: dict[str, Any]):
        super().__init__(
            409, "request_id_conflict",
            f"request id {manifest.get('request_id')!r} was already committed "
            f"as version {manifest.get('version')} with a different payload",
            request_id=manifest.get("request_id"),
            original_version=manifest.get("version"),
        )
        self.manifest = manifest


class PinRegistry:
    """Reference counts of immutable data files held by snapshots."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._refs: dict[str, int] = {}
        self.snapshots = 0

    def acquire(self, files: set[str]) -> None:
        with self._lock:
            for f in files:
                self._refs[f] = self._refs.get(f, 0) + 1

    def release(self, files: set[str]) -> None:
        with self._lock:
            for f in files:
                n = self._refs.get(f, 0) - 1
                if n <= 0:
                    self._refs.pop(f, None)
                else:
                    self._refs[f] = n

    def pinned_files(self) -> set[str]:
        with self._lock:
            return {f for f, n in self._refs.items() if n > 0}

    def ref_count(self, f: str) -> int:
        with self._lock:
            return self._refs.get(f, 0)


class Snapshot:
    """An immutable point-in-time export view."""

    def __init__(self, version: int, items: list[tuple[str, Loc]],
                 pins: PinRegistry) -> None:
        self.version = version
        self.items = items  # sorted by _id
        self._pins = pins
        self._files: set[str] = {loc.file for _, loc in items}
        self._closed = False
        self.total_bytes = sum(loc.length for _, loc in items)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._pins.release(self._files)
        with self._pins._lock:
            self._pins.snapshots = max(0, self._pins.snapshots - 1)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


_V_RE = re.compile(r"v(\d{10})\.json$")
_C_RE = re.compile(r"c(\d{10})\.json$")
_VDATA_RE = re.compile(r"v\d{10}\.bson$")
_CDATA_RE = re.compile(r"c\d{10}\.bson$")


class Store:
    def __init__(self, data_dir: str, *, max_doc_bytes: int, max_depth: int,
                 compact_every: int = 24) -> None:
        self.data_dir = os.path.abspath(data_dir)
        self.max_doc_bytes = max_doc_bytes
        self.max_depth = max_depth
        self.compact_every = max(1, compact_every)

        self.segments_dir = os.path.join(self.data_dir, "segments")
        self.compact_dir = os.path.join(self.data_dir, "compact")
        self.meta_dir = os.path.join(self.data_dir, "meta")
        self.tmp_dir = os.path.join(self.data_dir, "tmp")
        self.index_dir = os.path.join(self.data_dir, "indexes")

        self.lock = threading.RLock()
        self._compact_lock = threading.Lock()
        self.pins = PinRegistry()

        # Logical state.
        self.idx: dict[str, Loc] = {}
        self.version = 0
        self.commits: dict[int, dict[str, Any]] = {}
        self.receipts: dict[str, dict[str, Any]] = {}

        # Newest compaction base (used for recovery / old-version replay).
        self.compact_gen = 0
        self.compact_version = 0
        self.compact_base: dict[str, Loc] = {}

        # Compaction observability.
        self.compact_active = False
        self.compact_runs = 0
        self.compact_last_started: str | None = None
        self.compact_last_finished: str | None = None
        self.compact_last_error: str | None = None
        self.compact_last_generation = 0
        self.compact_last_version = 0
        self.compact_last_live_bytes = 0

        # Persistent secondary indexes (path -> IndexState).  In-flight
        # builds live in ``_building_states`` (updated by concurrent
        # commits but not visible to queries until sealed).
        self.indexes: dict[str, IndexState] = {}
        self._building_states: dict[str, IndexState] = {}
        self.index_gen = 0
        self._building: set[str] = set()
        self.index_receipts: dict[str, dict[str, Any]] = {}

        self._vol_cache: tuple[float, int] | None = None
        self._vol_cache_lock = threading.Lock()

        self._maint_stop = threading.Event()
        self._compact_wake = threading.Event()
        self._maint_thread: threading.Thread | None = None

    # -- construction / recovery -----------------------------------------

    @classmethod
    def open(cls, data_dir: str, *, max_doc_bytes: int, max_depth: int,
             compact_every: int = 24) -> "Store":
        store = cls(data_dir, max_doc_bytes=max_doc_bytes,
                    max_depth=max_depth, compact_every=compact_every)
        for d in (store.segments_dir, store.compact_dir,
                  store.meta_dir, store.tmp_dir, store.index_dir):
            os.makedirs(d, exist_ok=True)
        store._recover()
        return store

    def _path(self, rel: str) -> str:
        return os.path.join(self.data_dir, rel.replace("/", os.sep))

    def _recover(self) -> None:
        # 1) Newest valid compact manifest is the base snapshot.
        compact_manifests: list[tuple[int, dict[str, Any]]] = []
        try:
            names = os.listdir(self.meta_dir)
        except FileNotFoundError:
            names = []
        for name in names:
            m = _C_RE.search(name)
            if not m:
                continue
            gen = int(m.group(1))
            try:
                with open(os.path.join(self.meta_dir, name), "rb") as fh:
                    manifest = json.loads(fh.read().decode("utf-8"))
            except (OSError, ValueError):
                continue
            data_rel = manifest.get("file") or f"compact/c{gen:010d}.bson"
            if not os.path.isfile(self._path(data_rel)):
                continue
            compact_manifests.append((gen, manifest))

        if compact_manifests:
            compact_manifests.sort(key=lambda x: x[0])
            gen, manifest = compact_manifests[-1]
            self.compact_gen = gen
            self.compact_version = int(manifest.get("version", 0))
            self.compact_last_generation = gen
            self.compact_last_version = self.compact_version
            self.compact_last_live_bytes = int(manifest.get("live_bytes", 0))
            self.compact_base = {
                e["_id"]: Loc(e["file"], int(e["offset"]), int(e["length"]))
                for e in manifest.get("entries", [])
            }
            self.idx = dict(self.compact_base)

        # 2) Version commit manifests are the receipt log and tail deltas.
        version_manifests: list[dict[str, Any]] = []
        for name in names:
            m = _V_RE.search(name)
            if not m:
                continue
            try:
                with open(os.path.join(self.meta_dir, name), "rb") as fh:
                    manifest = json.loads(fh.read().decode("utf-8"))
            except (OSError, ValueError):
                continue
            version_manifests.append(manifest)

        for manifest in sorted(version_manifests,
                               key=lambda x: int(x.get("version", 0))):
            n = int(manifest["version"])
            self.commits[n] = manifest
            ticket = manifest.get("request_id")
            if ticket:
                # First writer wins; manifests are version-unique anyway.
                self.receipts.setdefault(ticket, manifest)
            if n > self.compact_version:
                for e in manifest.get("entries", []):
                    self.idx[e["_id"]] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))

        if self.commits:
            self.version = max(self.commits)

        # 3) Persistent index definitions and sealed entry files.
        self._recover_indexes()

        # 4) Remove staging leftovers from processes killed mid-commit.
        try:
            for name in os.listdir(self.tmp_dir):
                try:
                    os.unlink(os.path.join(self.tmp_dir, name))
                except OSError:
                    pass
        except FileNotFoundError:
            pass

        self._invalidate_volume()

    # -- background maintenance -------------------------------------------

    def start(self) -> None:
        if self._maint_thread is not None:
            return
        self._maint_thread = threading.Thread(
            target=self._maintenance_loop, name="bson-maint", daemon=True)
        self._maint_thread.start()

    def stop(self) -> None:
        self._maint_stop.set()
        self._compact_wake.set()
        if self._maint_thread is not None:
            self._maint_thread.join(timeout=5)

    def request_compaction(self) -> None:
        self._compact_wake.set()

    def _maintenance_loop(self) -> None:
        interval = float(os.environ.get("MAINT_INTERVAL_SECONDS", "2") or 2)
        while not self._maint_stop.wait(timeout=max(0.2, interval)):
            try:
                if self._compact_wake.is_set():
                    self._compact_wake.clear()
                    self.compact_and_gc()
                else:
                    self.gc_obsolete()
                    self._maybe_size_based_compaction()
            except Exception as exc:  # never let the maintenance thread die
                self.compact_last_error = f"{type(exc).__name__}: {exc}"

    def _maybe_size_based_compaction(self) -> None:
        try:
            vol = self.volume_bytes()
            with self.lock:
                live = sum(l.length for l in self.idx.values())
                active = self.compact_active
            if not active and vol > live * 1.5 + 2 * 1024 * 1024:
                self.request_compaction()
        except Exception:
            pass

    # -- small helpers -----------------------------------------------------

    def tmp_path(self, prefix: str = "req") -> str:
        name = f"{prefix}-{uuid.uuid4().hex}.bson"
        return os.path.join(self.tmp_dir, name)

    def get_receipt(self, ticket: str) -> dict[str, Any] | None:
        with self.lock:
            return self.receipts.get(ticket)

    def quick_state(self) -> tuple[int, int, int]:
        with self.lock:
            return self.version, len(self.idx), sum(
                loc.length for loc in self.idx.values())

    def _write_json_atomic(self, subdir: str, name: str,
                           obj: dict[str, Any]) -> str:
        target_dir = os.path.join(self.data_dir, subdir)
        os.makedirs(target_dir, exist_ok=True)
        final = os.path.join(target_dir, name)
        tmp = os.path.join(target_dir, f".{name}.{uuid.uuid4().hex}.tmp")
        payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")
                             ).encode("utf-8")
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, final)
        fsync_dir(target_dir)
        return final

    def _read_loc(self, loc: Loc) -> bytes:
        path = self._path(loc.file)
        with open(path, "rb") as fh:
            fh.seek(loc.offset)
            data = fh.read(loc.length)
        if len(data) != loc.length:
            raise StoreError(
                500, "segment_truncated",
                f"stored document {loc.file}@{loc.offset} length "
                f"{loc.length} is unreadable ({len(data)} bytes)",
                file=loc.file, offset=loc.offset, expected=loc.length,
                actual=len(data),
            )
        return data

    def stream_loc(self, loc: Loc, sink: Callable[[bytes], None],
                   chunk: int = 65536) -> None:
        path = self._path(loc.file)
        with open(path, "rb") as fh:
            fh.seek(loc.offset)
            remaining = loc.length
            while remaining > 0:
                block = fh.read(min(chunk, remaining))
                if not block:
                    raise StoreError(
                        500, "segment_truncated",
                        f"stream ended early reading {loc.file}@{loc.offset}",
                        file=loc.file)
                sink(block)
                remaining -= len(block)

    def stream_locs(self, locs: list[Loc], sink: Callable[[bytes], None],
                    chunk: int = 65536) -> int:
        """Stream locations in caller order; return the bytes read.

        Each location is read exactly once for its stored length, so the
        returned total equals the sum of the requested lengths and output
        order is the caller's order (value then ``_id`` for index exports).
        """
        total = 0
        handles: dict[str, Any] = {}
        try:
            for loc in locs:
                fh = handles.get(loc.file)
                if fh is None:
                    fh = open(self._path(loc.file), "rb")
                    handles[loc.file] = fh
                fh.seek(loc.offset)
                remaining = loc.length
                while remaining > 0:
                    block = fh.read(min(chunk, remaining))
                    if not block:
                        raise StoreError(
                            500, "segment_truncated",
                            f"stream ended early reading {loc.file}@"
                            f"{loc.offset}", file=loc.file)
                    sink(block)
                    total += len(block)
                    remaining -= len(block)
        except OSError as exc:
            raise StoreError(500, "storage_error",
                             f"cannot read archive data: {exc}") from exc
        finally:
            for fh in handles.values():
                try:
                    fh.close()
                except OSError:
                    pass
        return total

    def volume_bytes(self, *, force: bool = False) -> int:
        with self._vol_cache_lock:
            now = time.monotonic()
            if not force and self._vol_cache is not None:
                ts, value = self._vol_cache
                if now - ts < 0.5:
                    return value
        total = 0
        for root, _dirs, files in os.walk(self.data_dir):
            for name in files:
                try:
                    total += os.lstat(os.path.join(root, name)).st_size
                except FileNotFoundError:
                    continue
        with self._vol_cache_lock:
            self._vol_cache = (time.monotonic(), total)
        return total

    def _invalidate_volume(self) -> None:
        with self._vol_cache_lock:
            self._vol_cache = None

    # -- write commit ------------------------------------------------------

    def commit_write(
        self, ticket: str, sha256: str, spool_path: str,
        winners: dict[str, DocRecord], batch_result: dict[str, Any],
    ) -> tuple[dict[str, Any], str]:
        """Publish a validated upload batch.

        Returns ``(manifest, outcome)`` where outcome is one of
        ``created`` / ``replay`` / ``conflict``.  On replay/conflict the
        caller-owned spool file is left untouched for the caller to remove;
        on created it has been renamed into the segment directory.
        """
        with self.lock:
            existing = self.receipts.get(ticket)
            if existing is not None:
                if (existing.get("body_sha256") == sha256
                        and existing.get("kind") == "write"):
                    return existing, "replay"
                return existing, "conflict"

            n = self.version + 1
            rel = f"segments/v{n:010d}.bson"
            final = self._path(rel)
            # Index maintenance reads the winner bytes straight from the
            # spool (before rename) so it never re-opens the new segment.
            index_data: dict[str, bytes] = {}
            if self.indexes or self._building_states:
                try:
                    with open(spool_path, "rb") as fh:
                        for doc_id, rec in winners.items():
                            fh.seek(rec.offset)
                            index_data[doc_id] = fh.read(rec.length)
                except OSError:
                    index_data = {}
            os.makedirs(self.segments_dir, exist_ok=True)
            os.replace(spool_path, final)
            fsync_file(final)
            fsync_dir(self.segments_dir)

            entries = [
                {"_id": doc_id, "file": rel,
                 "offset": rec.offset, "length": rec.length}
                for doc_id, rec in winners.items()
            ]
            manifest = {
                "version": n,
                "request_id": ticket,
                "kind": "write",
                "body_sha256": sha256,
                "created_at": now_iso(),
                "entries": entries,
                "result": batch_result,
            }
            self._write_json_atomic("meta", f"v{n:010d}.json", manifest)

            for e in entries:
                self.idx[e["_id"]] = Loc(
                    e["file"], int(e["offset"]), int(e["length"]))
            self.version = n
            self.commits[n] = manifest
            self.receipts[ticket] = manifest
            self._sync_indexes_locked(entries, index_data)
            self._after_commit_locked(n)
            self._invalidate_volume()
            return manifest, "created"

    def apply_delete(
        self, ticket: str, sha256: str,
        operations: list[dict[str, str]],
    ) -> tuple[dict[str, Any], str]:
        """Atomically apply a batch of dot-path deletions.

        All rewrites are computed against the current index while holding
        the state lock; any failure leaves the store unchanged (and the
        staging file is removed).  Returns ``(manifest, outcome)``.
        """
        with self.lock:
            existing = self.receipts.get(ticket)
            if existing is not None:
                if (existing.get("body_sha256") == sha256
                        and existing.get("kind") == "delete"):
                    return existing, "replay"
                return existing, "conflict"

            base = dict(self.idx)
            n = self.version + 1
            rel = f"segments/v{n:010d}.bson"
            staging_rel = f"tmp/delete-{uuid.uuid4().hex}.bson"
            staging = self._path(staging_rel)
            os.makedirs(self.tmp_dir, exist_ok=True)

            entries: list[dict[str, Any]] = []
            details: list[dict[str, Any]] = []
            affected: set[str] = set()
            index_data: dict[str, bytes] = {}
            try:
                with open(staging, "wb") as out:
                    for index, op in enumerate(operations):
                        doc_id = op["_id"]
                        path = op["path"]
                        loc = base.get(doc_id)
                        if loc is None:
                            raise StoreError(
                                404, "document_not_found",
                                f"operation {index}: document {doc_id!r} "
                                "does not exist",
                                op_index=index, _id=doc_id, path=path,
                            )
                        original = self._read_loc(loc)
                        rewritten = delete_dot_path(original, path)
                        off = out.tell()
                        out.write(rewritten)
                        entries.append({
                            "_id": doc_id, "file": rel,
                            "offset": off, "length": len(rewritten),
                        })
                        index_data[doc_id] = rewritten
                        details.append({
                            "index": index, "_id": doc_id, "path": path,
                            "removed": True,
                        })
                        affected.add(doc_id)
                    out.flush()
                    os.fsync(out.fileno())

                final = self._path(rel)
                os.replace(staging, final)
                fsync_file(final)
                fsync_dir(self.segments_dir)

                manifest = {
                    "version": n,
                    "request_id": ticket,
                    "kind": "delete",
                    "body_sha256": sha256,
                    "created_at": now_iso(),
                    "entries": entries,
                    "result": {
                        "operations": len(operations),
                        "documents_rewritten": len(affected),
                        "details": details,
                    },
                }
                self._write_json_atomic("meta", f"v{n:010d}.json", manifest)

                # Entries are in operation order; later entries for the same
                # _id represent the cumulative rewrite and win.
                for e in entries:
                    self.idx[e["_id"]] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))
                self.version = n
                self.commits[n] = manifest
                self.receipts[ticket] = manifest
                self._sync_indexes_locked(entries, index_data)
                self._after_commit_locked(n)
                self._invalidate_volume()
                return manifest, "created"
            except BSONError:
                self._unlink_quiet(staging)
                raise
            except StoreError:
                self._unlink_quiet(staging)
                raise
            except OSError as exc:
                self._unlink_quiet(staging)
                raise StoreError(500, "storage_error",
                                 f"delete commit failed: {exc}") from exc

    @staticmethod
    def _unlink_quiet(path: str) -> None:
        try:
            os.unlink(path)
        except OSError:
            pass

    def _after_commit_locked(self, version: int) -> None:
        if version % self.compact_every == 0:
            self._compact_wake.set()

    # -- snapshots / export ------------------------------------------------

    def acquire_snapshot(self, target_version: int | None = None
                          ) -> Snapshot:
        with self.lock:
            current = self.version
            if target_version is None:
                target_version = current
            if target_version < 0:
                raise StoreError(400, "bad_version",
                                 "version must be a non-negative integer")
            if target_version > current:
                raise StoreError(
                    400, "version_ahead",
                    f"requested version {target_version} is ahead of the "
                    f"current version {current}",
                    requested=target_version, current=current,
                )

            if target_version == current:
                items = sorted(self.idx.items(), key=lambda kv: kv[0])
                ver = current
            else:
                replayed = self._replay_locked(target_version)
                if replayed is None:
                    raise StoreError(
                        409, "version_unavailable",
                        f"version {target_version} predates the latest "
                        "compaction boundary and its segments were reclaimed",
                        requested=target_version,
                        compacted_version=self.compact_version,
                    )
                missing = sorted({
                    loc.file for loc in replayed.values()
                    if not os.path.isfile(self._path(loc.file))
                })
                if missing:
                    raise StoreError(
                        409, "version_unavailable",
                        f"version {target_version} references data files that "
                        "have been garbage collected; export the current "
                        "version instead",
                        requested=target_version, missing_files=missing[:8],
                    )
                items = sorted(replayed.items(), key=lambda kv: kv[0])
                ver = target_version

            snap = Snapshot(ver, items, self.pins)
            self.pins.acquire(snap._files)
            with self.pins._lock:
                self.pins.snapshots += 1
            return snap

    def _replay_locked(self, target: int) -> dict[str, Loc] | None:
        if self.compact_version > target:
            return None
        state = dict(self.compact_base)
        for n in sorted(self.commits):
            if self.compact_version < n <= target:
                for e in self.commits[n].get("entries", []):
                    state[e["_id"]] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))
        return state

    def get_document(self, doc_id: str) -> tuple[bytes, int] | None:
        with self.lock:
            loc = self.idx.get(doc_id)
            if loc is None:
                return None, 0
            length = loc.length
        return self._read_loc(loc), length

    def list_documents(self) -> list[dict[str, Any]]:
        with self.lock:
            return [
                {"_id": doc_id, "bytes": loc.length, "file": loc.file}
                for doc_id, loc in sorted(self.idx.items(), key=lambda kv: kv[0])
            ]

    # -- secondary indexes -------------------------------------------------
    #
    # Definitions live in ``indexes/iNNNNNNNNNN.json`` (path, type, request
    # id, build version).  Sealed entries live in
    # ``indexes/iNNNNNNNNNN.eNNNNN.bin``: sorted ``(key, _id)`` records where
    # ``key`` is the sortable encoding of the point-path value (see
    # ``index_key``).  A definition is written only after its entry file is
    # complete, so a definition always points at a fully written file.  On
    # recovery the entries are loaded and every commit newer than the
    # remembered build version is replayed, which keeps the index exactly in
    # step even after ``kill -9``.  A build killed before sealing leaves no
    # definition and is discarded.

    @staticmethod
    def index_bound_key(itype: str, value: str, label: str) -> bytes:
        """Encode a query bound (``min``/``max``) for ``itype``."""
        if itype == INDEX_TYPE_INT:
            try:
                number = int(value, 10)
            except (TypeError, ValueError):
                raise StoreError(
                    400, "bad_index_bound",
                    f"{label} must be a base-10 integer for an int index, "
                    f"got {value!r}", bound=label, value=value)
            if not -(1 << 63) <= number <= (1 << 63) - 1:
                raise StoreError(
                    400, "bad_index_bound",
                    f"{label} {number} is outside the signed 64-bit range",
                    bound=label, value=value)
            return _int_key(number)
        return value.encode("utf-8")

    def _index_def_path(self, gen: int) -> str:
        return os.path.join(self.index_dir, f"i{gen:010d}.json")

    def _index_data_path(self, gen: int, entry_gen: int = 0) -> str:
        return os.path.join(self.index_dir,
                            f"i{gen:010d}.e{entry_gen:05d}.bin")

    def _recover_indexes(self) -> None:
        try:
            names = os.listdir(self.index_dir)
        except FileNotFoundError:
            names = []
        defs: list[int] = []
        entry_gens_by_def: dict[int, list[int]] = {}
        for name in names:
            if name.endswith(".tmp"):
                try:
                    os.unlink(os.path.join(self.index_dir, name))
                except OSError:
                    pass
                continue
            m = re.fullmatch(r"i(\d{10})\.json", name)
            if m:
                defs.append(int(m.group(1)))
                continue
            m = re.fullmatch(r"i(\d{10})\.e(\d{5})\.bin", name)
            if m:
                entry_gens_by_def.setdefault(int(m.group(1)), []).append(
                    int(m.group(2)))
        self.index_gen = max(defs) if defs else 0

        for gen in sorted(defs):
            try:
                with open(self._index_def_path(gen), "rb") as fh:
                    manifest = json.loads(fh.read().decode("utf-8"))
            except (OSError, ValueError):
                continue
            path = manifest.get("path")
            itype = manifest.get("type")
            if (not isinstance(path, str) or not path
                    or itype not in INDEX_TYPES):
                continue
            build_version = int(manifest.get("version", 0))
            state = IndexState(path=path, itype=itype,
                               version=build_version, gen=gen)
            usable = True
            for eg in sorted(entry_gens_by_def.get(gen, [])):
                try:
                    with open(self._index_data_path(gen, eg), "rb") as fh:
                        payload = fh.read()
                    pos = 0
                    while pos < len(payload):
                        key, doc_id, pos = _unpack_entry(payload, pos)
                        state.set_value(doc_id, key)
                except (OSError, ValueError):
                    usable = False
                    break
            if not usable:
                # Unreadable entry file: rebuild from the commit history.
                state = IndexState(path=path, itype=itype, version=0, gen=gen)
            # Reconcile commits newer than the remembered build version.
            # The final bytes for every touched _id live in the recovered
            # index (``self.idx``), which is authoritative even when the
            # original per-version segments were compacted away.
            if state.version < self.version:
                touched: dict[str, bytes | None] = {}
                with self.lock:
                    commits = [self.commits[n] for n in sorted(self.commits)
                               if n > state.version]
                    for commit in commits:
                        for e in commit.get("entries", []):
                            doc_id = e["_id"]
                            if doc_id in touched:
                                continue
                            loc = self.idx.get(doc_id)
                            if loc is None:
                                touched[doc_id] = None
                                continue
                            try:
                                touched[doc_id] = self._read_loc(loc)
                            except (OSError, StoreError):
                                touched[doc_id] = None
                for doc_id, doc_data in touched.items():
                    state.set_value(
                        doc_id,
                        index_key(doc_data, path, itype)
                        if doc_data is not None else None)
                state.version = self.version
            state.finish_build()
            existing = self.indexes.get(path)
            if existing is None or existing.gen < gen:
                self.indexes[path] = state
            self.index_gen = max(self.index_gen, gen)
            kind = manifest.get("kind")
            request_id = manifest.get("request_id")
            if kind == "index" and request_id:
                self.index_receipts[request_id] = manifest

        # Entry files with no sealed definition are half-finished builds.
        for gen, egs in entry_gens_by_def.items():
            if gen in defs:
                continue
            for eg in egs:
                try:
                    os.unlink(self._index_data_path(gen, eg))
                except OSError:
                    pass

    def _sync_state_from_entries(self, state: IndexState,
                                 entries: list[dict[str, Any]],
                                 data_by_id: dict[str, bytes] | None = None
                                 ) -> None:
        """Apply committed winner entries to one index state."""
        for e in entries:
            doc_id = e["_id"]
            if data_by_id is not None and doc_id in data_by_id:
                data: bytes | None = data_by_id[doc_id]
            else:
                try:
                    data = self._read_loc(Loc(e["file"], int(e["offset"]),
                                              int(e["length"])))
                except (OSError, StoreError):
                    continue
            state.set_value(doc_id, index_key(data, state.path, state.itype))

    def _sync_indexes_locked(self, entries: list[dict[str, Any]],
                             data_by_id: dict[str, bytes] | None = None
                             ) -> None:
        """Update every published index from newly committed entries.

        Called under the state lock with the segment holding the new bytes
        already durable, so this only mutates in-memory sorted lists.  Any
        in-flight build is also updated (and the touched ids remembered) so
        it can merge them against its own scan without losing a write.
        """
        for state in list(self.indexes.values()) + \
                list(self._building_states.values()):
            self._sync_state_from_entries(state, entries, data_by_id)
            if state.path in self._building:
                for e in entries:
                    state.dirty.add(e["_id"])

    def get_index_receipt(self, ticket: str) -> dict[str, Any] | None:
        with self.lock:
            return self.index_receipts.get(ticket)

    def index_info(self, path: str) -> dict[str, Any] | None:
        with self.lock:
            st = self.indexes.get(path)
            if st is None:
                return None
            return {"path": st.path, "type": st.itype,
                    "entries": len(st.entries), "version": st.version,
                    "current_version": self.version}

    def list_indexes(self) -> list[dict[str, Any]]:
        with self.lock:
            building = set(self._building)
            return [{
                "path": st.path,
                "type": st.itype,
                "entries": len(st.entries),
                "version": st.version,
                "current_version": self.version,
                "building": st.path in building,
            } for st in sorted(self.indexes.values(), key=lambda s: s.path)]

    @staticmethod
    def validate_index_args(path: Any, itype: Any) -> None:
        if not isinstance(path, str) or not path:
            raise StoreError(400, "bad_index_path",
                             "index path must be a non-empty dot path")
        parts = path.split(".")
        if any(p == "" for p in parts):
            raise StoreError(400, "bad_index_path",
                             f"invalid dot path {path!r}: empty segment")
        if parts[0] == "_id":
            raise StoreError(400, "bad_index_path",
                             "indexes may not target the _id field")
        if itype not in INDEX_TYPES:
            raise StoreError(
                400, "bad_index_type",
                f"index type must be one of {list(INDEX_TYPES)}, got "
                f"{itype!r}", allowed=list(INDEX_TYPES))

    def create_index(self, ticket: str, path: str, itype: str,
                     fingerprint: str) -> tuple[dict[str, Any], str]:
        """Build or replay a persistent index; returns ``(result, outcome)``.

        The document version is left untouched.  The (possibly slow) scan
        reads a pinned snapshot outside the state lock, so concurrent writes,
        deletes and compaction keep flowing.  Commits that land during the
        build are folded into the in-flight state under the lock, then the
        entry file is written and the sealed definition published.
        """
        self.validate_index_args(path, itype)
        with self.lock:
            existing = self.index_receipts.get(ticket)
            if existing is not None:
                if (existing.get("kind") == "index"
                        and existing.get("path") == path
                        and existing.get("type") == itype):
                    return self._index_receipt_view(existing, True), "replay"
                raise StoreError(
                    409, "request_id_conflict",
                    f"request id {ticket!r} was already used for a different "
                    "request", request_id=ticket,
                    original_version=existing.get("version"))
            if path in self.indexes or path in self._building_states:
                current = self.indexes.get(path) or \
                    self._building_states.get(path)
                if current is not None and current.itype != itype:
                    raise StoreError(
                        409, "index_type_conflict",
                        f"an index on {path!r} already exists with type "
                        f"{current.itype!r}", path=path,
                        existing_type=current.itype, requested_type=itype)
                raise StoreError(
                    409, "index_exists",
                    f"an index on {path!r} already exists", path=path,
                    existing_type=current.itype if current else None,
                    requested_type=itype)
            gen = self.index_gen + 1
            self.index_gen = gen
            self._building.add(path)
            snap = self.acquire_snapshot()
            state = IndexState(path=path, itype=itype,
                               version=snap.version, gen=gen)
            # Registered under the same lock as the snapshot so any commit
            # after this point is folded into ``state`` by
            # ``_sync_indexes_locked`` and flagged in ``dirty``.
            self._building_states[path] = state

        final = self._index_data_path(gen, 0)
        tmp = final + f".{uuid.uuid4().hex}.tmp"
        # Scanned keys are spooled to a temp file, so a build's extra memory
        # is one document (or one key) at a time rather than the whole
        # archive: ``(offset,length)`` records plus the sorted result.
        scan_path = os.path.join(self.tmp_dir,
                                 f"idxscan-{gen:010d}-{uuid.uuid4().hex}.tmp")
        try:
            # Slow part: read the snapshot's raw documents without the lock,
            # hashing each into a small spool file.  Never holds them all.
            with open(scan_path, "wb") as scan:
                for doc_id, loc in snap.items:
                    try:
                        data = self._read_loc(loc)
                    except (OSError, StoreError):
                        continue
                    key = index_key(data, path, itype)
                    if key is None:
                        continue
                    scan.write(struct.pack(">I", len(doc_id))
                               + doc_id.encode("utf-8")
                               + struct.pack(">I", len(key)) + key)
            with self.lock:
                # Apply the scan unless a concurrent commit overwrote the id
                # (dirty).  Those ids stay dirty so the serialize loop
                # below re-reads their final bytes.
                with open(scan_path, "rb") as scan:
                    while True:
                        head = scan.read(4)
                        if len(head) < 4:
                            break
                        (idlen,) = struct.unpack(">I", head)
                        doc_id = scan.read(idlen).decode("utf-8")
                        (klen,) = struct.unpack(">I", scan.read(4))
                        key = scan.read(klen)
                        if doc_id in state.dirty:
                            continue  # a concurrent commit already won
                        state.set_value(doc_id, key)
                state.version = self.version
                state.finish_build()

            # Serialize + fsync outside the lock.  Concurrent commits
            # already update ``state`` and mark ``dirty``; drain it before
            # writing.  If a commit lands after the drain, retry a bounded
            # number of times, then take the lock and write once so the
            # build is guaranteed to include every commit submitted while it
            # was running.
            attempts = 0
            while True:
                attempts += 1
                with self.lock:
                    serialized_version = self.version
                    self._drain_build_dirty_locked(state)
                    payload = state.to_bytes()
                with open(tmp, "wb") as out:
                    out.write(payload)
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(tmp, final)
                fsync_dir(self.index_dir)
                with self.lock:
                    if self.version == serialized_version:
                        break
                    if attempts > 3:
                        # Stop writers briefly, write the exact final
                        # bytes, then seal.
                        self._drain_build_dirty_locked(state)
                        state.version = self.version
                        state.finish_build()
                        self._write_index_payload_locked(state, final, tmp)
                        serialized_version = self.version
                        break

            with self.lock:
                state.version = serialized_version
                manifest = {
                    "gen": gen,
                    "path": path,
                    "type": itype,
                    "kind": "index",
                    "version": state.version,
                    "entries": len(state.entries),
                    "created_at": now_iso(),
                    "request_id": ticket,
                    "fingerprint": fingerprint,
                }
                # Seal only after the entry file is durable; on recovery
                # commits newer than ``version`` are replayed.
                self._write_json_atomic(
                    "indexes", f"i{gen:010d}.json", manifest)
                self.index_receipts[ticket] = manifest
                self._building.discard(path)
                self._building_states.pop(path, None)
                self.indexes[path] = state
                self._invalidate_volume()
        except BaseException:
            with self.lock:
                self._building.discard(path)
                if self._building_states.get(path) is state:
                    del self._building_states[path]
            for victim in (tmp, final, scan_path):
                try:
                    os.unlink(victim)
                except OSError:
                    pass
            raise
        finally:
            snap.close()

        return self._index_receipt_view(manifest, False), "created"

    def _drain_build_dirty_locked(self, state: IndexState) -> None:
        """Re-read the latest bytes of ids touched since the build started."""
        for doc_id in list(state.dirty):
            loc = self.idx.get(doc_id)
            try:
                data = self._read_loc(loc) if loc is not None else None
            except (OSError, StoreError):
                data = None
            state.set_value(doc_id, index_key(data, state.path, state.itype)
                            if data is not None else None)
        state.dirty.clear()
        state.version = self.version
        state.finish_build()

    def _write_index_payload_locked(self, state: IndexState,
                                    final: str, tmp: str) -> None:
        with open(tmp, "wb") as out:
            out.write(state.to_bytes())
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, final)
        fsync_dir(self.index_dir)

    def _index_receipt_view(self, manifest: dict[str, Any],
                            idempotent: bool) -> dict[str, Any]:
        out = dict(manifest)
        if idempotent:
            # Replay returns the original build result verbatim (the entry
            # count recorded at build time), regardless of later changes.
            out["entries"] = manifest.get("entries", 0)
        else:
            state = self.indexes.get(manifest.get("path"))
            out["entries"] = len(state.entries) if state is not None else 0
        out["version"] = manifest.get("version", 0)
        out["current_version"] = self.version
        out["idempotent"] = idempotent
        return out

    def drop_index(self, path: str) -> dict[str, Any]:
        with self.lock:
            if path in self._building_states:
                raise StoreError(
                    409, "index_building",
                    f"index on {path!r} is still being built; retry the "
                    "drop once it is sealed", path=path)
            state = self.indexes.get(path)
            if state is None:
                raise StoreError(404, "index_not_found",
                                 f"no index defined on {path!r}", path=path)
            del self.indexes[path]
            gen = state.gen
        try:
            os.unlink(self._index_def_path(gen))
        except OSError:
            pass
        try:
            for name in os.listdir(self.index_dir):
                if re.fullmatch(rf"i{gen:010d}\.e\d{{5}}\.bin", name):
                    try:
                        os.unlink(os.path.join(self.index_dir, name))
                    except OSError:
                        pass
        except FileNotFoundError:
            pass
        fsync_dir(self.index_dir)
        self._invalidate_volume()
        return {"path": path, "type": state.itype, "dropped": True,
                "generation": gen, "entries_removed": len(state.entries)}

    def acquire_index_snapshot(self, path: str, key_min: bytes | None,
                               key_max: bytes | None
                               ) -> tuple[Snapshot, list[tuple[str, Loc]]] | None:
        """Pin the document locations matched by an index range query.

        Returns ``None`` when no index exists for ``path``.  Matches are
        ordered by indexed value, then ``_id`` (the index key order).
        """
        with self.lock:
            state = self.indexes.get(path)
            if state is None:
                return None
            items: list[tuple[str, Loc]] = []
            for doc_id in state.range_scan(key_min, key_max):
                loc = self.idx.get(doc_id)
                if loc is not None:
                    items.append((doc_id, loc))
            snap = Snapshot(self.version, items, self.pins)
            self.pins.acquire(snap._files)
            with self.pins._lock:
                self.pins.snapshots += 1
            return snap, items

    # -- compaction & garbage collection ----------------------------------

    def compact_and_gc(self) -> dict[str, Any]:
        """Run one compaction + GC cycle.  Serialized across threads."""
        if not self._compact_lock.acquire(timeout=300):
            raise StoreError(503, "compaction_busy",
                             "another compaction is still running")
        try:
            with self.lock:
                self.compact_active = True
                self.compact_last_started = now_iso()
                self.compact_last_error = None
            try:
                result = self._compact_once()
                removed = self.gc_obsolete()
                result["gc_removed"] = len(removed)
                result["gc_files"] = removed
                self._invalidate_volume()
                return result
            except Exception as exc:
                self.compact_last_error = f"{type(exc).__name__}: {exc}"
                raise
            finally:
                with self.lock:
                    self.compact_active = False
                    self.compact_runs += 1
                    self.compact_last_finished = now_iso()
        finally:
            self._compact_lock.release()

    def _compact_once(self) -> dict[str, Any]:
        with self.lock:
            snapshot = dict(self.idx)
            version_at_start = self.version
            gen = self.compact_gen + 1
            # Pin every file the edit snapshot reads, so the maintenance
            # GC cannot reclaim a compact file while we are copying it.
            pins = self.pins
            pinned = {loc.file for loc in snapshot.values()}
            pins.acquire(pinned)

        c_rel = f"compact/c{gen:010d}.bson"
        tmp_rel = f"tmp/c{gen:010d}.bson.tmp"
        tmp_path = self._path(tmp_rel)
        os.makedirs(self.compact_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        entries: list[dict[str, Any]] = []
        live_bytes = 0
        final_c = self._path(c_rel)
        try:
            with open(tmp_path, "wb") as out:
                for doc_id in sorted(snapshot):
                    loc = snapshot[doc_id]
                    data = self._read_loc(loc)
                    off = out.tell()
                    out.write(data)
                    entries.append({
                        "_id": doc_id, "file": c_rel,
                        "offset": off, "length": len(data),
                    })
                    live_bytes += len(data)
                out.flush()
                os.fsync(out.fileno())

            os.replace(tmp_path, final_c)
            fsync_file(final_c)
            fsync_dir(self.compact_dir)
            # Pin the freshly written compact file right away: it is not yet
            # referenced by the index, so a concurrent GC must not reap it
            # between this rename and the index switch below.
            pinned.add(c_rel)
            pins.acquire({c_rel})

            manifest = {
                "generation": gen,
                "version": version_at_start,
                "file": c_rel,
                "entries": entries,
                "live_bytes": live_bytes,
                "created_at": now_iso(),
            }
            self._write_json_atomic("meta", f"c{gen:010d}.json", manifest)

            with self.lock:
                new_idx: dict[str, Loc] = {
                    e["_id"]: Loc(c_rel, int(e["offset"]), int(e["length"]))
                    for e in entries
                }
                # Replay commits that landed while compaction was writing.
                for n in range(version_at_start + 1, self.version + 1):
                    commit = self.commits.get(n)
                    if commit is None:
                        continue
                    for e in commit.get("entries", []):
                        new_idx[e["_id"]] = Loc(
                            e["file"], int(e["offset"]), int(e["length"]))

                self.idx = new_idx
                self.compact_gen = gen
                self.compact_version = version_at_start
                self.compact_base = {
                    e["_id"]: Loc(c_rel, int(e["offset"]), int(e["length"]))
                    for e in entries
                }
                self.compact_last_generation = gen
                self.compact_last_version = version_at_start
                self.compact_last_live_bytes = live_bytes
        finally:
            # Release read pins only after the published index no longer
            # references the old files (and the new file is either live or
            # cleaned up below).  Otherwise a concurrent GC could delete a
            # file still used by the live index.
            pins.release(pinned)
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

        return {
            "generation": gen,
            "version": version_at_start,
            "documents": len(entries),
            "live_bytes": live_bytes,
            "compact_file": c_rel,
        }

    def gc_obsolete(self) -> list[str]:
        """Delete data files no longer reachable from the index and unpinned."""
        with self.lock:
            referenced = {loc.file for loc in self.idx.values()}
        pinned = self.pins.pinned_files()
        keep = referenced | pinned
        removed: list[str] = []

        for subdir, pattern in (("segments", _VDATA_RE),
                                ("compact", _CDATA_RE)):
            directory = os.path.join(self.data_dir, subdir)
            if not os.path.isdir(directory):
                continue
            for name in os.listdir(directory):
                if not pattern.search(name):
                    continue
                rel = f"{subdir}/{name}"
                if rel in keep:
                    continue
                try:
                    os.unlink(os.path.join(directory, name))
                    removed.append(rel)
                except FileNotFoundError:
                    continue
                except OSError:
                    continue

        # Reap crash leftovers in tmp (never touch files that are actively
        # being written by another thread; our own staging names are unique
        # and short-lived, so stale tmp files are safe to remove).
        try:
            for name in os.listdir(self.tmp_dir):
                if name.startswith("."):
                    continue
                path = os.path.join(self.tmp_dir, name)
                try:
                    age = time.time() - os.path.getmtime(path)
                except OSError:
                    continue
                if age > 300:  # only old leftovers
                    try:
                        os.unlink(path)
                        removed.append(f"tmp/{name}")
                    except OSError:
                        pass
        except FileNotFoundError:
            pass

        if removed:
            self._invalidate_volume()
        return removed

    # -- observability -----------------------------------------------------

    def stats(self) -> dict[str, Any]:
        with self.lock:
            version = self.version
            documents = len(self.idx)
            live_bytes = sum(loc.length for loc in self.idx.values())
            compaction = {
                "active": self.compact_active,
                "runs": self.compact_runs,
                "generation": self.compact_gen,
                "compacted_version": self.compact_version,
                "last_generation": self.compact_last_generation,
                "last_version": self.compact_last_version,
                "last_live_bytes": self.compact_last_live_bytes,
                "last_started_at": self.compact_last_started,
                "last_finished_at": self.compact_last_finished,
                "last_error": self.compact_last_error,
            }
            receipts = len(self.receipts)
        volume = self.volume_bytes()
        return {
            "ok": True,
            "service": "bson-archive",
            "version": version,
            "documents": documents,
            "live_bytes": live_bytes,
            "volume_bytes": volume,
            "data_dir": self.data_dir,
            "receipts": receipts,
            "pinned_exports": self.pins.snapshots,
            "compaction": compaction,
            "limits": {
                "max_doc_bytes": self.max_doc_bytes,
                "max_depth": self.max_depth,
                "compact_every": self.compact_every,
            },
            "disk_budget": {
                "max_volume_for_live": int(live_bytes * 1.2 + 2 * 1024 * 1024),
                "within_budget": volume <= int(live_bytes * 1.2 + 2 * 1024 * 1024),
            },
        }


# Re-exported for convenience in tests.
__all__ = [
    "Store", "StoreError", "TicketConflict", "Snapshot", "Loc",
    "fsync_dir", "hashlib", "shutil",
]
