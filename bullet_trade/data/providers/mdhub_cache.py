"""Validated mdhub frames stored as Arrow IPC, never executable pickle data."""

from collections import Counter
import hashlib
import json
import logging
import os
from pathlib import Path
import tempfile

from filelock import FileLock, Timeout
import pandas as pd
import pyarrow as pa
import pyarrow.ipc as ipc


logger = logging.getLogger(__name__)


class MDHubFrameCache:
    # Bump when the source validation, ordering or stored representation changes.
    VERSION = 1

    def __init__(self, directory, source_root):
        self.directory = Path(directory).expanduser().resolve()
        self.source_root = Path(source_root).resolve()
        if self.directory == self.source_root or self.source_root in self.directory.parents:
            raise ValueError("mdhub cache must be outside the read-only source data directory")
        self.stats = Counter()
        self._warned = False

    @staticmethod
    def signature(path):
        stat = path.stat()  # Missing source must fail even when a cache file exists.
        return dict(size=stat.st_size, mtime_ns=stat.st_mtime_ns, ctime_ns=stat.st_ctime_ns,
                    inode=stat.st_ino, device=stat.st_dev)

    @staticmethod
    def _digest(value):
        return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()

    def paths(self, relative, view):
        dataset = self._digest(str(self.source_root))[:24]
        scope = self._digest(view)[:24]
        payload = self.directory / dataset / scope / Path(relative).with_suffix(".arrow")
        return payload, payload.with_suffix(".json")

    def _identity(self, relative, view, signature):
        return dict(version=self.VERSION, source=str(self.source_root / relative),
                    signature=signature, view=view, pandas=pd.__version__, pyarrow=pa.__version__)

    def _cache_warning(self, exc):
        if not self._warned:
            logger.warning("mdhub persistent cache unavailable; using source data: %s", exc)
            self._warned = True

    @staticmethod
    def _atomic_write(path, content):
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=path.name + ".", suffix=".tmp", delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(content)
                stream.flush()
            os.replace(temporary, path)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def get(self, relative, view, build):
        source = self.source_root / relative
        self.signature(source)
        payload, metadata = self.paths(relative, view)
        lock = FileLock(str(payload) + ".lock", timeout=30)
        try:
            payload.parent.mkdir(parents=True, exist_ok=True)
            lock.acquire()
        except (OSError, Timeout) as exc:
            self.stats["unavailable"] += 1
            self._cache_warning(exc)
            return build()
        try:
            signature = self.signature(source)
            identity = self._identity(relative, view, signature)
            if payload.exists() and metadata.exists():
                try:
                    info = json.loads(metadata.read_text())
                    if info["identity"] == identity:
                        content = payload.read_bytes()
                        if hashlib.sha256(content).hexdigest() != info["sha256"]:
                            raise ValueError("Arrow payload checksum mismatch")
                        frame = ipc.open_file(pa.BufferReader(content)).read_all().to_pandas()
                        if len(frame) != info["rows"] or list(frame.columns) != info["columns"]:
                            raise ValueError("Arrow payload structure mismatch")
                        if self.signature(source) != signature:
                            raise RuntimeError(f"mdhub source changed during cache read: {source}")
                        self.stats["hits"] += 1
                        self.stats["bytes_read"] += len(content)
                        return frame
                    self.stats["invalidations"] += 1
                except (OSError, ValueError, KeyError, TypeError, pa.ArrowException):
                    self.stats["corruptions"] += 1
            self.stats["misses"] += 1
            frame = build()  # Source errors are not cache failures: always propagate.
            if self.signature(source) != signature:
                raise RuntimeError(f"mdhub source changed during cache construction: {source}")
            try:
                table = pa.Table.from_pandas(frame, preserve_index=True)
                sink = pa.BufferOutputStream()
                with ipc.new_file(sink, table.schema, options=ipc.IpcWriteOptions(compression="lz4")) as writer:
                    writer.write_table(table)
                content = sink.getvalue().to_pybytes()
                info = dict(identity=identity, rows=len(frame), columns=list(frame.columns),
                            sha256=hashlib.sha256(content).hexdigest())
                # Readers use the same lock; incomplete/crashed writes rebuild on next access.
                self._atomic_write(payload, content)
                self._atomic_write(metadata, json.dumps(info, sort_keys=True).encode())
                self.stats["writes"] += 1
                self.stats["bytes_written"] += len(content)
            except Exception as exc:
                self.stats["write_errors"] += 1
                self._cache_warning(exc)
            return frame
        finally:
            lock.release()
