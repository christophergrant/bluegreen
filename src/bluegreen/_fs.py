"""
Unified filesystem abstraction for Databricks Volumes, DBFS, and local paths.

Backend priority:

1. **dbutils**             — default on Databricks clusters (handles ``/Volumes/``,
                             ``dbfs:/``, and local paths natively via Spark).
2. **WorkspaceClient SDK** — fallback for remote paths when running off-cluster.
3. **pathlib (local)**     — fallback for local development and testing.

Usage::

    from bluegreen._fs import FileIO

    # On a Databricks cluster with dbutils (preferred)
    fs = FileIO(dbutils=dbutils)

    # From a Databricks CLI / SDK context (off-cluster)
    fs = FileIO(ws=WorkspaceClient())

    # Local-only (tests)
    fs = FileIO()

    fs.write_file("/tmp/signal", '{"ts": 1}')
    content = fs.read_file("/tmp/signal")
"""

from __future__ import annotations

import contextlib
import logging
from pathlib import Path

log = logging.getLogger("bluegreen._fs")


def is_remote(path: str) -> bool:
    """True if *path* lives on Databricks (Volumes or DBFS)."""
    return path.startswith("/Volumes/") or path.startswith("dbfs:/")


class FileIO:
    """Thin filesystem facade — dbutils first, SDK fallback, pathlib last.

    Parameters
    ----------
    dbutils:
        ``DBUtils`` instance (available on Databricks clusters).
    ws:
        ``databricks.sdk.WorkspaceClient`` instance.
    """

    def __init__(self, *, dbutils=None, ws=None):
        self._dbutils = dbutils
        self._ws = ws

    # ── public API ────────────────────────────────────────────────────────

    def file_exists(self, path: str) -> bool:
        if self._dbutils:
            try:
                self._dbutils.fs.ls(path)
                return True
            except Exception as exc:
                exc_str = str(exc).lower()
                is_not_found = (
                    "not found" in exc_str
                    or "no such file" in exc_str
                    or "does not exist" in exc_str
                    or "java.io.filenotfoundexception" in exc_str
                )
                if is_not_found:
                    log.debug("file_exists: %s not found via dbutils", path)
                else:
                    log.warning("file_exists: unexpected error checking %s: %s", path, exc)
                return False
        if is_remote(path):
            return self._sdk_file_exists(path)
        return Path(path).exists()

    def read_file(self, path: str) -> str:
        """Read a file and return its stripped contents.

        Raises ``OSError`` if the path cannot be read.
        """
        if self._dbutils:
            return self._dbutils.fs.head(path).strip()
        if is_remote(path):
            return self._sdk_read(path)
        return Path(path).read_text().strip()

    def read_file_safe(self, path: str) -> str | None:
        """Like :meth:`read_file` but returns ``None`` on any failure."""
        try:
            return self.read_file(path)
        except Exception:
            return None

    def write_file(self, path: str, content: str) -> None:
        if self._dbutils:
            self._dbutils.fs.put(path, content, overwrite=True)
            return
        if is_remote(path):
            self._sdk_write(path, content)
            return
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(content)

    def list_dir(self, path: str) -> list[str]:
        """Return entry names in *path*, or ``[]`` if missing."""
        if self._dbutils:
            try:
                return [f.name.rstrip("/") for f in self._dbutils.fs.ls(path)]
            except Exception:
                return []
        if is_remote(path):
            return self._sdk_list(path)
        p = Path(path)
        return [f.name for f in p.iterdir()] if p.is_dir() else []

    def delete_file(self, path: str) -> None:
        if self._dbutils:
            with contextlib.suppress(Exception):
                self._dbutils.fs.rm(path)
            return
        if is_remote(path) and self._ws:
            with contextlib.suppress(Exception):
                self._ws.files.delete(path)
            return
        Path(path).unlink(missing_ok=True)

    # ── SDK fallback helpers (off-cluster only) ───────────────────────────

    def _sdk_file_exists(self, path: str) -> bool:
        if not self._ws:
            return False
        files = getattr(self._ws, "files", None)
        if files is None:
            return False

        def _callable_method(name: str):
            if name not in dir(files):
                return None
            method = getattr(files, name, None)
            return method if callable(method) else None

        # Databricks SDK exposes different metadata calls across versions.
        # Try file metadata first, then directory metadata.
        get_metadata = _callable_method("get_metadata")
        if get_metadata:
            try:
                get_metadata(path)
                return True
            except Exception:
                pass

        get_directory_metadata = _callable_method("get_directory_metadata")
        if get_directory_metadata:
            try:
                get_directory_metadata(path)
                return True
            except Exception:
                pass

        # Backward compatibility with older SDKs.
        get_status = _callable_method("get_status")
        if get_status:
            try:
                get_status(path)
                return True
            except Exception:
                pass

        # Final fallback for environments where metadata methods are unavailable:
        # list parent directory and check for the target name.
        parent, _, leaf = path.rstrip("/").rpartition("/")
        if parent and leaf:
            try:
                names = [f.name.rstrip("/") for f in files.list_directory_contents(parent)]
                return leaf in names
            except Exception:
                pass
        return False

    def _sdk_read(self, path: str) -> str:
        if not self._ws:
            raise OSError(f"Cannot read remote path without dbutils or SDK: {path}")
        resp = self._ws.files.download(path)
        return resp.contents.read().decode().strip()

    def _sdk_write(self, path: str, content: str) -> None:
        if not self._ws:
            raise OSError(f"Cannot write remote path without dbutils or SDK: {path}")
        import io

        self._ws.files.upload(path, io.BytesIO(content.encode()), overwrite=True)

    def _sdk_list(self, path: str) -> list[str]:
        if not self._ws:
            return []
        try:
            return [f.name.rstrip("/") for f in self._ws.files.list_directory_contents(path)]
        except Exception:
            return []
