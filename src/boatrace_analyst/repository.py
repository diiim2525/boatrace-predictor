"""Append-only summaries and content-addressed gzip snapshots outside the repo."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Protocol
from urllib.parse import unquote, urlparse

from .config import AppConfig, raw_data_reference
from .models import RunResult


class PersistenceError(RuntimeError):
    """A report or its raw source could not be persisted as claimed."""


class HistoryRepository(Protocol):
    def append(self, result: RunResult, raw_payload: bytes | None) -> str:
        """Append one run summary and return its persistence status."""


class RawPayloadStore:
    """Write immutable gzip snapshots as raw/<sha256>.json.gz."""

    def __init__(self, root: Path, root_ref: str | None = None) -> None:
        self.root = root.resolve()
        self.root_ref = raw_data_reference(self.root, root_ref)
        _assert_outside_repository(self.root, "Raw JSON")

    def save(self, payload: bytes, expected_sha256: str | None = None) -> dict[str, object]:
        digest = hashlib.sha256(payload).hexdigest()
        if expected_sha256 is not None and digest != expected_sha256:
            raise PersistenceError("Raw payload SHA256 does not match the run record")
        raw_dir = self.root / "raw"
        path = raw_dir / f"{digest}.json.gz"
        raw_dir.mkdir(parents=True, exist_ok=True)
        _assert_outside_repository(path, "Raw JSON")

        if path.exists():
            _verify_gzip(path, digest, payload)
        else:
            compressed = gzip.compress(payload, mtime=0)
            descriptor, temporary_name = tempfile.mkstemp(prefix=f".{digest}.", suffix=".tmp", dir=raw_dir)
            temporary_path = Path(temporary_name)
            try:
                stream = os.fdopen(descriptor, "wb")
                descriptor = -1
                with stream:
                    stream.write(compressed)
                    stream.flush()
                    os.fsync(stream.fileno())
                _verify_gzip(temporary_path, digest, payload)
                try:
                    os.link(temporary_path, path)
                except FileExistsError:
                    # Another writer published a complete final path; verify before reuse.
                    _verify_gzip(path, digest, payload)
                else:
                    _verify_gzip(path, digest, payload)
                    _fsync_directory(raw_dir)
            except Exception as exc:
                raise PersistenceError(f"Could not save and verify raw gzip payload: {type(exc).__name__}") from exc
            finally:
                try:
                    if descriptor >= 0:
                        os.close(descriptor)
                finally:
                    try:
                        temporary_path.unlink()
                    except FileNotFoundError:
                        pass
                    except OSError as exc:
                        raise PersistenceError(f"Could not remove temporary gzip file: {type(exc).__name__}") from exc

        compressed_size = path.stat().st_size
        return {
            "payload_sha256": digest,
            "raw_payload_saved": True,
            "raw_payload_size": len(payload),
            "compressed_payload_size": compressed_size,
            "raw_payload_ref": f"raw/{digest}.json.gz",
            "raw_payload_root_ref": self.root_ref,
        }


class JsonlHistoryRepository:
    def __init__(self, path: Path) -> None:
        self.path = path.resolve()

    def append(self, result: RunResult, raw_payload: bytes | None) -> str:
        _assert_outside_repository(self.path, "Local NDJSON")
        if raw_payload is not None:
            digest = hashlib.sha256(raw_payload).hexdigest()
            if result.payload_sha256 != digest:
                raise PersistenceError("NDJSON run SHA256 does not match the raw payload")
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            line = json.dumps(result.to_dict(), ensure_ascii=False, separators=(",", ":")) + "\n"
            descriptor = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(descriptor, "a", encoding="utf-8") as stream:
                stream.write(line)
                stream.flush()
                os.fsync(stream.fileno())
        except (OSError, TypeError, ValueError) as exc:
            raise PersistenceError(f"Could not append NDJSON run summary: {type(exc).__name__}") from exc
        return result.persistence_status


def repository_for(config: AppConfig) -> HistoryRepository:
    if config.db_write_enabled and config.database_url:
        from .postgres import PostgresHistoryRepository

        # The repository constructor independently checks the live process environment.
        return PostgresHistoryRepository(config.database_url)
    return JsonlHistoryRepository(config.history_path)


def _verify_gzip(path: Path, expected_sha256: str, expected_payload: bytes | None = None) -> None:
    try:
        with gzip.open(path, "rb") as stream:
            restored = stream.read()
    except (OSError, EOFError) as exc:
        raise PersistenceError(f"Existing raw gzip is corrupt: {path.name}") from exc
    actual_sha256 = hashlib.sha256(restored).hexdigest()
    if actual_sha256 != expected_sha256 or (expected_payload is not None and restored != expected_payload):
        raise PersistenceError(f"Existing raw gzip failed SHA256 verification: {path.name}")


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def resolve_raw_payload_path(
    root_ref: str,
    payload_ref: str,
    *,
    artifact_root: Path | None = None,
    artifact_name: str | None = None,
) -> Path:
    """Resolve the NDJSON root and relative raw ref without network access."""
    relative = Path(payload_ref)
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Raw payload reference must be a safe relative path")
    if root_ref == "~":
        root = Path.home()
    elif root_ref.startswith("~/"):
        root = Path.home() / root_ref[2:]
    elif root_ref.startswith("file://"):
        parsed = urlparse(root_ref)
        if parsed.netloc not in {"", "localhost"}:
            raise ValueError("Remote file URI authorities are not supported")
        root = Path(unquote(parsed.path))
    elif root_ref.startswith("artifact://"):
        parsed = urlparse(root_ref)
        if parsed.path not in {"", "/"} or parsed.query or parsed.fragment:
            raise ValueError("Artifact reference must name the uploaded artifact root")
        if artifact_root is None or not artifact_name:
            raise ValueError("Artifact reference resolution requires its extracted root and artifact name")
        if parsed.netloc != artifact_name:
            raise ValueError("Downloaded artifact name does not match the NDJSON reference")
        root = artifact_root.resolve()
    else:
        raise ValueError("Raw payload root reference cannot be resolved in this context")
    return (root / relative).resolve()


def _assert_outside_repository(path: Path, label: str) -> None:
    from .config import REPOSITORY_ROOT

    try:
        path.resolve().relative_to(REPOSITORY_ROOT)
    except ValueError:
        return
    raise ValueError(f"{label} must be stored outside the repository")
