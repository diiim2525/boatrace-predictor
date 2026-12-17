"""Runtime configuration. Database writes require two explicit settings."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from urllib.parse import unquote, urlparse
from zoneinfo import ZoneInfo


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
JAPAN_TZ = ZoneInfo("Asia/Tokyo")


def database_write_enabled(environ: Mapping[str, str] | None = None) -> bool:
    values = os.environ if environ is None else environ
    return bool(values.get("DATABASE_URL", "").strip()) and (
        values.get("PHASE1_DB_WRITE_ENABLED", "").strip().lower() == "true"
    )


def require_database_write_permission(
    database_url: str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> str:
    """Return the configured DSN only when both database gates are enabled."""
    values = os.environ if environ is None else environ
    configured_url = values.get("DATABASE_URL", "").strip()
    if not configured_url:
        raise PermissionError("DATABASE_URL is not configured; PostgreSQL access is disabled")
    if values.get("PHASE1_DB_WRITE_ENABLED", "").strip().lower() != "true":
        raise PermissionError("PHASE1_DB_WRITE_ENABLED is not true; PostgreSQL writes are disabled")
    if database_url is not None and database_url.strip() != configured_url:
        raise PermissionError("Repository DATABASE_URL does not match the enabled configuration")
    return configured_url


def parse_target_date(value: str | date | None) -> date:
    if isinstance(value, date):
        return value
    if value:
        return date.fromisoformat(value)
    return datetime.now(JAPAN_TZ).date()


@dataclass(frozen=True)
class AppConfig:
    target_date: date
    database_url: str | None
    db_write_enabled: bool
    history_path: Path
    raw_data_path: Path
    raw_data_ref: str

    @classmethod
    def from_environment(
        cls,
        target_date: str | date | None = None,
        environ: dict[str, str] | None = None,
    ) -> "AppConfig":
        values = os.environ if environ is None else environ
        database_url = values.get("DATABASE_URL", "").strip() or None
        configured_path = values.get("PHASE1_LOCAL_HISTORY_PATH", "").strip()
        configured_raw_path = values.get("PHASE1_RAW_DATA_DIR", "").strip()
        configured_raw_ref = values.get("PHASE1_RAW_DATA_REF", "").strip() or None
        if configured_path:
            history_path = Path(configured_path).expanduser().resolve()
        else:
            history_path = (
                Path.home() / ".local" / "state" / "boatrace-analyst" / "history.ndjson"
            ).resolve()
        _ensure_external_history_path(history_path)
        raw_data_path = (
            Path(configured_raw_path).expanduser().resolve()
            if configured_raw_path
            else (Path.home() / ".local" / "state" / "boatrace-analyst").resolve()
        )
        _ensure_external_data_path(raw_data_path)
        if configured_raw_path and not configured_raw_ref:
            try:
                raw_data_path.relative_to(Path.home().resolve())
            except ValueError as exc:
                raise ValueError(
                    "PHASE1_RAW_DATA_REF is required for a raw-data directory outside the home directory"
                ) from exc
        raw_data_ref = raw_data_reference(raw_data_path, configured_raw_ref, environ=values)
        return cls(
            target_date=parse_target_date(target_date),
            database_url=database_url,
            db_write_enabled=database_write_enabled(values),
            history_path=history_path,
            raw_data_path=raw_data_path,
            raw_data_ref=raw_data_ref,
        )


def _ensure_external_history_path(path: Path) -> None:
    try:
        path.relative_to(REPOSITORY_ROOT)
    except ValueError:
        return
    raise ValueError("PHASE1_LOCAL_HISTORY_PATH must be outside the repository")


def _ensure_external_data_path(path: Path) -> None:
    try:
        path.resolve().relative_to(REPOSITORY_ROOT)
    except ValueError:
        return
    raise ValueError("PHASE1_RAW_DATA_DIR must be outside the repository")


def raw_data_reference(
    path: Path,
    configured_ref: str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> str:
    """Return a reference that resolves to the configured raw-data root."""
    resolved = path.resolve()
    values = os.environ if environ is None else environ
    if configured_ref:
        if configured_ref.startswith("file://"):
            parsed = urlparse(configured_ref)
            if parsed.netloc not in {"", "localhost"} or parsed.query or parsed.fragment:
                raise ValueError("PHASE1_RAW_DATA_REF file URI must be a local path without query or fragment")
            ref_path = Path(unquote(parsed.path)).resolve()
            if ref_path != resolved:
                raise ValueError("PHASE1_RAW_DATA_REF does not match PHASE1_RAW_DATA_DIR")
            return resolved.as_uri()

        if configured_ref == "~" or configured_ref.startswith("~/"):
            ref_path = Path(configured_ref).expanduser().resolve()
            if ref_path != resolved:
                raise ValueError("PHASE1_RAW_DATA_REF does not match PHASE1_RAW_DATA_DIR")
            home = Path.home().resolve()
            try:
                relative = resolved.relative_to(home)
            except ValueError as exc:
                raise ValueError("A ~/ raw-data reference must resolve inside the home directory") from exc
            return "~/" + relative.as_posix() if str(relative) != "." else "~"

        if configured_ref.startswith("artifact://"):
            parsed = urlparse(configured_ref)
            artifact_name = parsed.netloc
            if (
                not re.fullmatch(r"[A-Za-z0-9._-]+", artifact_name)
                or parsed.path not in {"", "/"}
                or parsed.query
                or parsed.fragment
            ):
                raise ValueError("PHASE1_RAW_DATA_REF must identify one Actions artifact root")
            runner_temp = values.get("RUNNER_TEMP", "").strip()
            run_id = values.get("GITHUB_RUN_ID", "").strip()
            run_attempt = values.get("GITHUB_RUN_ATTEMPT", "").strip()
            configured_artifact_name = values.get("PHASE1_ARTIFACT_NAME", "").strip()
            configured_artifact_dir = values.get("PHASE1_ARTIFACT_DATA_DIR", "").strip()
            if (
                values.get("GITHUB_ACTIONS", "").strip().lower() != "true"
                or not runner_temp
                or not run_id
                or not run_attempt
                or not configured_artifact_name
                or not configured_artifact_dir
            ):
                raise ValueError("artifact: raw-data references require a GitHub Actions runner")
            if not re.fullmatch(r"[1-9][0-9]*", run_id) or not re.fullmatch(r"[1-9][0-9]*", run_attempt):
                raise ValueError("GitHub run ID and attempt must be positive numeric values")
            expected_artifact_name = f"phase1-run-{run_id}-{run_attempt}"
            if artifact_name != configured_artifact_name or artifact_name != expected_artifact_name:
                raise ValueError("PHASE1_RAW_DATA_REF artifact name does not match the uploaded run artifact")
            artifact_dir = Path(configured_artifact_dir).expanduser().resolve()
            if artifact_dir != resolved:
                raise ValueError("PHASE1_ARTIFACT_DATA_DIR does not match PHASE1_RAW_DATA_DIR")
            runner_root = Path(runner_temp).expanduser().resolve()
            try:
                artifact_dir.relative_to(runner_root)
            except ValueError as exc:
                raise ValueError("PHASE1_ARTIFACT_DATA_DIR must be inside RUNNER_TEMP") from exc
            return "artifact://" + artifact_name

        raise ValueError("PHASE1_RAW_DATA_REF must use a matching file://, ~/, or artifact:// reference")

    try:
        relative = resolved.relative_to(Path.home().resolve())
    except ValueError:
        return resolved.as_uri()
    return "~/" + relative.as_posix() if str(relative) != "." else "~"
