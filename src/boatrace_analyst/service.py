"""Coordinate retrieval, raw-first capture, validation, and persistence."""

from __future__ import annotations

import hashlib
import uuid

from .config import AppConfig
from .models import (
    FetchResponse, FetchStatus, FindingScope, FindingSeverity, PersistenceStatus, RunResult,
    ValidationFinding, ValidationStatus,
)
from .postgres import PostgresHistoryRepository
from .repository import HistoryRepository, JsonlHistoryRepository, PersistenceError, RawPayloadStore, repository_for
from .sources import (
    CalendarEvidenceProvider, DateJsonSource, UnconfirmedCalendarProvider, dated_url, utc_now,
)
from .status import build_venue_outcomes
from .validation import (
    AGGREGATION_VERSION, SCHEMA_VERSION, VALIDATOR_VERSION,
    ValidationReport, aggregate_findings, validate_payload,
)


def run_ingestion(
    config: AppConfig,
    source: DateJsonSource | None = None,
    calendar_provider: CalendarEvidenceProvider | None = None,
    repository: HistoryRepository | None = None,
) -> RunResult:
    selected_repository = repository if repository is not None else repository_for(config)
    if isinstance(selected_repository, PostgresHistoryRepository):
        if not config.db_write_enabled or not config.database_url:
            raise PermissionError("AppConfig does not enable PostgreSQL writes")
        selected_repository.ensure_write_enabled(config.database_url)

    source = source or DateJsonSource()
    calendar_provider = calendar_provider or UnconfirmedCalendarProvider()
    try:
        response = source.fetch(config.target_date)
    except Exception as exc:
        now = utc_now()
        response = FetchResponse(
            source_url=dated_url(config.target_date), requested_at=now, retrieved_at=now,
            http_status=None, body=None, error_code="source_exception",
            error_message=f"Source retrieval raised {type(exc).__name__}",
        )

    payload_sha256 = hashlib.sha256(response.body).hexdigest() if response.body is not None else None
    raw_record: dict[str, object] | None = None
    persistence_errors: list[str] = []
    if response.body is not None:
        try:
            raw_record = RawPayloadStore(config.raw_data_path, config.raw_data_ref).save(
                response.body, payload_sha256,
            )
        except Exception as exc:
            persistence_errors.append(f"raw_payload: {type(exc).__name__}: {exc}")

    report: ValidationReport | None = None
    if response.body is not None:
        try:
            report = validate_payload(response.body, config.target_date)
        except Exception as exc:
            finding = ValidationFinding(
                FindingScope.FILE, FindingSeverity.ERROR, "validation_runtime_error", "$",
                f"Validation raised {type(exc).__name__}; raw response bytes were retained when possible",
            )
            report = ValidationReport(
                document=None, file_status=ValidationStatus.INVALID, findings=[finding],
                prediction_status=ValidationStatus.INVALID, validation_status=ValidationStatus.INVALID,
                preview_status=ValidationStatus.INVALID, result_status=ValidationStatus.INVALID,
            )

    outcomes = build_venue_outcomes(response, report, config.target_date, calendar_provider)
    outcome_findings = [finding for outcome in outcomes for finding in outcome.findings]
    outcome_finding_ids = {id(finding) for finding in outcome_findings}
    findings = [finding for finding in (report.findings if report else []) if id(finding) not in outcome_finding_ids]
    findings.extend(outcome_findings)
    if response.error_code:
        findings.append(ValidationFinding(
            FindingScope.FILE, FindingSeverity.ERROR, response.error_code, "$",
            response.error_message or "Source request failed",
        ))

    if response.fetch_status is FetchStatus.FAILED:
        validation_status = ValidationStatus.UNCONFIRMED
        prediction_status = ValidationStatus.UNCONFIRMED
        preview_status = ValidationStatus.UNCONFIRMED
        result_status = ValidationStatus.UNCONFIRMED
    elif report is None:
        validation_status = ValidationStatus.INVALID
        prediction_status = ValidationStatus.INVALID
        preview_status = ValidationStatus.INVALID
        result_status = ValidationStatus.INVALID
    else:
        validation_status = report.validation_status
        prediction_status = report.prediction_status
        preview_status = report.preview_status
        result_status = report.result_status
        if any(outcome.validation_status is ValidationStatus.INVALID for outcome in outcomes):
            validation_status = ValidationStatus.INVALID
        elif validation_status is ValidationStatus.VALID and any(
            outcome.validation_status is ValidationStatus.UNCONFIRMED for outcome in outcomes
        ):
            validation_status = ValidationStatus.UNCONFIRMED

    aggregates, total = aggregate_findings(findings)
    result = RunResult(
        run_id=str(uuid.uuid4()), target_date=config.target_date, source_url=response.source_url,
        requested_at=response.requested_at, retrieved_at=response.retrieved_at,
        fetch_status=response.fetch_status, validation_status=validation_status,
        http_status=response.http_status, payload_sha256=payload_sha256, outcomes=outcomes,
        findings=findings, finding_aggregates=aggregates, finding_total_occurrences=total,
        prediction_status=prediction_status, preview_validation_status=preview_status,
        result_validation_status=result_status, validator_version=VALIDATOR_VERSION,
        schema_version=SCHEMA_VERSION, aggregation_version=AGGREGATION_VERSION,
        persistence_errors=persistence_errors,
    )
    if raw_record is not None:
        result.raw_payload_saved = bool(raw_record["raw_payload_saved"])
        result.raw_payload_size = int(raw_record["raw_payload_size"])
        result.compressed_payload_size = int(raw_record["compressed_payload_size"])
        result.raw_payload_ref = str(raw_record["raw_payload_ref"])
        result.raw_payload_root_ref = str(raw_record["raw_payload_root_ref"])

    if persistence_errors:
        result.persistence_status = PersistenceStatus.PARTIAL.value
        _append_local_summary(result, config, response.body)
        return result

    if isinstance(selected_repository, JsonlHistoryRepository):
        result.persistence_status = PersistenceStatus.LOCAL_SAVED.value
        _append_local_summary(result, config, response.body)
        return result

    result.persistence_status = PersistenceStatus.POSTGRES_SAVED.value
    try:
        selected_repository.append(result, response.body)
    except Exception as exc:
        result.persistence_status = PersistenceStatus.PARTIAL.value
        result.persistence_errors.append(
            f"postgres: write outcome unconfirmed ({type(exc).__name__}); local summary appended"
        )
        _append_local_summary(result, config, response.body)
    return result


def _append_local_summary(result: RunResult, config: AppConfig, raw_payload: bytes | None) -> None:
    try:
        JsonlHistoryRepository(config.history_path).append(result, raw_payload)
    except PersistenceError as exc:
        result.persistence_status = PersistenceStatus.FAILED.value
        result.persistence_errors.append(f"ndjson: {type(exc).__name__}: {exc}")
