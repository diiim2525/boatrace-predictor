"""Shared records and explicit state values for Phase 1."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import date
from enum import Enum
from typing import Any


class TextEnum(str, Enum):
    """An enum that serializes to its stable string value."""


class FetchStatus(TextEnum):
    NOT_ATTEMPTED = "not_attempted"
    SUCCESS = "success"
    FAILED = "failed"


class JsonPresence(TextEnum):
    PRESENT = "present"
    ABSENT = "absent"
    NOT_OBSERVED = "not_observed"


class DataStatus(TextEnum):
    NOT_ATTEMPTED = "not_attempted"
    FETCH_FAILED = "fetch_failed"
    JSON_ABSENT = "json_absent"
    SUCCESS = "success"
    INVALID = "invalid"


class ValidationStatus(TextEnum):
    VALID = "valid"
    INVALID = "invalid"
    UNCONFIRMED = "unconfirmed"


class PersistenceStatus(TextEnum):
    LOCAL_SAVED = "local_saved"
    POSTGRES_SAVED = "postgres_saved"
    PARTIAL = "partial"
    FAILED = "failed"
    NOT_SAVED = "not_saved"


class CalendarStatus(TextEnum):
    SCHEDULED = "scheduled"
    NO_EVENT = "no_event"
    UNCONFIRMED = "unconfirmed"


class FindingScope(TextEnum):
    FILE = "file"
    RACE = "race"
    FIELD = "field"


class FindingSeverity(TextEnum):
    ERROR = "error"
    UNCONFIRMED = "unconfirmed"
    INFO = "info"


@dataclass(frozen=True)
class FetchResponse:
    source_url: str
    requested_at: str
    retrieved_at: str
    http_status: int | None
    body: bytes | None
    error_code: str | None = None
    error_message: str | None = None

    @property
    def fetch_status(self) -> FetchStatus:
        return FetchStatus.SUCCESS if self.body is not None and self.error_code is None else FetchStatus.FAILED


@dataclass(frozen=True)
class ValidationFinding:
    scope: FindingScope
    severity: FindingSeverity
    code: str
    field_path: str
    message: str
    venue_code: int | None = None
    race_number: int | None = None
    expected_type: str | None = None
    actual_type: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {key: _enum_value(value) for key, value in asdict(self).items()}


@dataclass(frozen=True)
class FindingAggregate:
    finding_code: str
    field_name: str
    scope: FindingScope
    venue_code: int | None
    parent_object: str
    expected_type: str | None
    actual_type: str | None
    severity: str
    occurrence_count: int
    affected_race_count: int
    unique_path_count: int
    representative_json_paths: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        result = asdict(self)
        result["scope"] = self.scope.value
        return result


@dataclass
class VenueOutcome:
    venue_code: int
    venue_name: str
    fetch_status: FetchStatus
    json_presence: JsonPresence
    validation_status: ValidationStatus
    calendar_status: CalendarStatus = CalendarStatus.UNCONFIRMED
    race_count: int | None = None
    calendar_source: str | None = None
    calendar_evidence: str | None = None
    findings: list[ValidationFinding] = field(default_factory=list)

    @property
    def data_status(self) -> DataStatus:
        if self.fetch_status is FetchStatus.NOT_ATTEMPTED:
            return DataStatus.NOT_ATTEMPTED
        if self.fetch_status is FetchStatus.FAILED:
            return DataStatus.FETCH_FAILED
        if self.json_presence is JsonPresence.ABSENT:
            return DataStatus.JSON_ABSENT
        if self.json_presence is JsonPresence.PRESENT:
            return DataStatus.SUCCESS
        return DataStatus.INVALID

    def to_dict(self) -> dict[str, Any]:
        return {
            "venue_code": self.venue_code,
            "venue_name": self.venue_name,
            "json_presence": self.json_presence.value,
            "data_status": self.data_status.value,
            "validation_status": self.validation_status.value,
            "calendar_status": self.calendar_status.value,
            "race_count": self.race_count,
            "calendar_source": self.calendar_source,
            "calendar_evidence": self.calendar_evidence,
        }


def summarize_venue_outcomes(
    outcomes: list[VenueOutcome],
    daily_json_fetch_status: FetchStatus | str | None = None,
) -> dict[str, Any]:
    """Summarize one daily JSON response separately from each venue's JSON presence."""
    json_states = tuple(state.value for state in JsonPresence)
    calendar_states = tuple(state.value for state in CalendarStatus)
    validation_states = tuple(state.value for state in ValidationStatus)

    json_calendar_combinations = {
        json_state: {
            calendar_state: sum(
                outcome.json_presence.value == json_state
                and outcome.calendar_status.value == calendar_state
                for outcome in outcomes
            )
            for calendar_state in calendar_states
        }
        for json_state in json_states
    }
    json_presence_counts = {
        state: sum(outcome.json_presence.value == state for outcome in outcomes)
        for state in json_states
    }
    calendar_counts = {
        state: sum(outcome.calendar_status.value == state for outcome in outcomes)
        for state in calendar_states
    }
    validation_counts = {
        state: sum(outcome.validation_status.value == state for outcome in outcomes)
        for state in validation_states
    }
    data_status_counts = {
        state.value: sum(outcome.data_status.value == state.value for outcome in outcomes)
        for state in DataStatus
    }
    venue_codes = [outcome.venue_code for outcome in outcomes]
    expected_codes = set(range(1, 25))
    outcome_fetch_statuses = {outcome.fetch_status.value for outcome in outcomes}
    if daily_json_fetch_status is None:
        if not outcome_fetch_statuses:
            normalized_daily_fetch_status = FetchStatus.NOT_ATTEMPTED.value
        elif len(outcome_fetch_statuses) == 1:
            normalized_daily_fetch_status = next(iter(outcome_fetch_statuses))
        else:
            normalized_daily_fetch_status = "inconsistent"
    else:
        normalized_daily_fetch_status = str(_enum_value(daily_json_fetch_status))
    daily_json_request_count: int | None
    if normalized_daily_fetch_status in {FetchStatus.SUCCESS.value, FetchStatus.FAILED.value}:
        daily_json_request_count = 1
    elif normalized_daily_fetch_status == FetchStatus.NOT_ATTEMPTED.value:
        daily_json_request_count = 0
    else:
        daily_json_request_count = None
    matrix_total = sum(
        count for json_counts in json_calendar_combinations.values()
        for count in json_counts.values()
    )

    return {
        "total_venues": len(outcomes),
        "json_data_present": json_presence_counts[JsonPresence.PRESENT.value],
        "json_data_absent": json_presence_counts[JsonPresence.ABSENT.value],
        "json_not_observed": json_presence_counts[JsonPresence.NOT_OBSERVED.value],
        "json_presence_counts": json_presence_counts,
        "daily_json_fetch_status": normalized_daily_fetch_status,
        "daily_json_request_count": daily_json_request_count,
        "daily_json_fetch_failed_affected_venue_count": (
            len(outcomes) if normalized_daily_fetch_status == FetchStatus.FAILED.value else 0
        ),
        "venue_fetch_status_matches_daily_json": (
            not outcome_fetch_statuses or outcome_fetch_statuses == {normalized_daily_fetch_status}
        ),
        "data_status_counts": data_status_counts,
        "calendar_scheduled": calendar_counts[CalendarStatus.SCHEDULED.value],
        "calendar_no_event": calendar_counts[CalendarStatus.NO_EVENT.value],
        "calendar_unconfirmed": calendar_counts[CalendarStatus.UNCONFIRMED.value],
        "calendar_status_counts": calendar_counts,
        "validation_status_counts": validation_counts,
        "scheduled_json_absent": json_calendar_combinations[JsonPresence.ABSENT.value][CalendarStatus.SCHEDULED.value],
        "no_event_json_absent": json_calendar_combinations[JsonPresence.ABSENT.value][CalendarStatus.NO_EVENT.value],
        "json_calendar_combinations": json_calendar_combinations,
        "matrix_total": matrix_total,
        "complete_24_venue_set": (
            len(outcomes) == 24 and set(venue_codes) == expected_codes and matrix_total == 24
        ),
    }


@dataclass
class RunResult:
    run_id: str
    target_date: date
    source_url: str
    requested_at: str
    retrieved_at: str
    fetch_status: FetchStatus
    validation_status: ValidationStatus
    http_status: int | None
    payload_sha256: str | None
    outcomes: list[VenueOutcome]
    findings: list[ValidationFinding] = field(default_factory=list)
    finding_aggregates: list[FindingAggregate] = field(default_factory=list)
    finding_total_occurrences: int = 0
    prediction_status: ValidationStatus = ValidationStatus.UNCONFIRMED
    preview_validation_status: ValidationStatus = ValidationStatus.UNCONFIRMED
    result_validation_status: ValidationStatus = ValidationStatus.UNCONFIRMED
    persistence_status: str = "not_saved"
    validator_version: str = "phase1-validator-7"
    schema_version: str = "boatraceopenapi-v1"
    aggregation_version: str = "phase1-finding-groups-2"
    raw_payload_saved: bool = False
    raw_payload_size: int = 0
    compressed_payload_size: int = 0
    raw_payload_ref: str | None = None
    raw_payload_root_ref: str | None = None
    persistence_errors: list[str] = field(default_factory=list)

    @property
    def verification_status(self) -> str:
        if self.fetch_status is FetchStatus.FAILED:
            return "fetch_failed"
        return str(_enum_value(self.validation_status))

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "target_date": self.target_date.isoformat(),
            "source_url": self.source_url,
            "requested_at": self.requested_at,
            "retrieved_at": self.retrieved_at,
            "fetch_status": self.fetch_status.value,
            "verification_status": self.verification_status,
            "validation_status": _enum_value(self.validation_status),
            "prediction_status": _enum_value(self.prediction_status),
            "preview_validation_status": _enum_value(self.preview_validation_status),
            "result_validation_status": _enum_value(self.result_validation_status),
            "http_status": self.http_status,
            "payload_sha256": self.payload_sha256,
            "persistence_status": self.persistence_status,
            "validator_version": self.validator_version,
            "schema_version": self.schema_version,
            "aggregation_version": self.aggregation_version,
            "raw_payload_saved": self.raw_payload_saved,
            "raw_payload_size": self.raw_payload_size,
            "compressed_payload_size": self.compressed_payload_size,
            "raw_payload_ref": self.raw_payload_ref,
            "raw_payload_root_ref": self.raw_payload_root_ref,
            "persistence_errors": list(self.persistence_errors),
            "venue_count": len(self.outcomes),
            "finding_total_occurrences": self.finding_total_occurrences,
            "finding_aggregates": [group.to_dict() for group in self.finding_aggregates],
            "venue_summary": summarize_venue_outcomes(self.outcomes, self.fetch_status),
            "venues": [outcome.to_dict() for outcome in self.outcomes],
        }


def _enum_value(value: Any) -> Any:
    return value.value if isinstance(value, Enum) else value
