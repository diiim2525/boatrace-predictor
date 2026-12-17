"""Map one nationwide daily JSON response to an independent row for each venue."""

from __future__ import annotations

from datetime import date

from .models import (
    CalendarStatus, FetchResponse, FetchStatus, FindingScope, FindingSeverity, JsonPresence,
    ValidationFinding, ValidationStatus, VenueOutcome,
)
from .sources import CalendarEvidenceProvider
from .validation import ValidationReport
from .venues import VENUES


def build_venue_outcomes(
    response: FetchResponse,
    report: ValidationReport | None,
    target_date: date,
    calendar_provider: CalendarEvidenceProvider,
) -> list[VenueOutcome]:
    outcomes: list[VenueOutcome] = []
    stadiums = None
    if report is not None and isinstance(report.document, dict):
        programs = report.document.get("programs")
        if isinstance(programs, dict) and isinstance(programs.get("stadiums"), dict):
            stadiums = programs["stadiums"]

    daily_fetch_status = response.fetch_status
    # This single response status is shared across the venue rows; it is not 24 fetch attempts.
    for venue in VENUES:
        calendar_status, calendar_source, calendar_evidence = calendar_provider.status_for(
            venue.code, target_date
        )
        calendar_status = CalendarStatus(calendar_status)
        findings: list[ValidationFinding] = []
        if daily_fetch_status is FetchStatus.FAILED:
            findings = []
            outcomes.append(VenueOutcome(
                venue.code, venue.name, FetchStatus.FAILED, JsonPresence.NOT_OBSERVED,
                ValidationStatus.UNCONFIRMED, CalendarStatus(calendar_status),
                calendar_source=calendar_source, calendar_evidence=calendar_evidence,
                findings=findings,
            ))
            continue

        if stadiums is None:
            outcomes.append(VenueOutcome(
                venue.code, venue.name, FetchStatus.SUCCESS, JsonPresence.NOT_OBSERVED,
                ValidationStatus.INVALID, CalendarStatus(calendar_status),
                calendar_source=calendar_source, calendar_evidence=calendar_evidence,
                findings=[],
            ))
            continue

        key = str(venue.code)
        presence = JsonPresence.PRESENT if key in stadiums else JsonPresence.ABSENT
        findings.extend(report.venue_findings.get(venue.code, []))

        if presence is JsonPresence.ABSENT:
            if report.file_status is ValidationStatus.INVALID:
                validation_status = ValidationStatus.INVALID
            elif calendar_status is CalendarStatus.SCHEDULED:
                validation_status = ValidationStatus.INVALID
                findings.append(ValidationFinding(
                    FindingScope.RACE, FindingSeverity.ERROR, "scheduled_venue_json_absent",
                    f"programs.stadiums.{venue.code}",
                    "Official schedule evidence says this venue is scheduled, but its JSON record is absent",
                    venue_code=venue.code,
                ))
            elif calendar_status is CalendarStatus.UNCONFIRMED or report.file_status is ValidationStatus.UNCONFIRMED:
                validation_status = ValidationStatus.UNCONFIRMED
                findings.append(ValidationFinding(
                    FindingScope.RACE, FindingSeverity.UNCONFIRMED, "venue_presence_unconfirmed",
                    f"programs.stadiums.{venue.code}",
                    "The venue has no JSON record and event status has not been confirmed",
                    venue_code=venue.code,
                ))
            else:
                # An absent venue is expected only when an independent provider confirms no event.
                validation_status = ValidationStatus.VALID
            outcomes.append(VenueOutcome(
                venue.code, venue.name, FetchStatus.SUCCESS, presence, validation_status,
                CalendarStatus(calendar_status), race_count=None,
                calendar_source=calendar_source, calendar_evidence=calendar_evidence,
                findings=findings,
            ))
            continue

        if report.file_status is ValidationStatus.INVALID:
            validation_status = ValidationStatus.INVALID
        elif any(item.severity.value == "error" for item in findings):
            validation_status = ValidationStatus.INVALID
        elif report.file_status is ValidationStatus.UNCONFIRMED or any(
            item.severity.value == "unconfirmed" for item in findings
        ):
            validation_status = ValidationStatus.UNCONFIRMED
        else:
            validation_status = ValidationStatus.VALID

        outcomes.append(VenueOutcome(
            venue.code, venue.name, FetchStatus.SUCCESS, presence, validation_status,
            CalendarStatus(calendar_status),
            race_count=report.race_counts.get(venue.code),
            calendar_source=calendar_source, calendar_evidence=calendar_evidence,
            findings=findings,
        ))
    return outcomes
