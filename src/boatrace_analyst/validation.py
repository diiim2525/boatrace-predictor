"""Schema-aware validation and loss-accounted finding aggregation."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
from typing import Any

from .models import (
    FindingAggregate,
    FindingScope,
    FindingSeverity,
    ValidationFinding,
    ValidationStatus,
)
from .venues import VENUE_BY_CODE


VALIDATOR_VERSION = "phase1-validator-7"
SCHEMA_VERSION = "boatraceopenapi-v1"
AGGREGATION_VERSION = "phase1-finding-groups-2"
VALID_RACE_KEYS = frozenset(str(number) for number in range(1, 13))
VALID_ENTRY_KEYS = frozenset(str(number) for number in range(1, 7))

RACE_SCHEMA = {
    "date": "string", "stadium_number": "integer", "race_number": "integer",
    "closed_at": "string", "grade_number": "integer", "grade_number_source": "string",
    "title": "string", "subtitle": "string", "distance": "integer",
    "distance_source": "string", "day_number": "integer", "day_number_source": "string",
    "racers": "object", "preview": "object", "result": "object",
}
ENTRY_SCHEMA = {
    "entry_number": "integer", "name": "string", "number": "integer",
    "rank_number": "integer", "rank_number_source": "string",
    "branch_number": "integer", "branch_number_source": "string",
    "birthplace_number": "integer", "birthplace_number_source": "string",
    "age": "integer", "age_source": "string", "weight": "number", "weight_source": "string",
    "flying_count": "integer", "flying_count_source": "string",
    "late_count": "integer", "late_count_source": "string",
    "average_start_timing": "number", "national_win_rate": "number",
    "national_top_2_percent": "number", "national_top_3_percent": "number",
    "local_win_rate": "number", "local_top_2_percent": "number", "local_top_3_percent": "number",
    "motor_number": "integer", "motor_top_2_percent": "number", "motor_top_3_percent": "number",
    "boat_number": "integer", "boat_top_2_percent": "number", "boat_top_3_percent": "number",
}
PREVIEW_SCHEMA = {
    "date": "string", "stadium_number": "integer", "race_number": "integer",
    "wind_speed": "integer", "wind_speed_source": "string",
    "wind_direction_number": "integer", "wind_direction_number_source": "string",
    "wave_height": "integer", "wave_height_source": "string",
    "weather_number": "integer", "weather_number_source": "string",
    "air_temperature": "number", "air_temperature_source": "string",
    "water_temperature": "number", "water_temperature_source": "string", "racers": "object",
}
PREVIEW_RACER_SCHEMA = {
    "entry_number": "integer", "course_number": "integer", "start_timing": "number",
    "start_timing_source": "string", "weight": "number", "weight_source": "string",
    "weight_adjustment": "number", "weight_adjustment_source": "string",
    "exhibition_time": "number", "exhibition_time_source": "string",
    "tilt_adjustment": "number", "tilt_adjustment_source": "string",
    "propeller": "string", "parts": "array",
}
PART_SCHEMA = {"number": "integer", "number_source": "string", "quantity": "integer"}
RESULT_SCHEMA = {
    "date": "string", "stadium_number": "integer", "race_number": "integer",
    "wind_speed": "integer", "wind_speed_source": "string",
    "wind_direction_number": "integer", "wind_direction_number_source": "string",
    "wave_height": "integer", "wave_height_source": "string",
    "weather_number": "integer", "weather_number_source": "string",
    "air_temperature": "number", "air_temperature_source": "string",
    "water_temperature": "number", "water_temperature_source": "string",
    "technique_number": "integer", "technique_number_source": "string",
    "remarks": "string", "refunds": "array", "racers": "object", "payouts": "object",
}
RESULT_RACER_SCHEMA = {
    "entry_number": "integer", "course_number": "integer", "start_timing": "number",
    "start_timing_source": "string", "place_number": "integer",
    "place_number_source": "string", "number": "integer", "number_source": "string", "name": "string",
}
PAYOUT_SCHEMA = {"combination": "string", "amount": "integer", "label": "string"}
PLACE_NUMBER_CODE_MEANINGS = {
    1: "1着", 2: "2着", 3: "3着", 4: "4着", 5: "5着", 6: "6着",
    7: "妨害失格", 8: "エンスト失格", 9: "転覆失格", 10: "落水失格",
    11: "沈没失格", 12: "不完走失格", 13: "失格", 14: "フライング欠場",
    15: "出遅れ欠場", 16: "欠場", 99: "その他",
}
PLACE_NUMBER_CODES = frozenset(PLACE_NUMBER_CODE_MEANINGS)
FINISH_PLACE_NUMBERS = frozenset(range(1, 7))
NON_FINISH_PLACE_NUMBERS = frozenset(range(7, 17))
OTHER_PLACE_NUMBER_CODES = frozenset({99})
NON_STARTER_REASONS = {code: PLACE_NUMBER_CODE_MEANINGS[code] for code in (14, 15, 16)}

@dataclass
class ValidationReport:
    document: dict[str, Any] | None
    file_status: ValidationStatus
    findings: list[ValidationFinding] = field(default_factory=list)
    venue_findings: dict[int, list[ValidationFinding]] = field(default_factory=dict)
    race_counts: dict[int, int] = field(default_factory=dict)
    prediction_status: ValidationStatus = ValidationStatus.UNCONFIRMED
    validation_status: ValidationStatus = ValidationStatus.UNCONFIRMED
    preview_status: ValidationStatus = ValidationStatus.UNCONFIRMED
    result_status: ValidationStatus = ValidationStatus.UNCONFIRMED


def validate_payload(raw: bytes, target_date: date) -> ValidationReport:
    """Validate the exact received bytes using strict standard JSON parsing."""
    try:
        document = json.loads(raw.decode("utf-8"), parse_constant=_reject_nonstandard_constant)
    except (UnicodeDecodeError, ValueError) as exc:
        finding = _finding(
            FindingScope.FILE, FindingSeverity.ERROR, "invalid_json", "$",
            f"Payload is not valid UTF-8 JSON: {exc}", expected="JSON object", actual="invalid",
        )
        return ValidationReport(None, ValidationStatus.INVALID, [finding],
                                prediction_status=ValidationStatus.INVALID, validation_status=ValidationStatus.INVALID,
                                preview_status=ValidationStatus.INVALID, result_status=ValidationStatus.INVALID)

    if not isinstance(document, dict):
        finding = _finding(
            FindingScope.FILE, FindingSeverity.ERROR, "invalid_root_type", "$",
            "The v1 root must be an object", expected="object", actual=_json_type(document),
        )
        return ValidationReport(None, ValidationStatus.INVALID, [finding],
                                prediction_status=ValidationStatus.INVALID, validation_status=ValidationStatus.INVALID,
                                preview_status=ValidationStatus.INVALID, result_status=ValidationStatus.INVALID)

    programs = document.get("programs")
    if not isinstance(programs, dict):
        finding = _finding(FindingScope.FILE, FindingSeverity.ERROR, "invalid_programs", "programs",
                           "programs must be an object", expected="object", actual=_json_type(programs))
        return ValidationReport(document, ValidationStatus.INVALID, [finding],
                                prediction_status=ValidationStatus.INVALID, validation_status=ValidationStatus.INVALID,
                                preview_status=ValidationStatus.INVALID, result_status=ValidationStatus.INVALID)
    stadiums = programs.get("stadiums")
    if not isinstance(stadiums, dict):
        finding = _finding(FindingScope.FILE, FindingSeverity.ERROR, "invalid_stadiums", "programs.stadiums",
                           "programs.stadiums must be an object", expected="object", actual=_json_type(stadiums))
        return ValidationReport(document, ValidationStatus.INVALID, [finding],
                                prediction_status=ValidationStatus.INVALID, validation_status=ValidationStatus.INVALID,
                                preview_status=ValidationStatus.INVALID, result_status=ValidationStatus.INVALID)

    file_findings: list[ValidationFinding] = []
    venue_findings: dict[int, list[ValidationFinding]] = {}
    race_counts: dict[int, int] = {}
    date_observed = False

    for stadium_key, stadium_value in stadiums.items():
        try:
            venue_code = int(stadium_key)
        except (TypeError, ValueError):
            file_findings.append(_finding(FindingScope.FILE, FindingSeverity.ERROR, "invalid_stadium_key",
                f"programs.stadiums.{stadium_key}", "Venue key is not an integer string",
                expected="integer string", actual=_json_type(stadium_key)))
            continue
        if str(venue_code) != str(stadium_key) or venue_code not in VENUE_BY_CODE:
            file_findings.append(_finding(FindingScope.FILE, FindingSeverity.ERROR, "unknown_stadium_code",
                f"programs.stadiums.{stadium_key}", "Venue key is not in the v1 venue table",
                venue_code=None, expected="1..24 v1 venue code", actual=str(stadium_key)))
            continue

        local: list[ValidationFinding] = []
        venue_findings[venue_code] = local
        stadium_path = f"programs.stadiums.{stadium_key}"
        if not isinstance(stadium_value, dict):
            local.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_stadium_record", stadium_path,
                "Venue record must be an object", venue_code=venue_code, expected="object", actual=_json_type(stadium_value)))
            race_counts[venue_code] = 0
            continue
        races = stadium_value.get("races")
        if not isinstance(races, dict):
            local.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_races_map", f"{stadium_path}.races",
                "races must be an object", venue_code=venue_code, expected="object", actual=_json_type(races)))
            race_counts[venue_code] = 0
            continue
        race_counts[venue_code] = len(races)
        if not races:
            local.append(_finding(FindingScope.RACE, FindingSeverity.UNCONFIRMED, "empty_races_map", f"{stadium_path}.races",
                "No race records are present; completeness is not defined by the available contract",
                venue_code=venue_code, expected="non-empty object", actual="empty object"))

        for race_key, race in races.items():
            race_path = f"{stadium_path}.races.{race_key}"
            if not isinstance(race_key, str) or race_key not in VALID_RACE_KEYS:
                local.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_race_key", race_path,
                    "Race key must be the canonical string from 1 to 12", venue_code=venue_code,
                    expected="canonical string integer 1..12", actual=str(race_key)))
                continue
            race_number = int(race_key)
            if not isinstance(race, dict):
                local.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_race_record", race_path,
                    "Race record must be an object", venue_code=venue_code, race_number=race_number,
                    expected="object", actual=_json_type(race)))
                continue

            _validate_fields(race, RACE_SCHEMA, race_path, local, venue_code, race_number, "race")
            _check_identity(race, "stadium_number", venue_code, race_path, local, venue_code, race_number)
            _check_identity(race, "race_number", race_number, race_path, local, venue_code, race_number)
            date_observed |= _check_date(race, race_path, target_date, local, venue_code, race_number)
            _validate_racer_map(race.get("racers"), ENTRY_SCHEMA, f"{race_path}.racers", local,
                                venue_code, race_number, "entry")

            preview = race.get("preview")
            if isinstance(preview, dict):
                preview_path = f"{race_path}.preview"
                _validate_fields(preview, PREVIEW_SCHEMA, preview_path, local, venue_code, race_number, "preview")
                _check_identity(preview, "stadium_number", venue_code, preview_path, local, venue_code, race_number)
                _check_identity(preview, "race_number", race_number, preview_path, local, venue_code, race_number)
                date_observed |= _check_date(preview, preview_path, target_date, local, venue_code, race_number)
                _validate_preview_racers(preview.get("racers"), f"{preview_path}.racers", local, venue_code, race_number)

            result = race.get("result")
            if isinstance(result, dict):
                result_path = f"{race_path}.result"
                _validate_fields(result, RESULT_SCHEMA, result_path, local, venue_code, race_number, "result")
                _check_identity(result, "stadium_number", venue_code, result_path, local, venue_code, race_number)
                _check_identity(result, "race_number", race_number, result_path, local, venue_code, race_number)
                date_observed |= _check_date(result, result_path, target_date, local, venue_code, race_number)
                _validate_racer_map(result.get("racers"), RESULT_RACER_SCHEMA, f"{result_path}.racers", local,
                                    venue_code, race_number, "result_racer")
                _validate_payouts(result.get("payouts"), f"{result_path}.payouts", local, venue_code, race_number)
                _validate_refunds(result.get("refunds"), f"{result_path}.refunds", local, venue_code, race_number)

    if not date_observed:
        file_findings.append(_finding(FindingScope.FILE, FindingSeverity.UNCONFIRMED,
            "target_date_unverifiable", "programs.stadiums", "No race date was available to compare with the requested target date",
            expected="date string", actual="missing"))
    all_findings = file_findings + [finding for group in venue_findings.values() for finding in group]
    full_status = _status(all_findings)
    prediction_findings = [f for f in all_findings if ".result" not in f.field_path]
    prediction_status = _status(prediction_findings)
    preview_findings = [f for f in all_findings if ".preview." in f.field_path or f.field_path.endswith(".preview")]
    result_findings = [f for f in all_findings if ".result." in f.field_path or f.field_path.endswith(".result")]
    preview_status = _status(file_findings + preview_findings)
    result_status = _status(file_findings + result_findings)
    return ValidationReport(document, _status(file_findings), all_findings, venue_findings,
                            race_counts, prediction_status, full_status, preview_status, result_status)


def _validate_fields(
    record: dict[str, Any], schema: dict[str, str], path: str,
    findings: list[ValidationFinding], venue_code: int, race_number: int,
    parent_kind: str,
) -> None:
    for field_name, expected in schema.items():
        field_path = f"{path}.{field_name}"
        if field_name not in record:
            findings.append(_finding(FindingScope.FIELD, FindingSeverity.UNCONFIRMED,
                "field_missing", field_path, "The key is absent; requiredness is not established by the available contract",
                venue_code=venue_code, race_number=race_number, expected=expected, actual="missing"))
            continue
        value = record[field_name]
        if value is None:
            if _null_is_documented(field_name, record, parent_kind):
                continue
            findings.append(_finding(FindingScope.FIELD, FindingSeverity.UNCONFIRMED,
                "null_semantics_unconfirmed", field_path,
                "Null is not allowed without the exact documented context or independent race-state evidence",
                venue_code=venue_code, race_number=race_number, expected=expected, actual="null"))
            continue
        if not _matches_type(value, expected):
            findings.append(_finding(FindingScope.FIELD, FindingSeverity.ERROR, "field_type_mismatch", field_path,
                "Field value does not match the v1 type", venue_code=venue_code,
                race_number=race_number, expected=expected, actual=_json_type(value)))


def _null_is_documented(
    field_name: str, record: dict[str, Any], parent_kind: str,
) -> bool:
    """Only documented nulls with their parent/sibling/evidence context are accepted."""
    if field_name == "day_number" and parent_kind == "race":
        source = record.get("day_number_source")
        return isinstance(source, str) and source in {"中止", "順延"}
    if field_name == "start_timing" and parent_kind in {"preview_racer", "result_racer"}:
        if parent_kind == "result_racer":
            place_number = record.get("place_number")
            # F starts carry a negative timing when present; a null value is
            # insufficient evidence and must remain unconfirmed.
            if type(place_number) is int and place_number == 14:
                return False
            # Late starts and non-starts have no numeric start timing.
            if type(place_number) is int and place_number in {15, 16}:
                return True
        source = record.get("start_timing_source")
        return isinstance(source, str) and source == "L"
    if field_name == "course_number" and parent_kind == "result_racer":
        place_number = record.get("place_number")
        return type(place_number) is int and place_number == 16
    if field_name == "propeller" and parent_kind == "preview_racer":
        return True  # v1: null means no new propeller was installed.
    if field_name == "quantity" and parent_kind == "part":
        return True  # v1: a part with no displayed quantity has null.
    if field_name == "remarks" and parent_kind == "result":
        return True  # v1: null means there is no remark.
    if field_name == "amount" and parent_kind == "payout":
        return True  # v1: null when no amount is displayed.
    if field_name == "label" and parent_kind == "payout":
        return True  # v1: normally null; when present it holds the displayed wording.
    # Result nulls remain unconfirmed until structured, independently sourced
    # race-state evidence (source, retrieval time, target date, venue, race) exists.
    return False


def _validate_racer_map(
    value: Any, schema: dict[str, str], path: str, findings: list[ValidationFinding],
    venue_code: int, race_number: int, parent_kind: str,
) -> None:
    if not isinstance(value, dict):
        return  # Parent field validation already records missing, null, or wrong type.
    if not value:
        findings.append(_finding(
            FindingScope.RACE,
            FindingSeverity.UNCONFIRMED,
            "empty_racers_map",
            path,
            "Racer map is empty; racer data availability is unconfirmed",
            venue_code=venue_code,
            race_number=race_number,
            expected="non-empty object",
            actual="empty object",
        ))
        return
    for entry_key, racer in value.items():
        racer_path = f"{path}.{entry_key}"
        entry_number = _parse_entry_key(entry_key, racer_path, findings, venue_code, race_number)
        if entry_number is None:
            continue
        if not isinstance(racer, dict):
            findings.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_racer_record", racer_path,
                "Racer record must be an object", venue_code=venue_code, race_number=race_number,
                expected="object", actual=_json_type(racer)))
            continue
        _validate_fields(racer, schema, racer_path, findings, venue_code, race_number, parent_kind)
        if parent_kind == "result_racer":
            _validate_place_number_code(racer, racer_path, findings, venue_code, race_number)
            _identify_result_non_starter(racer, racer_path, findings, venue_code, race_number)
        _check_identity(racer, "entry_number", entry_number, racer_path, findings, venue_code, race_number)


def _validate_preview_racers(value: Any, path: str, findings: list[ValidationFinding], venue_code: int, race_number: int) -> None:
    if not isinstance(value, dict):
        return
    if not value:
        findings.append(_finding(
            FindingScope.RACE,
            FindingSeverity.UNCONFIRMED,
            "empty_racers_map",
            path,
            "Racer map is empty; preview racer data availability is unconfirmed",
            venue_code=venue_code,
            race_number=race_number,
            expected="non-empty object",
            actual="empty object",
        ))
        return
    for entry_key, racer in value.items():
        racer_path = f"{path}.{entry_key}"
        entry_number = _parse_entry_key(entry_key, racer_path, findings, venue_code, race_number)
        if entry_number is None:
            continue
        if not isinstance(racer, dict):
            findings.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_preview_racer", racer_path,
                "Preview racer record must be an object", venue_code=venue_code, race_number=race_number,
                expected="object", actual=_json_type(racer)))
            continue
        _validate_fields(racer, PREVIEW_RACER_SCHEMA, racer_path, findings, venue_code, race_number, "preview_racer")
        _check_identity(racer, "entry_number", entry_number, racer_path, findings, venue_code, race_number)
        parts = racer.get("parts")
        if isinstance(parts, list):
            for index, part in enumerate(parts):
                part_path = f"{racer_path}.parts.{index}"
                if isinstance(part, dict):
                    _validate_fields(part, PART_SCHEMA, part_path, findings, venue_code, race_number, "part")
                else:
                    findings.append(_finding(FindingScope.FIELD, FindingSeverity.ERROR, "invalid_part_record", part_path,
                        "Part record must be an object", venue_code=venue_code, race_number=race_number,
                        expected="object", actual=_json_type(part)))


def _parse_entry_key(
    entry_key: Any,
    racer_path: str,
    findings: list[ValidationFinding],
    venue_code: int,
    race_number: int,
) -> int | None:
    if not isinstance(entry_key, str):
        findings.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_entry_key", racer_path,
            "Entry key must be a canonical string from 1 to 6", venue_code=venue_code,
            race_number=race_number, expected="canonical string integer 1..6", actual=_json_type(entry_key)))
        return None
    try:
        entry_number = int(entry_key)
    except ValueError:
        findings.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_entry_key", racer_path,
            "Entry key must be a canonical string from 1 to 6", venue_code=venue_code,
            race_number=race_number, expected="canonical string integer 1..6", actual=entry_key))
        return None
    if str(entry_number) != entry_key:
        findings.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_entry_key", racer_path,
            "Entry key must use its canonical decimal string form", venue_code=venue_code,
            race_number=race_number, expected="canonical string integer 1..6", actual=entry_key))
        return None
    if entry_key not in VALID_ENTRY_KEYS:
        findings.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "entry_number_out_of_range", racer_path,
            "Racer frame key must be between 1 and 6", venue_code=venue_code, race_number=race_number,
            expected="1..6", actual=entry_key))
        return None
    return entry_number


def _validate_payouts(value: Any, path: str, findings: list[ValidationFinding], venue_code: int, race_number: int) -> None:
    if not isinstance(value, dict):
        return
    for bet_type, payouts in value.items():
        bet_path = f"{path}.{bet_type}"
        if not isinstance(payouts, list):
            findings.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "invalid_payout_array", bet_path,
                "Each payout type must contain an array", venue_code=venue_code, race_number=race_number,
                expected="array", actual=_json_type(payouts)))
            continue
        for index, payout in enumerate(payouts):
            payout_path = f"{bet_path}.{index}"
            if isinstance(payout, dict):
                _validate_fields(payout, PAYOUT_SCHEMA, payout_path, findings, venue_code, race_number, "payout")
            else:
                findings.append(_finding(FindingScope.FIELD, FindingSeverity.ERROR, "invalid_payout_record", payout_path,
                    "Payout entry must be an object", venue_code=venue_code, race_number=race_number,
                    expected="object", actual=_json_type(payout)))


def _identify_result_non_starter(
    racer: dict[str, Any],
    racer_path: str,
    findings: list[ValidationFinding],
    venue_code: int,
    race_number: int,
) -> None:
    place_number = racer.get("place_number")
    if type(place_number) is not int or place_number not in NON_STARTER_REASONS:
        return
    reason = NON_STARTER_REASONS[place_number]
    findings.append(_finding(
        FindingScope.RACE,
        FindingSeverity.INFO,
        "non_starter_identified",
        f"{racer_path}.place_number",
        reason,
        venue_code=venue_code,
        race_number=race_number,
        expected="non-starter code 14, 15, or 16",
        actual=str(place_number),
    ))
    fields_requiring_null: tuple[str, ...]
    if place_number == 14:
        fields_requiring_null = ()
        start_timing = racer.get("start_timing")
        if _matches_type(start_timing, "number") and start_timing >= 0:
            findings.append(_finding(
                FindingScope.FIELD,
                FindingSeverity.ERROR,
                "flying_start_timing_not_negative",
                f"{racer_path}.start_timing",
                "A flying start must have a negative start_timing",
                venue_code=venue_code,
                race_number=race_number,
                expected="negative number",
                actual=str(start_timing),
            ))

    elif place_number == 15:
        fields_requiring_null = ("start_timing",)
    else:  # place_number == 16
        fields_requiring_null = ("course_number", "start_timing")

    for field_name in fields_requiring_null:
        if field_name in racer and racer[field_name] is not None:
            findings.append(_finding(
                FindingScope.FIELD,
                FindingSeverity.ERROR,
                "non_starter_field_has_value",
                f"{racer_path}.{field_name}",
                f"{field_name} must be null for {reason}",
                venue_code=venue_code,
                race_number=race_number,
                expected="null",
                actual=_json_type(racer[field_name]),
            ))


def _validate_place_number_code(
    racer: dict[str, Any],
    racer_path: str,
    findings: list[ValidationFinding],
    venue_code: int,
    race_number: int,
) -> None:
    """Validate v1 place_number as a categorical code, never an ordinal rank."""
    value = racer.get("place_number")
    if type(value) is not int or value in PLACE_NUMBER_CODES:
        return
    findings.append(_finding(
        FindingScope.FIELD,
        FindingSeverity.ERROR,
        "invalid_place_number_code",
        f"{racer_path}.place_number",
        "place_number must be a code defined by the v1 code table",
        venue_code=venue_code,
        race_number=race_number,
        expected="one of 1..16 or 99",
        actual=str(value),
    ))


def _validate_refunds(value: Any, path: str, findings: list[ValidationFinding], venue_code: int, race_number: int) -> None:
    if not isinstance(value, list):
        return
    for index, item in enumerate(value):
        item_path = f"{path}.{index}"
        if not _matches_type(item, "integer"):
            findings.append(_finding(FindingScope.FIELD, FindingSeverity.ERROR, "array_item_type_mismatch", item_path,
                "Array item does not match integer type", venue_code=venue_code, race_number=race_number,
                expected="integer", actual=_json_type(item)))
            continue
        if not 1 <= item <= 6:
            findings.append(_finding(FindingScope.FIELD, FindingSeverity.ERROR, "refund_entry_out_of_range", item_path,
                "Refund frame number must be between 1 and 6", venue_code=venue_code, race_number=race_number,
                expected="1..6", actual=str(item)))
            continue
        findings.append(_finding(
            FindingScope.RACE,
            FindingSeverity.INFO,
            "refund_identified",
            item_path,
            "返還艇を識別",
            venue_code=venue_code,
            race_number=race_number,
            expected="frame number 1..6",
            actual=str(item),
        ))


def aggregate_findings(findings: list[ValidationFinding]) -> tuple[list[FindingAggregate], int]:
    """Group findings without losing total counts or reproducibility from raw payload."""
    grouped: dict[tuple[Any, ...], list[ValidationFinding]] = defaultdict(list)
    for finding in findings:
        field_name, parent_object = _path_context(finding.field_path)
        key = (
            finding.code, field_name, finding.venue_code, parent_object,
            finding.expected_type, finding.actual_type, finding.severity.value, finding.scope.value,
        )
        grouped[key].append(finding)
    aggregates: list[FindingAggregate] = []
    for key, items in sorted(grouped.items(), key=lambda pair: tuple(str(part) for part in pair[0])):
        paths = sorted({item.field_path for item in items})
        races = {(item.venue_code, item.race_number) for item in items
                 if item.venue_code is not None and item.race_number is not None}
        aggregates.append(FindingAggregate(
            finding_code=key[0], field_name=key[1], venue_code=key[2], parent_object=key[3],
            expected_type=key[4], actual_type=key[5], severity=key[6],
            scope=FindingScope(key[7]),
            occurrence_count=len(items), affected_race_count=len(races), unique_path_count=len(paths),
            representative_json_paths=tuple(paths[:5]),
        ))
    total = sum(group.occurrence_count for group in aggregates)
    if total != len(findings):
        raise AssertionError(f"Finding aggregation lost records: {total} != {len(findings)}")
    return aggregates, total


def _path_context(path: str) -> tuple[str, str]:
    if path in {"$", "programs", "programs.stadiums"}:
        return path, "file"
    parts = [part for part in path.split(".") if part]
    field_name = parts[-1] if parts else path
    if field_name.isdigit() and len(parts) > 1:
        field_name = parts[-2]
    if ".preview.racers." in path:
        parent = "preview.racers"
    elif ".result.racers." in path:
        parent = "result.racers"
    elif ".result.payouts." in path:
        parent = "result.payouts"
    elif ".preview." in path:
        parent = "preview"
    elif ".result." in path:
        parent = "result"
    elif ".racers." in path:
        parent = "racers"
    elif ".races." in path:
        parent = "race"
    else:
        parent = "file"
    return field_name, parent


def _status(findings: list[ValidationFinding]) -> ValidationStatus:
    if any(f.severity is FindingSeverity.ERROR for f in findings):
        return ValidationStatus.INVALID
    if any(f.severity is FindingSeverity.UNCONFIRMED for f in findings):
        return ValidationStatus.UNCONFIRMED
    return ValidationStatus.VALID


def _check_identity(record: dict[str, Any], field_name: str, expected_value: int, path: str,
                    findings: list[ValidationFinding], venue_code: int, race_number: int) -> None:
    if field_name not in record:
        return
    value = record[field_name]
    if isinstance(value, bool) or not isinstance(value, int):
        return
    if value != expected_value:
        findings.append(_finding(FindingScope.RACE, FindingSeverity.ERROR, "key_value_mismatch", f"{path}.{field_name}",
            "Object key and numeric identity field do not match", venue_code=venue_code, race_number=race_number,
            expected=str(expected_value), actual=str(value)))


def _check_date(record: dict[str, Any], path: str, target_date: date, findings: list[ValidationFinding],
                venue_code: int, race_number: int) -> bool:
    if "date" not in record:
        findings.append(_finding(FindingScope.FIELD, FindingSeverity.UNCONFIRMED, "date_missing", f"{path}.date",
            "Target date cannot be checked because the date key is absent", venue_code=venue_code,
            race_number=race_number, expected="YYYY-MM-DD", actual="missing"))
        return False
    value = record["date"]
    if not isinstance(value, str):
        return False
    try:
        observed = date.fromisoformat(value)
    except ValueError:
        findings.append(_finding(FindingScope.FIELD, FindingSeverity.ERROR, "invalid_date", f"{path}.date",
            "Date is not a valid ISO calendar date", venue_code=venue_code, race_number=race_number,
            expected="YYYY-MM-DD", actual=value))
        return False
    if observed != target_date:
        findings.append(_finding(FindingScope.FIELD, FindingSeverity.ERROR, "target_date_mismatch", f"{path}.date",
            "JSON date does not match the requested target date", venue_code=venue_code,
            race_number=race_number, expected=target_date.isoformat(), actual=value))
    return True


def _matches_type(value: Any, expected: str) -> bool:
    if expected == "object":
        return isinstance(value, dict)
    if expected == "array":
        return isinstance(value, list)
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool) and (
            not isinstance(value, float) or math.isfinite(value)
        )
    return False


def _json_type(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    return "string"


def _finding(scope: FindingScope, severity: FindingSeverity, code: str, field_path: str, message: str,
             venue_code: int | None = None, race_number: int | None = None,
             expected: str | None = None, actual: str | None = None) -> ValidationFinding:
    return ValidationFinding(scope, severity, code, field_path, message, venue_code, race_number, expected, actual)


def _reject_nonstandard_constant(value: str) -> None:
    raise ValueError(f"Non-standard JSON numeric constant is not allowed: {value}")
