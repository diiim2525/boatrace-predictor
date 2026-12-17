from __future__ import annotations

import gzip
import hashlib
import json
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, patch

from boatrace_analyst import cli
from boatrace_analyst.config import AppConfig, REPOSITORY_ROOT, require_database_write_permission
from boatrace_analyst.models import (
    CalendarStatus, DataStatus, FetchResponse, FetchStatus, FindingScope, FindingSeverity,
    JsonPresence, RunResult, ValidationFinding, ValidationStatus, VenueOutcome,
    summarize_venue_outcomes,
)
from boatrace_analyst.postgres import PostgresHistoryRepository
from boatrace_analyst.repository import (
    JsonlHistoryRepository, PersistenceError, RawPayloadStore, repository_for,
    resolve_raw_payload_path,
)
from boatrace_analyst.service import run_ingestion
from boatrace_analyst.sources import DateJsonSource, dated_url
from boatrace_analyst.validation import (
    ENTRY_SCHEMA, PREVIEW_RACER_SCHEMA, RESULT_RACER_SCHEMA,
    FINISH_PLACE_NUMBERS, NON_FINISH_PLACE_NUMBERS, OTHER_PLACE_NUMBER_CODES,
    PLACE_NUMBER_CODES,
    VALIDATOR_VERSION, ValidationReport, aggregate_findings, validate_payload,
)
from boatrace_analyst.venues import VENUES


TARGET = date(2026, 11, 27)
FAKE_DATABASE_URL = "postgresql://phase1-test.invalid/unused"


def valid_payload(venue_code: int = 3, target: date = TARGET) -> bytes:
    race = {
        "date": target.isoformat(), "stadium_number": venue_code, "race_number": 1,
        "racers": {},
        "preview": {"date": target.isoformat(), "stadium_number": venue_code, "race_number": 1, "racers": {}},
        "result": {"date": target.isoformat(), "stadium_number": venue_code, "race_number": 1,
                    "racers": {}, "payouts": {}, "refunds": []},
    }
    document = {"programs": {"stadiums": {str(venue_code): {"races": {"1": race}}}}}
    return json.dumps(document, separators=(",", ":")).encode("utf-8")


def mutate_payload(mutator) -> bytes:
    document = json.loads(valid_payload())
    mutator(document["programs"]["stadiums"]["3"]["races"]["1"])
    return json.dumps(document, separators=(",", ":")).encode("utf-8")


def result_racer(
    place_number: int | None,
    course_number: int | None = 3,
    start_timing: float | None = 0.12,
    start_timing_source: str = "0.12",
) -> dict[str, object]:
    place_sources = {14: "F", 15: "L", 16: "欠"}
    return {
        "entry_number": 3,
        "course_number": course_number,
        "start_timing": start_timing,
        "start_timing_source": start_timing_source,
        "place_number": place_number,
        "place_number_source": place_sources.get(place_number, "unknown"),
        "number": 12345,
        "number_source": "12345",
        "name": "test racer",
    }


def schema_racer(schema: dict[str, str], entry_number: int) -> dict[str, object]:
    record: dict[str, object] = {}
    for field_name, expected_type in schema.items():
        if field_name == "entry_number":
            record[field_name] = entry_number
        elif field_name == "place_number":
            record[field_name] = 1
        elif expected_type == "string":
            record[field_name] = "test"
        elif expected_type == "array":
            record[field_name] = []
        elif expected_type == "number":
            record[field_name] = 1.0
        elif expected_type == "integer":
            record[field_name] = 1
    return record


def report_venue_outcomes(codes: list[int | None]) -> list[VenueOutcome]:
    json_states = (JsonPresence.PRESENT, JsonPresence.ABSENT, JsonPresence.NOT_OBSERVED)
    calendar_states = (CalendarStatus.SCHEDULED, CalendarStatus.NO_EVENT, CalendarStatus.UNCONFIRMED)
    validation_states = (ValidationStatus.VALID, ValidationStatus.INVALID, ValidationStatus.UNCONFIRMED)
    outcomes = []
    for index, code in enumerate(codes):
        json_presence = json_states[index % len(json_states)]
        outcomes.append(VenueOutcome(
            venue_code=code,  # type: ignore[arg-type]
            venue_name=f"venue-{code}",
            fetch_status=FetchStatus.SUCCESS,
            json_presence=json_presence,
            validation_status=validation_states[index % len(validation_states)],
            calendar_status=calendar_states[(index // len(calendar_states)) % len(calendar_states)],
        ))
    return outcomes


def with_result_racers(racers: dict[str, object]) -> bytes:
    return mutate_payload(lambda race: race["result"].update(racers=racers))


class FakeResponse:
    def __init__(self, body: bytes, status: int = 200) -> None:
        self._body = body
        self.status = status

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "FakeResponse":
        return self

    def __exit__(self, *_args: object) -> None:
        return None


class FakeSource:
    def __init__(self, body: bytes | None = None, error_code: str | None = None) -> None:
        self.body = body
        self.error_code = error_code
        self.call_count = 0

    def fetch(self, target_date: date) -> FetchResponse:
        self.call_count += 1
        return FetchResponse(
            source_url=dated_url(target_date), requested_at="2026-11-27T00:00:00+00:00",
            retrieved_at="2026-11-27T00:00:01+00:00", http_status=200 if self.body is not None else None,
            body=self.body, error_code=self.error_code,
            error_message="mock failure" if self.error_code else None,
        )


class NoEventCalendar:
    def status_for(self, venue_code: int, target_date: date):
        if venue_code == 5:
            return CalendarStatus.NO_EVENT, "test-calendar", "explicit test evidence"
        return CalendarStatus.UNCONFIRMED, None, "no verified schedule"


class ScheduledCalendar:
    def status_for(self, venue_code: int, target_date: date):
        if venue_code == 4:
            return CalendarStatus.SCHEDULED, "official-test-source", "verified event entry"
        return CalendarStatus.UNCONFIRMED, None, "no verified schedule"


class Phase1Tests(unittest.TestCase):
    def config(self, path: Path, env: dict[str, str] | None = None) -> AppConfig:
        values = {
            "PHASE1_LOCAL_HISTORY_PATH": str(path),
            "PHASE1_RAW_DATA_DIR": str(path.parent / "raw-root"),
            "PHASE1_RAW_DATA_REF": (path.parent / "raw-root").resolve().as_uri(),
        }
        if env:
            values.update(env)
        return AppConfig.from_environment(TARGET, values)

    def sample_run_result(self) -> RunResult:
        return RunResult(
            run_id="00000000-0000-0000-0000-000000000001", target_date=TARGET,
            source_url="mock://source", requested_at="2026-11-27T00:00:00+00:00",
            retrieved_at="2026-11-27T00:00:01+00:00", fetch_status=FetchStatus.SUCCESS,
            validation_status=ValidationStatus.VALID, http_status=200, payload_sha256=None, outcomes=[],
        )

    def cli_result(self, verification_status: str, persistence_status: str = "local_saved") -> RunResult:
        result = self.sample_run_result()
        if verification_status == "fetch_failed":
            result.fetch_status = FetchStatus.FAILED
            result.validation_status = ValidationStatus.UNCONFIRMED
        else:
            result.validation_status = ValidationStatus(verification_status)
        result.persistence_status = persistence_status
        return result

    def test_venue_table_has_exactly_24_unique_codes(self) -> None:
        codes = [venue.code for venue in VENUES]
        self.assertEqual(len(VENUES), 24)
        self.assertEqual(len(set(codes)), 24)
        self.assertEqual(set(codes), set(range(1, 25)))

    def test_date_endpoint_uses_target_date(self) -> None:
        self.assertEqual(dated_url(TARGET), "https://boatraceopenapi.github.io/api/v1/2026/20261127.json")

    def test_http_client_uses_mocked_opener_and_preserves_exact_bytes(self) -> None:
        body = b'{"opaque":"bytes"}'
        opener = Mock(return_value=FakeResponse(body))
        response = DateJsonSource(opener=opener).fetch(TARGET)
        self.assertEqual(response.fetch_status, FetchStatus.SUCCESS)
        self.assertEqual(response.http_status, 200)
        self.assertEqual(response.body, body)
        opener.assert_called_once()
        self.assertEqual(opener.call_args.args[0].full_url, dated_url(TARGET))

    def test_transport_failure_is_not_json_absence(self) -> None:
        source = FakeSource(error_code="network_error")
        with tempfile.TemporaryDirectory() as directory:
            result = run_ingestion(self.config(Path(directory) / "history.ndjson"), source=source)
        self.assertEqual(source.call_count, 1)
        self.assertEqual(result.fetch_status, FetchStatus.FAILED)
        self.assertEqual({outcome.data_status for outcome in result.outcomes}, {DataStatus.FETCH_FAILED})
        self.assertEqual({outcome.json_presence for outcome in result.outcomes}, {JsonPresence.NOT_OBSERVED})
        summary = result.to_dict()["venue_summary"]
        self.assertEqual(summary["daily_json_fetch_status"], FetchStatus.FAILED.value)
        self.assertEqual(summary["daily_json_request_count"], 1)
        self.assertEqual(summary["daily_json_fetch_failed_affected_venue_count"], 24)
        self.assertNotIn("fetch_failed", summary)
        self.assertTrue(all("fetch_status" not in venue for venue in result.to_dict()["venues"]))
        self.assertEqual(summary["json_presence_counts"][JsonPresence.NOT_OBSERVED.value], 24)
        self.assertEqual(summary["calendar_status_counts"][CalendarStatus.UNCONFIRMED.value], 24)
        self.assertEqual(summary["matrix_total"], 24)

    def test_data_status_success_means_json_presence_even_if_validation_is_invalid(self) -> None:
        raw = valid_payload(target=date(2026, 11, 26))
        source = FakeSource(raw)
        with tempfile.TemporaryDirectory() as directory:
            result = run_ingestion(self.config(Path(directory) / "history.ndjson"), source=source)
        self.assertEqual(source.call_count, 1)
        outcome = next(item for item in result.outcomes if item.venue_code == 3)
        self.assertEqual(outcome.validation_status, ValidationStatus.INVALID)
        self.assertEqual(outcome.data_status, DataStatus.SUCCESS)
        summary = result.to_dict()["venue_summary"]
        self.assertEqual(summary["daily_json_fetch_status"], FetchStatus.SUCCESS.value)
        self.assertEqual(summary["daily_json_request_count"], 1)
        self.assertEqual(summary["daily_json_fetch_failed_affected_venue_count"], 0)
        self.assertEqual(summary["json_presence_counts"][JsonPresence.PRESENT.value], 1)
        self.assertEqual(summary["json_presence_counts"][JsonPresence.ABSENT.value], 23)
        self.assertEqual(summary["calendar_status_counts"][CalendarStatus.UNCONFIRMED.value], 24)
        self.assertEqual(summary["matrix_total"], 24)

    def test_absent_json_key_is_distinct_from_confirmed_no_event(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = run_ingestion(self.config(Path(directory) / "history.ndjson"), source=FakeSource(valid_payload(3)),
                                   calendar_provider=NoEventCalendar())
        by_code = {outcome.venue_code: outcome for outcome in result.outcomes}
        self.assertEqual(len(by_code), 24)
        self.assertEqual(by_code[5].data_status, DataStatus.JSON_ABSENT)
        self.assertEqual(by_code[5].json_presence, JsonPresence.ABSENT)
        self.assertEqual(by_code[5].calendar_status, CalendarStatus.NO_EVENT)
        self.assertEqual(by_code[5].validation_status, ValidationStatus.VALID)
        self.assertEqual(by_code[3].data_status, DataStatus.SUCCESS)
        self.assertEqual(by_code[4].calendar_status, CalendarStatus.UNCONFIRMED)
        self.assertEqual(by_code[4].validation_status, ValidationStatus.UNCONFIRMED)
        self.assertEqual(result.validation_status, ValidationStatus.UNCONFIRMED)
        self.assertNotEqual(by_code[4].calendar_status, CalendarStatus.NO_EVENT)

    def test_officially_scheduled_but_unrepresented_venue_is_invalid(self) -> None:
        raw = valid_payload(3)
        report = ValidationReport(
            document=json.loads(raw), file_status=ValidationStatus.VALID, venue_findings={3: []},
            race_counts={3: 1}, prediction_status=ValidationStatus.VALID,
            validation_status=ValidationStatus.VALID, preview_status=ValidationStatus.VALID,
            result_status=ValidationStatus.VALID,
        )
        with tempfile.TemporaryDirectory() as directory, patch(
            "boatrace_analyst.service.validate_payload", return_value=report
        ):
            result = run_ingestion(self.config(Path(directory) / "history.ndjson"), source=FakeSource(raw),
                                   calendar_provider=ScheduledCalendar())
        venue = next(item for item in result.outcomes if item.venue_code == 4)
        self.assertEqual(venue.validation_status, ValidationStatus.INVALID)
        self.assertTrue(any(item.code == "scheduled_venue_json_absent" for item in venue.findings))
        self.assertEqual(result.validation_status, ValidationStatus.INVALID)

    def test_absent_venues_remain_unconfirmed_across_all_24_individual_states(self) -> None:
        raw = valid_payload(3)
        document = json.loads(raw)
        report = ValidationReport(
            document=document, file_status=ValidationStatus.VALID, venue_findings={3: []},
            race_counts={3: 1}, prediction_status=ValidationStatus.VALID,
            validation_status=ValidationStatus.VALID, preview_status=ValidationStatus.VALID,
            result_status=ValidationStatus.VALID,
        )
        with tempfile.TemporaryDirectory() as directory, patch(
            "boatrace_analyst.service.validate_payload", return_value=report
        ):
            result = run_ingestion(self.config(Path(directory) / "history.ndjson"), source=FakeSource(raw))
        self.assertEqual(len(result.outcomes), 24)
        by_code = {outcome.venue_code: outcome for outcome in result.outcomes}
        self.assertEqual(by_code[3].validation_status, ValidationStatus.VALID)
        self.assertEqual(
            {item.validation_status for code, item in by_code.items() if code != 3},
            {ValidationStatus.UNCONFIRMED},
        )
        self.assertEqual(result.validation_status, ValidationStatus.UNCONFIRMED)
        self.assertTrue(all(item.calendar_status is CalendarStatus.UNCONFIRMED for code, item in by_code.items() if code != 3))
        self.assertTrue(all(item.json_presence is JsonPresence.ABSENT for code, item in by_code.items() if code != 3))

    def test_all_json_calendar_combinations_are_kept_distinct_in_24_venue_report(self) -> None:
        document = {
            "programs": {
                "stadiums": {
                    str(code): {"races": {"1": {}}}
                    for code in (1, 2, 3)
                }
            }
        }
        report = ValidationReport(
            document=document, file_status=ValidationStatus.VALID,
            venue_findings={1: [], 2: [], 3: []}, race_counts={1: 12, 2: 8, 3: 4},
            prediction_status=ValidationStatus.VALID, validation_status=ValidationStatus.VALID,
            preview_status=ValidationStatus.VALID, result_status=ValidationStatus.UNCONFIRMED,
        )
        states = {
            1: CalendarStatus.SCHEDULED,
            2: CalendarStatus.NO_EVENT,
            3: CalendarStatus.UNCONFIRMED,
            4: CalendarStatus.SCHEDULED,
            5: CalendarStatus.NO_EVENT,
            6: CalendarStatus.UNCONFIRMED,
        }

        class MatrixCalendar:
            def status_for(self, venue_code: int, target_date: date):
                state = states.get(venue_code, CalendarStatus.UNCONFIRMED)
                source = f"mock://calendar/{venue_code}" if venue_code in states else None
                evidence = f"mock evidence for {venue_code}" if venue_code in states else "unconfirmed"
                return state, source, evidence

        with tempfile.TemporaryDirectory() as directory, patch(
            "boatrace_analyst.service.validate_payload", return_value=report
        ):
            result = run_ingestion(
                self.config(Path(directory) / "history.ndjson"), source=FakeSource(b"{}"),
                calendar_provider=MatrixCalendar(),
            )

        by_code = {item.venue_code: item for item in result.outcomes}
        self.assertEqual(len(by_code), 24)
        expected = {
            1: (JsonPresence.PRESENT, CalendarStatus.SCHEDULED),
            2: (JsonPresence.PRESENT, CalendarStatus.NO_EVENT),
            3: (JsonPresence.PRESENT, CalendarStatus.UNCONFIRMED),
            4: (JsonPresence.ABSENT, CalendarStatus.SCHEDULED),
            5: (JsonPresence.ABSENT, CalendarStatus.NO_EVENT),
            6: (JsonPresence.ABSENT, CalendarStatus.UNCONFIRMED),
        }
        for code, (presence, calendar_status) in expected.items():
            with self.subTest(venue_code=code):
                self.assertEqual(by_code[code].json_presence, presence)
                self.assertEqual(by_code[code].calendar_status, calendar_status)
        self.assertEqual(by_code[1].race_count, 12)
        self.assertEqual(by_code[1].calendar_source, "mock://calendar/1")
        self.assertEqual(by_code[1].calendar_evidence, "mock evidence for 1")
        self.assertEqual(by_code[4].validation_status, ValidationStatus.INVALID)
        self.assertTrue(any(item.code == "scheduled_venue_json_absent" for item in by_code[4].findings))
        self.assertEqual(by_code[5].validation_status, ValidationStatus.VALID)
        self.assertEqual(by_code[6].validation_status, ValidationStatus.UNCONFIRMED)

        summary = result.to_dict()["venue_summary"]
        self.assertEqual(summary["total_venues"], 24)
        self.assertTrue(summary["complete_24_venue_set"])
        self.assertEqual(summary["matrix_total"], 24)
        self.assertEqual(summary["daily_json_fetch_status"], FetchStatus.SUCCESS.value)
        self.assertEqual(summary["daily_json_request_count"], 1)
        self.assertTrue(summary["venue_fetch_status_matches_daily_json"])
        self.assertEqual(summary["json_data_present"], 3)
        self.assertEqual(summary["json_data_absent"], 21)
        self.assertEqual(summary["data_status_counts"][DataStatus.SUCCESS.value], 3)
        self.assertEqual(summary["data_status_counts"][DataStatus.JSON_ABSENT.value], 21)
        self.assertEqual(summary["scheduled_json_absent"], 1)
        self.assertEqual(summary["no_event_json_absent"], 1)
        combinations = summary["json_calendar_combinations"]
        self.assertEqual(combinations["present"]["scheduled"], 1)
        self.assertEqual(combinations["present"]["no_event"], 1)
        self.assertEqual(combinations["present"]["unconfirmed"], 1)
        self.assertEqual(combinations["absent"]["scheduled"], 1)
        self.assertEqual(combinations["absent"]["no_event"], 1)
        self.assertEqual(combinations["absent"]["unconfirmed"], 19)
        self.assertEqual(sum(summary["json_presence_counts"].values()), 24)
        self.assertEqual(sum(summary["calendar_status_counts"].values()), 24)
        self.assertEqual(sum(summary["data_status_counts"].values()), 24)

    def test_confirmed_no_event_does_not_overwrite_file_validation_result(self) -> None:
        document = json.loads(valid_payload(3))
        report = ValidationReport(
            document=document, file_status=ValidationStatus.VALID,
            venue_findings={3: []}, race_counts={3: 1},
            prediction_status=ValidationStatus.INVALID, validation_status=ValidationStatus.INVALID,
            preview_status=ValidationStatus.UNCONFIRMED, result_status=ValidationStatus.UNCONFIRMED,
        )
        with tempfile.TemporaryDirectory() as directory, patch(
            "boatrace_analyst.service.validate_payload", return_value=report
        ):
            result = run_ingestion(
                self.config(Path(directory) / "history.ndjson"), source=FakeSource(valid_payload(3)),
                calendar_provider=NoEventCalendar(),
            )
        venue = next(item for item in result.outcomes if item.venue_code == 5)
        self.assertEqual(venue.json_presence, JsonPresence.ABSENT)
        self.assertEqual(venue.calendar_status, CalendarStatus.NO_EVENT)
        self.assertEqual(venue.validation_status, ValidationStatus.VALID)
        self.assertEqual(result.validation_status, ValidationStatus.INVALID)
        self.assertEqual(result.prediction_status, ValidationStatus.INVALID)

    def test_venue_summary_requires_exactly_one_of_each_24_codes_and_conserves_matrix_total(self) -> None:
        cases = (
            ("complete", list(range(1, 25)), True),
            ("23 venues", list(range(1, 24)), False),
            ("duplicate code", [*range(1, 24), 23], False),
            ("missing code", [*range(1, 24), None], False),
        )
        for name, codes, expected_complete in cases:
            with self.subTest(case=name):
                outcomes = report_venue_outcomes(codes)
                summary = summarize_venue_outcomes(outcomes)
                combination_total = sum(
                    count
                    for per_calendar_state in summary["json_calendar_combinations"].values()
                    for count in per_calendar_state.values()
                )
                self.assertEqual(summary["complete_24_venue_set"], expected_complete)
                self.assertEqual(summary["matrix_total"], len(outcomes))
                self.assertEqual(combination_total, len(outcomes))

    def test_step_summary_uses_venue_summary_for_complete_incomplete_and_duplicate_sets(self) -> None:
        cases = (
            ("24 venues", list(range(1, 25)), "24/24", True),
            ("23 venues", list(range(1, 24)), "23/23", False),
            ("duplicate code", [*range(1, 24), 23], "24/24", False),
        )
        conflicting_display_venue = {
            "venue_code": 99, "venue_name": "display-only", "fetch_status": "failed",
            "data_status": "fetch_failed", "json_presence": "absent",
            "validation_status": "invalid", "calendar_status": "no_event",
            "race_count": None, "calendar_source": "mock://display", "calendar_evidence": "display only",
        }

        for name, codes, total_label, expected_complete in cases:
            with self.subTest(case=name), tempfile.TemporaryDirectory() as directory:
                outcomes = report_venue_outcomes(codes)
                summary = summarize_venue_outcomes(outcomes)
                run = self.sample_run_result().to_dict()
                run["venue_summary"] = summary
                # Deliberately conflict with the summary to prove the CLI does not recalculate it.
                run["venues"] = [conflicting_display_venue]
                path = Path(directory) / "summary.md"
                with patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(path)}, clear=False):
                    cli._write_github_summary(run)
                output = path.read_text(encoding="utf-8")

                self.assertIn(
                    f"24場照合合計: {total_label}; コードが1〜24を網羅={expected_complete}", output
                )
                self.assertIn(
                    f"JSON収録状態: あり={summary['json_data_present']}, なし={summary['json_data_absent']}, "
                    f"未観測={summary['json_not_observed']}",
                    output,
                )
                self.assertIn(
                    f"日次JSON取得状態: `{summary['daily_json_fetch_status']}`"
                    f"（日次JSON取得要求数={summary['daily_json_request_count']}）",
                    output,
                )
                self.assertIn(
                    f"日次JSON取得失敗の影響場数: {summary['daily_json_fetch_failed_affected_venue_count']}",
                    output,
                )
                self.assertIn(
                    f"開催予定状態: 予定あり={summary['calendar_scheduled']}, "
                    f"予定なし確認={summary['calendar_no_event']}, "
                    f"未確認={summary['calendar_unconfirmed']}",
                    output,
                )
                self.assertIn(
                    f"予定あり・JSON未掲載={summary['scheduled_json_absent']}, "
                    f"予定なし・JSONなし={summary['no_event_json_absent']}",
                    output,
                )
                self.assertIn("| absent |", output)
                self.assertIn("display-only", output)

    def test_target_date_mismatch_is_invalid_and_not_rewritten(self) -> None:
        raw = valid_payload(target=date(2026, 11, 26))
        report = validate_payload(raw, TARGET)
        self.assertEqual(report.validation_status, ValidationStatus.INVALID)
        self.assertIn(b"2026-11-26", raw)

    def test_invalid_json_is_file_level_error(self) -> None:
        report = validate_payload(b"{broken", TARGET)
        self.assertEqual(report.file_status, ValidationStatus.INVALID)
        self.assertEqual(report.findings[0].scope.value, "file")

    def test_unknown_stadium_code_is_invalid_and_survives_finding_aggregation(self) -> None:
        payload = json.dumps({"programs": {"stadiums": {"25": {"races": {}}}}}).encode("utf-8")
        report = validate_payload(payload, TARGET)
        finding = next(item for item in report.findings if item.code == "unknown_stadium_code")

        self.assertEqual(report.validation_status, ValidationStatus.INVALID)
        self.assertEqual(finding.severity, FindingSeverity.ERROR)
        self.assertIsNone(finding.venue_code)
        self.assertEqual(finding.field_path, "programs.stadiums.25")
        self.assertEqual(finding.actual_type, "25")

        aggregates, total = aggregate_findings(report.findings)
        aggregate = next(item for item in aggregates if item.finding_code == "unknown_stadium_code")
        self.assertEqual(total, len(report.findings))
        self.assertIsNone(aggregate.venue_code)
        self.assertEqual(aggregate.actual_type, "25")
        self.assertIn("programs.stadiums.25", aggregate.representative_json_paths)

    def test_race_identity_mismatch_is_race_level_error(self) -> None:
        raw = mutate_payload(lambda race: race.update(race_number=2))
        report = validate_payload(raw, TARGET)
        self.assertTrue(any(f.code == "key_value_mismatch" and f.scope.value == "race" for f in report.findings))

    def test_wrong_field_type_is_field_level_error(self) -> None:
        raw = mutate_payload(lambda race: race.update(distance="1800"))
        report = validate_payload(raw, TARGET)
        self.assertTrue(any(f.code == "field_type_mismatch" and f.field_path.endswith(".distance") for f in report.findings))

    def test_empty_racer_maps_are_independently_unconfirmed_not_errors(self) -> None:
        report = validate_payload(valid_payload(), TARGET)
        expected_paths = {
            "programs.stadiums.3.races.1.racers",
            "programs.stadiums.3.races.1.preview.racers",
            "programs.stadiums.3.races.1.result.racers",
        }
        empty_findings = [item for item in report.findings if item.code == "empty_racers_map"]
        self.assertEqual({item.field_path for item in empty_findings}, expected_paths)
        self.assertTrue(all(item.severity is FindingSeverity.UNCONFIRMED for item in empty_findings))
        self.assertFalse(any(item.severity is FindingSeverity.ERROR and item.field_path in expected_paths
                             for item in report.findings))
        self.assertEqual(report.prediction_status, ValidationStatus.UNCONFIRMED)
        self.assertEqual(report.preview_status, ValidationStatus.UNCONFIRMED)
        self.assertEqual(report.result_status, ValidationStatus.UNCONFIRMED)

    def test_empty_result_racers_do_not_change_prediction_status(self) -> None:
        document = json.loads(valid_payload())
        race = document["programs"]["stadiums"]["3"]["races"]["1"]
        race["racers"] = {"1": schema_racer(ENTRY_SCHEMA, 1)}
        race["preview"]["racers"] = {"1": schema_racer(PREVIEW_RACER_SCHEMA, 1)}
        empty_result = json.loads(json.dumps(document))
        populated_result = json.loads(json.dumps(document))
        empty_result["programs"]["stadiums"]["3"]["races"]["1"]["result"]["racers"] = {}
        populated_result["programs"]["stadiums"]["3"]["races"]["1"]["result"]["racers"] = {
            "1": schema_racer(RESULT_RACER_SCHEMA, 1),
        }

        empty_report = validate_payload(json.dumps(empty_result).encode("utf-8"), TARGET)
        populated_report = validate_payload(json.dumps(populated_result).encode("utf-8"), TARGET)
        self.assertEqual(empty_report.prediction_status, populated_report.prediction_status)
        self.assertTrue(any(item.code == "empty_racers_map"
                            and item.field_path.endswith("result.racers")
                            and item.severity is FindingSeverity.UNCONFIRMED
                            for item in empty_report.findings))
        self.assertEqual(empty_report.result_status, ValidationStatus.UNCONFIRMED)

    def test_nonempty_racer_maps_keep_normal_validation(self) -> None:
        def populate(race: dict) -> None:
            race["racers"] = {str(number): schema_racer(ENTRY_SCHEMA, number) for number in (1, 6)}
            race["preview"]["racers"] = {
                str(number): schema_racer(PREVIEW_RACER_SCHEMA, number) for number in (1, 6)
            }
            race["result"]["racers"] = {
                str(number): schema_racer(RESULT_RACER_SCHEMA, number) for number in (1, 6)
            }

        report = validate_payload(mutate_payload(populate), TARGET)
        racer_findings = [item for item in report.findings if ".racers." in item.field_path]
        self.assertFalse(any(item.code == "empty_racers_map" for item in report.findings))
        self.assertFalse(any(item.code in {"invalid_entry_key", "entry_number_out_of_range", "key_value_mismatch"}
                             for item in racer_findings))
        self.assertFalse(any(item.severity is FindingSeverity.ERROR for item in racer_findings))

    def test_validator_version_defaults_are_in_sync(self) -> None:
        self.assertEqual(VALIDATOR_VERSION, "phase1-validator-7")
        self.assertEqual(self.sample_run_result().validator_version, VALIDATOR_VERSION)

    def test_race_number_keys_require_canonical_strings_from_one_to_twelve(self) -> None:
        document = json.loads(valid_payload())
        race = document["programs"]["stadiums"]["3"]["races"]["1"]
        races: dict[str, dict] = {}
        for key in ("1", "12"):
            record = json.loads(json.dumps(race))
            record["race_number"] = int(key)
            record["preview"]["race_number"] = int(key)
            record["result"]["race_number"] = int(key)
            races[key] = record
        document["programs"]["stadiums"]["3"]["races"] = races
        report = validate_payload(json.dumps(document).encode("utf-8"), TARGET)
        self.assertFalse(any(item.code == "invalid_race_key" for item in report.findings))
        self.assertEqual(report.race_counts[3], 2)

    def test_invalid_race_number_keys_are_reported_and_skipped(self) -> None:
        for key in ("0", "13", "01", "1.0"):
            with self.subTest(race_key=key):
                document = json.loads(valid_payload())
                race = document["programs"]["stadiums"]["3"]["races"].pop("1")
                document["programs"]["stadiums"]["3"]["races"][key] = race
                report = validate_payload(json.dumps(document).encode("utf-8"), TARGET)
                path = f"programs.stadiums.3.races.{key}"
                findings = [item for item in report.findings if item.field_path == path]
                self.assertEqual(len(findings), 1)
                self.assertEqual(findings[0].code, "invalid_race_key")
                self.assertEqual(findings[0].severity, FindingSeverity.ERROR)
                self.assertEqual(findings[0].actual_type, key)
                self.assertFalse(any(item.field_path.startswith(path + ".") for item in report.findings))

    def test_frame_number_keys_require_canonical_strings_across_all_racer_maps(self) -> None:
        for key in ("01", "1.0"):
            with self.subTest(entry_key=key):
                def set_invalid_keys(race: dict) -> None:
                    race["racers"] = {key: schema_racer(ENTRY_SCHEMA, 1)}
                    race["preview"]["racers"] = {key: schema_racer(PREVIEW_RACER_SCHEMA, 1)}
                    race["result"]["racers"] = {key: schema_racer(RESULT_RACER_SCHEMA, 1)}

                report = validate_payload(mutate_payload(set_invalid_keys), TARGET)
                expected_paths = {
                    f"programs.stadiums.3.races.1{section}.racers.{key}"
                    for section in ("", ".preview", ".result")
                }
                invalid_findings = [item for item in report.findings if item.code == "invalid_entry_key"]
                self.assertEqual({item.field_path for item in invalid_findings}, expected_paths)
                self.assertTrue(all(item.severity is FindingSeverity.ERROR for item in invalid_findings))
                self.assertFalse(any(item.field_path.startswith(path + ".")
                                     for item in report.findings for path in expected_paths))

    def test_valid_frame_keys_one_and_six_apply_to_all_racer_maps(self) -> None:
        def set_valid_keys(race: dict) -> None:
            race["racers"] = {str(number): schema_racer(ENTRY_SCHEMA, number) for number in (1, 6)}
            race["preview"]["racers"] = {
                str(number): schema_racer(PREVIEW_RACER_SCHEMA, number) for number in (1, 6)
            }
            race["result"]["racers"] = {
                str(number): schema_racer(RESULT_RACER_SCHEMA, number) for number in (1, 6)
            }

        report = validate_payload(mutate_payload(set_valid_keys), TARGET)
        self.assertFalse(any(item.code in {"invalid_entry_key", "entry_number_out_of_range", "key_value_mismatch"}
                             for item in report.findings))

    def test_racer_frame_keys_must_be_between_one_and_six_in_all_sections(self) -> None:
        def set_racers(race: dict) -> None:
            racers = {str(number): {} for number in (0, 1, 6, 7)}
            race["racers"] = racers.copy()
            race["preview"]["racers"] = racers.copy()
            race["result"]["racers"] = racers.copy()

        raw = mutate_payload(set_racers)
        original = bytes(raw)
        report = validate_payload(raw, TARGET)
        range_findings = [item for item in report.findings if item.code == "entry_number_out_of_range"]

        self.assertEqual(report.validation_status, ValidationStatus.INVALID)
        self.assertEqual(len(range_findings), 6)
        self.assertTrue(all(item.severity is FindingSeverity.ERROR for item in range_findings))
        self.assertEqual({item.actual_type for item in range_findings}, {"0", "7"})
        self.assertEqual(
            {item.field_path for item in range_findings},
            {
                f"programs.stadiums.3.races.1{section}.racers.{number}"
                for section in ("", ".preview", ".result")
                for number in (0, 7)
            },
        )
        self.assertFalse(any(
            item.code == "entry_number_out_of_range" and item.actual_type in {"1", "6"}
            for item in report.findings
        ))
        self.assertEqual(raw, original)

    def test_place_number_codes_accept_only_defined_categorical_values(self) -> None:
        self.assertEqual(PLACE_NUMBER_CODES, frozenset((*range(1, 17), 99)))
        self.assertEqual(FINISH_PLACE_NUMBERS, frozenset(range(1, 7)))
        self.assertEqual(NON_FINISH_PLACE_NUMBERS, frozenset(range(7, 17)))
        self.assertEqual(OTHER_PLACE_NUMBER_CODES, frozenset({99}))
        self.assertEqual(
            FINISH_PLACE_NUMBERS | NON_FINISH_PLACE_NUMBERS | OTHER_PLACE_NUMBER_CODES,
            PLACE_NUMBER_CODES,
        )

        records = {
            1: result_racer(1, 3, 0.12),
            6: result_racer(6, 3, 0.12),
            7: result_racer(7, 3, 0.12),
            13: result_racer(13, 3, 0.12),
            14: result_racer(14, 3, -0.02, "F.02"),
            15: result_racer(15, 3, None, "L"),
            16: result_racer(16, None, None, "欠"),
            99: result_racer(99, 3, 0.12),
        }
        for code, racer in records.items():
            with self.subTest(place_number=code):
                report = validate_payload(with_result_racers({"3": racer}), TARGET)
                path = "result.racers.3.place_number"
                self.assertFalse(any(
                    item.code == "invalid_place_number_code"
                    and item.field_path.endswith(path)
                    for item in report.findings
                ))
                self.assertFalse(any(
                    item.code == "field_type_mismatch"
                    and item.field_path.endswith(path)
                    for item in report.findings
                ))
                self.assertNotEqual(report.validation_status, ValidationStatus.INVALID)
                identified = any(
                    item.code == "non_starter_identified" and item.actual_type == str(code)
                    for item in report.findings
                )
                self.assertEqual(identified, code in {14, 15, 16})

    def test_undefined_place_number_codes_are_errors_and_bool_is_not_integer(self) -> None:
        for code in (0, 17, 98, 100):
            with self.subTest(place_number=code):
                report = validate_payload(with_result_racers({"3": result_racer(code, 3, 0.12)}), TARGET)
                finding = next(
                    item for item in report.findings
                    if item.code == "invalid_place_number_code"
                    and item.field_path.endswith("result.racers.3.place_number")
                )
                self.assertEqual(finding.severity, FindingSeverity.ERROR)
                self.assertEqual(finding.actual_type, str(code))
                self.assertEqual(report.validation_status, ValidationStatus.INVALID)

        boolean_report = validate_payload(with_result_racers({"3": result_racer(True, 3, 0.12)}), TARGET)
        self.assertTrue(any(
            item.code == "field_type_mismatch"
            and item.field_path.endswith("result.racers.3.place_number")
            for item in boolean_report.findings
        ))
        self.assertFalse(any(item.code == "invalid_place_number_code" for item in boolean_report.findings))

    def test_place_number_14_identifies_flying_non_starter_as_info(self) -> None:
        report = validate_payload(with_result_racers({"3": result_racer(14, None, None, "F")}), TARGET)
        finding = next(item for item in report.findings if item.code == "non_starter_identified")
        self.assertEqual(finding.scope, FindingScope.RACE)
        self.assertEqual(finding.severity, FindingSeverity.INFO)
        self.assertEqual(finding.field_path, "programs.stadiums.3.races.1.result.racers.3.place_number")
        self.assertEqual(finding.actual_type, "14")
        self.assertIn("フライング欠場", finding.message)
        baseline = validate_payload(valid_payload(), TARGET)
        self.assertEqual(report.validation_status, baseline.validation_status)
        self.assertEqual(report.prediction_status, baseline.prediction_status)

    def test_place_number_15_identifies_late_non_starter_as_info(self) -> None:
        report = validate_payload(with_result_racers({"3": result_racer(15, None, None, "L")}), TARGET)
        finding = next(item for item in report.findings if item.code == "non_starter_identified")
        self.assertEqual(finding.actual_type, "15")
        self.assertIn("出遅れ欠場", finding.message)
        self.assertEqual(finding.severity, FindingSeverity.INFO)

    def test_place_number_16_identifies_non_starter_as_info(self) -> None:
        report = validate_payload(with_result_racers({"3": result_racer(16, None, None, "欠")}), TARGET)
        finding = next(item for item in report.findings if item.code == "non_starter_identified")
        self.assertEqual(finding.actual_type, "16")
        self.assertEqual(finding.message, "欠場")
        self.assertEqual(finding.severity, FindingSeverity.INFO)

    def test_non_starter_null_rules_are_distinct_by_place_number(self) -> None:
        cases = (
            (14, "F", {"course_number", "start_timing"}),
            (15, "L", {"course_number"}),
            (16, "欠", set()),
        )
        for code, source, expected_unconfirmed in cases:
            with self.subTest(place_number=code):
                report = validate_payload(with_result_racers({
                    "3": result_racer(code, None, None, source),
                }), TARGET)
                unconfirmed_fields = {
                    item.field_path.rsplit(".", 1)[-1]
                    for item in report.findings
                    if item.code == "null_semantics_unconfirmed"
                    and item.field_path.endswith((".course_number", ".start_timing"))
                }
                self.assertEqual(unconfirmed_fields, expected_unconfirmed)

    def test_flying_result_allows_course_and_negative_start_timing(self) -> None:
        report = validate_payload(with_result_racers({
            "3": result_racer(14, 5, -0.02, "F.02"),
        }), TARGET)
        self.assertFalse(any(item.code in {"non_starter_field_has_value", "flying_start_timing_not_negative"}
                             for item in report.findings))
        self.assertFalse(any(item.code == "field_type_mismatch"
                             and item.field_path.endswith((".course_number", ".start_timing"))
                             for item in report.findings))
        self.assertFalse(any(item.severity is FindingSeverity.ERROR for item in report.findings))

    def test_flying_result_null_start_timing_is_unconfirmed(self) -> None:
        report = validate_payload(with_result_racers({
            "3": result_racer(14, 5, None, "F"),
        }), TARGET)
        self.assertTrue(any(item.code == "null_semantics_unconfirmed"
                            and item.field_path.endswith("result.racers.3.start_timing")
                            for item in report.findings))

    def test_flying_result_zero_or_positive_start_timing_is_error(self) -> None:
        for timing in (0, 0.02):
            with self.subTest(start_timing=timing):
                report = validate_payload(with_result_racers({
                    "3": result_racer(14, 5, timing, "F"),
                }), TARGET)
                self.assertTrue(any(item.code == "flying_start_timing_not_negative"
                                    and item.field_path.endswith("result.racers.3.start_timing")
                                    and item.severity is FindingSeverity.ERROR
                                    for item in report.findings))

    def test_late_result_allows_course_value_and_null_start_timing(self) -> None:
        report = validate_payload(with_result_racers({
            "3": result_racer(15, 5, None, "L"),
        }), TARGET)
        self.assertFalse(any(item.code in {"non_starter_field_has_value", "field_type_mismatch"}
                             and item.field_path.endswith((".course_number", ".start_timing"))
                             for item in report.findings))
        self.assertFalse(any(item.code == "null_semantics_unconfirmed"
                             and item.field_path.endswith("result.racers.3.start_timing")
                             for item in report.findings))

    def test_absent_result_allows_both_course_and_start_nulls(self) -> None:
        report = validate_payload(with_result_racers({
            "3": result_racer(16, None, None, "欠"),
        }), TARGET)
        self.assertFalse(any(item.code in {"non_starter_field_has_value", "null_semantics_unconfirmed"}
                             and item.field_path.endswith((".course_number", ".start_timing"))
                             for item in report.findings))

    def test_result_start_timing_null_keeps_existing_late_source_rule(self) -> None:
        report = validate_payload(with_result_racers({"3": result_racer(1, 3, None, "L")}), TARGET)
        self.assertFalse(any(item.code == "null_semantics_unconfirmed"
                             and item.field_path.endswith("result.racers.3.start_timing")
                             for item in report.findings))

    def test_info_findings_do_not_change_validation_or_prediction_status(self) -> None:
        baseline = validate_payload(valid_payload(), TARGET)
        with_info = validate_payload(mutate_payload(lambda race: (
            race["result"].update(racers={"3": result_racer(14, None, None, "F")}),
            race["result"].update(refunds=[3]),
        )), TARGET)
        self.assertTrue(any(item.severity is FindingSeverity.INFO for item in with_info.findings))
        self.assertEqual(with_info.validation_status, baseline.validation_status)
        self.assertEqual(with_info.prediction_status, baseline.prediction_status)

    def test_refund_info_does_not_change_statuses_or_existing_findings(self) -> None:
        template = json.loads(valid_payload())
        race = template["programs"]["stadiums"]["3"]["races"]["1"]
        race["distance"] = "invalid distance"  # Existing ERROR.
        race["day_number"] = None  # Existing UNCONFIRMED.
        race["preview"]["wind_speed"] = None  # Preview UNCONFIRMED.
        race["result"]["technique_number"] = None  # Result UNCONFIRMED.
        same_input = json.dumps(template, separators=(",", ":")).encode("utf-8")

        without_refund_info = json.loads(same_input)
        with_refund_info = json.loads(same_input)
        without_refund_info["programs"]["stadiums"]["3"]["races"]["1"]["result"]["refunds"] = []
        with_refund_info["programs"]["stadiums"]["3"]["races"]["1"]["result"]["refunds"] = [3]
        baseline = validate_payload(json.dumps(without_refund_info).encode("utf-8"), TARGET)
        added_info = validate_payload(json.dumps(with_refund_info).encode("utf-8"), TARGET)

        refund_findings = [item for item in added_info.findings if item.code == "refund_identified"]
        self.assertEqual(len(refund_findings), 1)
        self.assertEqual(refund_findings[0].severity, FindingSeverity.INFO)
        self.assertEqual(refund_findings[0].actual_type, "3")
        self.assertFalse(any(item.code == "refund_identified" for item in baseline.findings))

        for status_name in ("validation_status", "prediction_status", "preview_status", "result_status"):
            with self.subTest(status=status_name):
                self.assertEqual(getattr(added_info, status_name), getattr(baseline, status_name))

        def non_info_findings(report):
            return [
                (item.scope, item.severity, item.code, item.field_path,
                 item.expected_type, item.actual_type)
                for item in report.findings if item.severity is not FindingSeverity.INFO
            ]

        self.assertEqual(non_info_findings(added_info), non_info_findings(baseline))
        self.assertTrue(any(item.severity is FindingSeverity.ERROR for item in baseline.findings))
        self.assertTrue(any(item.severity is FindingSeverity.UNCONFIRMED for item in baseline.findings))

    def test_absent_result_with_either_course_or_start_value_is_error(self) -> None:
        for field_name in ("course_number", "start_timing"):
            with self.subTest(field=field_name):
                racer = result_racer(16, None, None, "欠")
                racer[field_name] = 3 if field_name == "course_number" else 0.01
                report = validate_payload(with_result_racers({"3": racer}), TARGET)
                finding = next(item for item in report.findings
                               if item.code == "non_starter_field_has_value" and item.field_path.endswith(field_name))
                self.assertEqual(finding.severity, FindingSeverity.ERROR)
                self.assertEqual(report.validation_status, ValidationStatus.INVALID)

    def test_late_result_with_start_timing_value_is_error(self) -> None:
        report = validate_payload(with_result_racers({
            "3": result_racer(15, 5, 0.01, "L"),
        }), TARGET)
        self.assertTrue(any(item.code == "non_starter_field_has_value"
                            and item.field_path.endswith("result.racers.3.start_timing")
                            and item.severity is FindingSeverity.ERROR
                            for item in report.findings))

    def test_regular_place_course_null_remains_unconfirmed(self) -> None:
        report = validate_payload(with_result_racers({"3": result_racer(1, None, 0.12)}), TARGET)
        finding = next(item for item in report.findings
                       if item.code == "null_semantics_unconfirmed"
                       and item.field_path.endswith("result.racers.3.course_number"))
        self.assertEqual(finding.severity, FindingSeverity.UNCONFIRMED)
        self.assertFalse(any(item.code == "non_starter_identified" for item in report.findings))

    def test_null_place_number_is_unconfirmed_and_does_not_infer_non_starter(self) -> None:
        report = validate_payload(with_result_racers({"3": result_racer(None, 3, 0.12)}), TARGET)
        finding = next(item for item in report.findings
                       if item.code == "null_semantics_unconfirmed"
                       and item.field_path.endswith("result.racers.3.place_number"))
        self.assertEqual(finding.severity, FindingSeverity.UNCONFIRMED)
        self.assertFalse(any(item.code == "non_starter_identified" for item in report.findings))
        self.assertFalse(any(item.code == "invalid_place_number_code" for item in report.findings))
        self.assertNotEqual(report.validation_status, ValidationStatus.VALID)

    def test_result_non_starter_does_not_waive_preview_null_or_change_prediction_status(self) -> None:
        def with_preview_null(race: dict) -> None:
            race["preview"]["racers"] = {"3": {
                "entry_number": 3, "course_number": 3, "start_timing": None,
                "start_timing_source": "unknown", "weight": 70.0, "weight_source": "70",
                "weight_adjustment": 0.0, "weight_adjustment_source": "0",
                "exhibition_time": 6.8, "exhibition_time_source": "6.8",
                "tilt_adjustment": 0.0, "tilt_adjustment_source": "0",
                "propeller": None, "parts": [],
            }}

        non_starter = validate_payload(mutate_payload(lambda race: (
            race["result"].update(racers={"3": result_racer(14, None, None, "F")}),
            with_preview_null(race),
        )), TARGET)
        ordinary_result = validate_payload(mutate_payload(lambda race: (
            race["result"].update(racers={"3": result_racer(1, 3, 0.12)}),
            with_preview_null(race),
        )), TARGET)
        self.assertTrue(any(item.code == "null_semantics_unconfirmed"
                            and item.field_path.endswith("preview.racers.3.start_timing")
                            for item in non_starter.findings))
        self.assertEqual(non_starter.preview_status, ValidationStatus.UNCONFIRMED)
        self.assertEqual(non_starter.prediction_status, ordinary_result.prediction_status)

    def test_other_nonplacing_codes_are_not_inferred_as_non_starters(self) -> None:
        for code in (*range(7, 14), 99):
            with self.subTest(place_number=code):
                report = validate_payload(with_result_racers({
                    "3": result_racer(code, None, 0.12),
                }), TARGET)
                self.assertFalse(any(item.code == "non_starter_identified" for item in report.findings))
                self.assertTrue(any(item.code == "null_semantics_unconfirmed"
                                    and item.field_path.endswith("result.racers.3.course_number")
                                    for item in report.findings))

    def test_refund_frames_one_through_six_are_identified_as_info(self) -> None:
        report = validate_payload(mutate_payload(lambda race: race["result"].update(refunds=[1, 2, 3, 4, 5, 6])), TARGET)
        findings = [item for item in report.findings if item.code == "refund_identified"]
        self.assertEqual(len(findings), 6)
        self.assertTrue(all(item.scope is FindingScope.RACE and item.severity is FindingSeverity.INFO
                            for item in findings))
        self.assertEqual({item.actual_type for item in findings}, {"1", "2", "3", "4", "5", "6"})
        self.assertEqual({item.field_path.rsplit(".", 1)[-1] for item in findings}, {"0", "1", "2", "3", "4", "5"})

    def test_invalid_refund_frame_values_are_errors(self) -> None:
        report = validate_payload(mutate_payload(lambda race: race["result"].update(refunds=[0, 7, True, "3", {}])), TARGET)
        findings = [item for item in report.findings
                    if item.code in {"refund_entry_out_of_range", "array_item_type_mismatch"}]
        self.assertEqual(len(findings), 5)
        self.assertTrue(all(item.severity is FindingSeverity.ERROR for item in findings))
        self.assertEqual({item.field_path.rsplit(".", 1)[-1] for item in findings}, {"0", "1", "2", "3", "4"})
        self.assertFalse(any(item.code == "refund_identified" for item in report.findings))
        non_array = validate_payload(mutate_payload(lambda race: race["result"].update(refunds="3")), TARGET)
        self.assertTrue(any(item.code == "field_type_mismatch"
                            and item.field_path.endswith("result.refunds")
                            for item in non_array.findings))

    def test_empty_refunds_are_not_an_anomaly(self) -> None:
        report = validate_payload(mutate_payload(lambda race: race["result"].update(refunds=[])), TARGET)
        self.assertFalse(any(item.code.startswith("refund_") for item in report.findings))
        self.assertEqual(report.validation_status, validate_payload(valid_payload(), TARGET).validation_status)

    def test_day_number_null_allowed_only_for_documented_source(self) -> None:
        allowed = mutate_payload(lambda race: race.update(day_number=None, day_number_source="中止"))
        denied = mutate_payload(lambda race: race.update(day_number=None, day_number_source="初日"))
        allowed_findings = [f for f in validate_payload(allowed, TARGET).findings if f.field_path.endswith(".day_number")]
        denied_findings = [f for f in validate_payload(denied, TARGET).findings if f.field_path.endswith(".day_number")]
        self.assertEqual(allowed_findings, [])
        self.assertTrue(any(f.code == "null_semantics_unconfirmed" for f in denied_findings))

    def test_start_timing_null_requires_late_evidence(self) -> None:
        def put(record: dict, source: str | None) -> None:
            racer = {"entry_number": 1, "start_timing": None}
            if source is not None:
                racer["start_timing_source"] = source
            record["preview"]["racers"] = {"1": racer}
        late = mutate_payload(lambda race: put(race, "L"))
        unknown = mutate_payload(lambda race: put(race, None))
        late_findings = [f for f in validate_payload(late, TARGET).findings if f.field_path.endswith(".start_timing")]
        unknown_findings = [f for f in validate_payload(unknown, TARGET).findings if f.field_path.endswith(".start_timing")]
        self.assertEqual(late_findings, [])
        self.assertTrue(any(f.code == "null_semantics_unconfirmed" for f in unknown_findings))

    def test_result_null_without_structured_evidence_stays_unconfirmed_and_is_prediction_independent(self) -> None:
        raw = mutate_payload(lambda race: race["result"].update(technique_number=None))
        report = validate_payload(raw, TARGET)
        baseline = validate_payload(valid_payload(), TARGET)
        self.assertTrue(any(f.code == "null_semantics_unconfirmed" and f.field_path.endswith(".technique_number")
                            for f in report.findings))
        self.assertEqual(report.prediction_status, baseline.prediction_status)

    def test_non_string_day_number_source_never_raises_type_error(self) -> None:
        for source in ([], {}, 7, True):
            with self.subTest(source=source):
                raw = mutate_payload(lambda race: race.update(day_number=None, day_number_source=source))
                report = validate_payload(raw, TARGET)
                paths = [item for item in report.findings if item.field_path.endswith(".day_number")]
                self.assertTrue(any(item.code == "null_semantics_unconfirmed" for item in paths))
                self.assertTrue(any(item.code == "field_type_mismatch" and item.field_path.endswith("day_number_source")
                                    for item in report.findings))

    def test_nonstandard_json_numeric_constants_are_rejected(self) -> None:
        for constant in (b"NaN", b"Infinity", b"-Infinity"):
            with self.subTest(constant=constant):
                payload = (
                    b'{"programs":{"stadiums":{"3":{"races":{"1":{"date":"2026-11-27",'
                    b'"stadium_number":3,"race_number":1,"distance":' + constant + b"}}}}}}"
                )
                report = validate_payload(payload, TARGET)
                self.assertEqual(report.file_status, ValidationStatus.INVALID)
                self.assertTrue(any(item.code == "invalid_json" for item in report.findings))

    def test_invalid_source_type_is_saved_as_raw_before_validation_exception(self) -> None:
        payload = mutate_payload(lambda race: race.update(day_number=None, day_number_source=[]))
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory) / "history.ndjson")
            digest = hashlib.sha256(payload).hexdigest()

            def fail_after_raw_is_written(raw: bytes, target_date: date) -> ValidationReport:
                snapshot = config.raw_data_path / "raw" / f"{digest}.json.gz"
                self.assertTrue(snapshot.exists())
                self.assertEqual(gzip.decompress(snapshot.read_bytes()), raw)
                raise RuntimeError("synthetic validator failure")

            with patch("boatrace_analyst.service.validate_payload", side_effect=fail_after_raw_is_written):
                result = run_ingestion(config, source=FakeSource(payload))
            self.assertTrue(result.raw_payload_saved)
            self.assertEqual(result.payload_sha256, digest)
            self.assertEqual(result.validation_status, ValidationStatus.INVALID)
            self.assertTrue(config.history_path.exists())

    def test_entire_result_null_is_unconfirmed_but_prediction_inputs_are_separate(self) -> None:
        raw = mutate_payload(lambda race: race.update(result=None))
        report = validate_payload(raw, TARGET)
        self.assertTrue(any(f.code == "null_semantics_unconfirmed" and f.field_path.endswith(".result")
                            for f in report.findings))
        self.assertEqual(report.result_status, ValidationStatus.UNCONFIRMED)
        self.assertEqual(report.prediction_status, validate_payload(valid_payload(), TARGET).prediction_status)

    def test_preview_null_is_separate_and_unconfirmed_without_documented_case(self) -> None:
        raw = mutate_payload(lambda race: race["preview"].update(wind_speed=None))
        report = validate_payload(raw, TARGET)
        self.assertTrue(any(f.code == "null_semantics_unconfirmed" and ".preview.wind_speed" in f.field_path
                            for f in report.findings))
        self.assertEqual(report.preview_status, ValidationStatus.UNCONFIRMED)

    def test_missing_key_and_null_have_distinct_finding_codes(self) -> None:
        missing = mutate_payload(lambda race: race.pop("day_number", None))
        null = mutate_payload(lambda race: race.update(day_number=None))
        missing_codes = {f.code for f in validate_payload(missing, TARGET).findings if f.field_path.endswith(".day_number")}
        null_codes = {f.code for f in validate_payload(null, TARGET).findings if f.field_path.endswith(".day_number")}
        self.assertIn("field_missing", missing_codes)
        self.assertIn("null_semantics_unconfirmed", null_codes)

    def test_documented_propeller_payout_and_parts_nulls_are_contextual(self) -> None:
        def set_values(race: dict) -> None:
            race["preview"]["racers"] = {"1": {"entry_number": 1, "propeller": None, "parts": [{"number": 1, "quantity": None}]}}
            race["result"]["payouts"] = {"win": [{"combination": "1", "amount": None, "label": None}]}
            race["result"]["remarks"] = None
        report = validate_payload(mutate_payload(set_values), TARGET)
        allowed_paths = (".propeller", ".quantity", ".amount", ".label", ".remarks")
        self.assertFalse(any(f.code == "null_semantics_unconfirmed" and f.field_path.endswith(allowed_paths)
                             for f in report.findings))

    def test_payout_amount_and_label_nulls_follow_v1_schema(self) -> None:
        cases = (
            ("null amount", {"combination": "1", "amount": None, "label": "不成立"}, "amount"),
            ("null label", {"combination": "1", "amount": 100, "label": None}, "label"),
        )
        for name, payout, allowed_field in cases:
            with self.subTest(case=name):
                report = validate_payload(mutate_payload(
                    lambda race: race["result"].update(payouts={"win": [payout]})
                ), TARGET)
                self.assertFalse(any(
                    item.code == "null_semantics_unconfirmed"
                    and item.field_path.endswith(f".payouts.win.0.{allowed_field}")
                    for item in report.findings
                ))
                self.assertFalse(any(
                    item.code == "field_type_mismatch"
                    and item.field_path.endswith(f".payouts.win.0.{allowed_field}")
                    for item in report.findings
                ))

    def test_payout_combination_null_and_legacy_missing_label_are_unconfirmed(self) -> None:
        null_combination = validate_payload(mutate_payload(lambda race: race["result"].update(
            payouts={"win": [{"combination": None, "amount": 100, "label": None}]}
        )), TARGET)
        self.assertTrue(any(
            item.code == "null_semantics_unconfirmed"
            and item.field_path.endswith(".payouts.win.0.combination")
            for item in null_combination.findings
        ))
        self.assertNotEqual(null_combination.validation_status, ValidationStatus.VALID)

        legacy_missing_label = validate_payload(mutate_payload(lambda race: race["result"].update(
            payouts={"win": [{"combination": "1", "amount": 100}]}
        )), TARGET)
        self.assertTrue(any(
            item.code == "field_missing"
            and item.field_path.endswith(".payouts.win.0.label")
            for item in legacy_missing_label.findings
        ))

    def test_multiple_same_bet_type_payouts_and_void_or_refund_are_not_inferred_as_wins(self) -> None:
        def set_multiple_and_refund(race: dict) -> None:
            race["result"].update(
                payouts={"place": [
                    {"combination": "1", "amount": 140, "label": None},
                    {"combination": "3", "amount": 140, "label": None},
                ], "win": [
                    {"combination": "3", "amount": None, "label": "不成立"},
                ]},
                refunds=[3],
            )

        report = validate_payload(mutate_payload(set_multiple_and_refund), TARGET)
        self.assertFalse(any(
            item.severity is FindingSeverity.ERROR
            and ".result.payouts." in item.field_path
            for item in report.findings
        ))
        self.assertFalse(any(".result.payouts." in item.field_path for item in report.findings))
        refund_findings = [item for item in report.findings if item.code == "refund_identified"]
        self.assertEqual(len(refund_findings), 1)
        self.assertEqual(refund_findings[0].actual_type, "3")
        self.assertEqual(
            len(report.document["programs"]["stadiums"]["3"]["races"]["1"]["result"]["payouts"]["place"]),
            2,
        )
        self.assertEqual(
            report.document["programs"]["stadiums"]["3"]["races"]["1"]["result"]["payouts"]["win"][0]["label"],
            "不成立",
        )

    def test_21504_findings_aggregate_without_count_loss(self) -> None:
        findings: list[ValidationFinding] = []
        for venue_code in range(1, 15):
            for race_number in range(1, 13):
                for field_index in range(8):
                    field_name = f"measurement_{field_index}"
                    for entrant in range(1, 17):
                        findings.append(ValidationFinding(
                            FindingScope.FIELD, FindingSeverity.UNCONFIRMED, "null_semantics_unconfirmed",
                            f"programs.stadiums.{venue_code}.races.{race_number}.result.racers.{entrant}.{field_name}",
                            "synthetic null",
                            venue_code=venue_code, race_number=race_number, expected_type="number", actual_type="null",
                        ))
        groups, total = aggregate_findings(findings)
        self.assertEqual(len(findings), 21_504)
        self.assertEqual(total, len(findings))
        self.assertEqual(sum(group.occurrence_count for group in groups), len(findings))
        self.assertTrue(all(group.affected_race_count == 12 for group in groups))
        self.assertTrue(all(group.unique_path_count == 192 for group in groups))
        self.assertTrue(all(len(group.representative_json_paths) <= 5 for group in groups))
        self.assertTrue(all(group.scope is FindingScope.FIELD for group in groups))

    def test_database_url_absent_does_not_construct_postgres_or_attempt_connection(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory) / "history.ndjson")
            with patch("boatrace_analyst.postgres.PostgresHistoryRepository._connect") as connect:
                result = run_ingestion(config, source=FakeSource(valid_payload()))
                connect.assert_not_called()
            self.assertTrue(config.history_path.exists())
        self.assertEqual(result.persistence_status, "local_saved")

    def test_database_write_permission_requires_both_settings(self) -> None:
        denied_environments = (
            {}, {"DATABASE_URL": FAKE_DATABASE_URL}, {"PHASE1_DB_WRITE_ENABLED": "true"},
            {"DATABASE_URL": FAKE_DATABASE_URL, "PHASE1_DB_WRITE_ENABLED": "false"},
        )
        for environment in denied_environments:
            with self.subTest(environment=environment), self.assertRaises(PermissionError):
                require_database_write_permission(environ=environment)
        authorized = {"DATABASE_URL": FAKE_DATABASE_URL, "PHASE1_DB_WRITE_ENABLED": "true"}
        self.assertEqual(require_database_write_permission(FAKE_DATABASE_URL, environ=authorized), FAKE_DATABASE_URL)
        with self.assertRaises(PermissionError):
            require_database_write_permission("postgresql://different.invalid/db", environ=authorized)

    def test_postgres_repository_direct_construction_requires_both_settings(self) -> None:
        for environment in ({"PHASE1_DB_WRITE_ENABLED": "true"}, {"DATABASE_URL": FAKE_DATABASE_URL}):
            with patch.dict(os.environ, environment, clear=True), patch.object(PostgresHistoryRepository, "_connect") as connect:
                with self.assertRaises(PermissionError):
                    PostgresHistoryRepository(FAKE_DATABASE_URL)
                connect.assert_not_called()

    def test_direct_postgres_append_and_migration_are_blocked_when_flag_is_false(self) -> None:
        enabled = {"DATABASE_URL": FAKE_DATABASE_URL, "PHASE1_DB_WRITE_ENABLED": "true"}
        with patch.dict(os.environ, enabled, clear=True):
            repository = PostgresHistoryRepository(FAKE_DATABASE_URL)
        disabled = {"DATABASE_URL": FAKE_DATABASE_URL, "PHASE1_DB_WRITE_ENABLED": "false"}
        with patch.dict(os.environ, disabled, clear=True), patch.object(repository, "_connect") as connect:
            with self.assertRaises(PermissionError):
                repository.append(self.sample_run_result(), b"{}")
            with self.assertRaises(PermissionError):
                repository.migrate()
            connect.assert_not_called()

    def test_postgres_insert_is_mocked_and_persists_raw_metadata_and_hash(self) -> None:
        payload = b'{"db_payload":"bytes"}'
        digest = hashlib.sha256(payload).hexdigest()
        enabled = {"DATABASE_URL": FAKE_DATABASE_URL, "PHASE1_DB_WRITE_ENABLED": "true"}
        with patch.dict(os.environ, enabled, clear=True):
            repository = PostgresHistoryRepository(FAKE_DATABASE_URL)
            result = self.sample_run_result()
            result.payload_sha256 = digest
            result.raw_payload_saved = True
            result.raw_payload_size = len(payload)
            result.compressed_payload_size = 42
            result.raw_payload_ref = f"raw/{digest}.json.gz"
            result.raw_payload_root_ref = "artifact:phase1-output"
            race_finding = ValidationFinding(
                FindingScope.RACE, FindingSeverity.ERROR, "invalid_race_record",
                "programs.stadiums.3.races.1", "bad race", venue_code=3, race_number=1,
            )
            unknown_venue_finding = ValidationFinding(
                FindingScope.FILE, FindingSeverity.ERROR, "unknown_stadium_code",
                "programs.stadiums.25", "Venue key is not in the v1 venue table",
                venue_code=25, expected_type="1..24 v1 venue code", actual_type="25",
            )
            normal_venue_finding = ValidationFinding(
                FindingScope.FIELD, FindingSeverity.ERROR, "field_type_mismatch",
                "programs.stadiums.3.races.1.distance", "Wrong distance type",
                venue_code=3, race_number=1, expected_type="integer", actual_type="string",
            )
            refund_info_finding = ValidationFinding(
                FindingScope.RACE, FindingSeverity.INFO, "refund_identified",
                "programs.stadiums.3.races.1.result.refunds.0", "返還艇を識別",
                venue_code=3, race_number=1, expected_type="frame number 1..6", actual_type="3",
            )
            result.finding_aggregates, result.finding_total_occurrences = aggregate_findings(
                [race_finding, unknown_venue_finding, normal_venue_finding, refund_info_finding]
            )
            connection = Mock()
            cursor = Mock()
            connection.__enter__ = Mock(return_value=connection)
            connection.__exit__ = Mock(return_value=False)
            connection.cursor.return_value.__enter__ = Mock(return_value=cursor)
            connection.cursor.return_value.__exit__ = Mock(return_value=False)
            with patch.object(repository, "_connect", return_value=connection) as connect:
                result.persistence_status = "postgres_saved"
                self.assertEqual(repository.append(result, payload), "postgres_saved")
            connect.assert_called_once()
            sql, parameters = cursor.execute.call_args_list[0].args
            self.assertEqual(sql.count("%s"), len(parameters))
            self.assertIn("raw_payload BYTEA", (REPOSITORY_ROOT / "sql" / "001_phase1.sql").read_text())
            self.assertIn("raw_payload", sql)
            self.assertEqual(parameters[9], payload)
            self.assertEqual(parameters[10], ValidationStatus.UNCONFIRMED.value)
            self.assertEqual(parameters[13], result.validator_version)
            self.assertEqual(parameters[14], result.schema_version)
            self.assertEqual(parameters[15], result.aggregation_version)
            self.assertEqual(parameters[16], True)
            self.assertEqual(parameters[18], 42)
            self.assertEqual(parameters[19], result.raw_payload_ref)
            self.assertEqual(parameters[20], "artifact:phase1-output")
            finding_inserts = []
            for call in cursor.execute.call_args_list[1:]:
                finding_sql, finding_parameters = call.args
                self.assertIn("INSERT INTO validation_findings", finding_sql)
                finding_inserts.append(finding_parameters)

            invalid_parameters = next(
                params for params in finding_inserts if params[3] == "unknown_stadium_code"
            )
            invalid_json = json.loads(invalid_parameters[5])
            self.assertIsNone(invalid_parameters[6])
            self.assertEqual(invalid_json["venue_code"], 25)
            self.assertEqual(invalid_json["actual_type"], "25")
            self.assertIn("programs.stadiums.25", invalid_json["representative_json_paths"])

            normal_parameters = next(
                params for params in finding_inserts if params[3] == "field_type_mismatch"
            )
            self.assertEqual(normal_parameters[6], 3)

            race_parameters = next(
                params for params in finding_inserts if params[3] == "invalid_race_record"
            )
            self.assertEqual(race_parameters[1], FindingScope.RACE.value)
            self.assertEqual(json.loads(race_parameters[5])["scope"], FindingScope.RACE.value)

            info_parameters = next(params for params in finding_inserts if params[3] == "refund_identified")
            self.assertEqual(info_parameters[2], FindingSeverity.INFO.value)
            self.assertEqual(json.loads(info_parameters[5])["severity"], FindingSeverity.INFO.value)

    def test_postgres_venue_history_separates_daily_fetch_from_venue_state(self) -> None:
        enabled = {"DATABASE_URL": FAKE_DATABASE_URL, "PHASE1_DB_WRITE_ENABLED": "true"}
        outcome = VenueOutcome(
            venue_code=3,
            venue_name="江戸川",
            fetch_status=FetchStatus.SUCCESS,
            json_presence=JsonPresence.PRESENT,
            validation_status=ValidationStatus.VALID,
            race_count=12,
        )
        result = self.sample_run_result()
        result.fetch_status = FetchStatus.FAILED
        result.outcomes = [outcome]

        connection = Mock()
        cursor = Mock()
        connection.__enter__ = Mock(return_value=connection)
        connection.__exit__ = Mock(return_value=False)
        connection.cursor.return_value.__enter__ = Mock(return_value=cursor)
        connection.cursor.return_value.__exit__ = Mock(return_value=False)
        with patch.dict(os.environ, enabled, clear=True):
            repository = PostgresHistoryRepository(FAKE_DATABASE_URL)
            with patch.object(repository, "_connect", return_value=connection):
                self.assertEqual(repository.append(result, None), "postgres_saved")

        daily_json_sql, daily_json_parameters = cursor.execute.call_args_list[0].args
        self.assertIn("INSERT INTO ingestion_runs", daily_json_sql)
        self.assertIn("fetch_status", daily_json_sql)
        self.assertEqual(daily_json_parameters[5], FetchStatus.FAILED.value)

        venue_sql, venue_parameters = cursor.execute.call_args_list[1].args
        self.assertIn("daily_json_fetch_status", venue_sql)
        self.assertNotIn("(run_id, venue_code, target_date, observed_at, fetch_status,", venue_sql)
        self.assertEqual(venue_parameters[4], FetchStatus.FAILED.value)
        self.assertEqual(venue_parameters[5], JsonPresence.PRESENT.value)
        self.assertEqual(venue_parameters[6], DataStatus.SUCCESS.value)

    def test_disabled_write_flag_keeps_repository_on_local_ndjson(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.ndjson"
            config = self.config(path, {"DATABASE_URL": FAKE_DATABASE_URL, "PHASE1_DB_WRITE_ENABLED": "false"})
            with patch("boatrace_analyst.postgres.PostgresHistoryRepository") as postgres_repository:
                self.assertIsInstance(repository_for(config), JsonlHistoryRepository)
                postgres_repository.assert_not_called()
            result = run_ingestion(config, source=FakeSource(valid_payload()))
            self.assertEqual(result.persistence_status, "local_saved")
            self.assertTrue(path.exists())

    def test_run_ingestion_rejects_explicit_postgres_repository_before_fetch(self) -> None:
        enabled = {"DATABASE_URL": FAKE_DATABASE_URL, "PHASE1_DB_WRITE_ENABLED": "true"}
        with patch.dict(os.environ, enabled, clear=True):
            repository = PostgresHistoryRepository(FAKE_DATABASE_URL)
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory) / "history.ndjson", {"DATABASE_URL": FAKE_DATABASE_URL,
                                                                       "PHASE1_DB_WRITE_ENABLED": "false"})
            source = Mock()
            with patch.dict(os.environ, enabled, clear=True), patch.object(repository, "_connect") as connect:
                with self.assertRaises(PermissionError):
                    run_ingestion(config, source=source, repository=repository)
                source.fetch.assert_not_called()
                connect.assert_not_called()

    def test_raw_gzip_is_verified_and_reused_without_overwrite(self) -> None:
        payload = b'{ "raw" : [1, 2, 3] }\n'
        with tempfile.TemporaryDirectory() as directory:
            store = RawPayloadStore(Path(directory))
            record = store.save(payload)
            path = Path(directory) / str(record["raw_payload_ref"])
            original_compressed = path.read_bytes()
            self.assertEqual(gzip.decompress(original_compressed), payload)
            self.assertEqual(record["payload_sha256"], hashlib.sha256(payload).hexdigest())
            reused = store.save(payload)
            self.assertEqual(path.read_bytes(), original_compressed)
            self.assertEqual(reused["compressed_payload_size"], len(original_compressed))

    def test_raw_gzip_is_verified_before_atomic_no_clobber_publication(self) -> None:
        payload = b"atomic payload"
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            final = root / "raw" / f"{digest}.json.gz"
            real_link = os.link

            def verify_then_link(source: str, destination: str) -> None:
                source_path = Path(source)
                self.assertEqual(source_path.parent.resolve(), final.parent.resolve())
                self.assertTrue(source_path.name.startswith(f".{digest}."))
                self.assertTrue(source_path.exists())
                self.assertFalse(final.exists())
                self.assertEqual(gzip.decompress(source_path.read_bytes()), payload)
                real_link(source, destination)

            with patch("boatrace_analyst.repository.os.link", side_effect=verify_then_link) as link:
                saved = RawPayloadStore(root).save(payload)
            link.assert_called_once()
            self.assertTrue(final.exists())
            self.assertEqual(gzip.decompress(final.read_bytes()), payload)
            self.assertEqual(saved["raw_payload_ref"], f"raw/{digest}.json.gz")

    def test_raw_gzip_concurrent_saves_publish_one_complete_file(self) -> None:
        payload = b"same-content-from-concurrent-workers"
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def save_once(_: int) -> dict[str, object]:
                return RawPayloadStore(root).save(payload)
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(save_once, range(16)))
            final = root / "raw" / f"{digest}.json.gz"
            self.assertEqual(len(results), 16)
            self.assertTrue(all(item["payload_sha256"] == digest for item in results))
            self.assertEqual(gzip.decompress(final.read_bytes()), payload)
            self.assertEqual(list((root / "raw").glob("*.tmp")), [])

    def test_raw_gzip_failed_publication_leaves_no_final_or_temporary_file(self) -> None:
        payload = b"will not publish"
        digest = hashlib.sha256(payload).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch("boatrace_analyst.repository.os.link", side_effect=OSError("simulated publish failure")):
                with self.assertRaises(PersistenceError):
                    RawPayloadStore(root).save(payload)
            self.assertFalse((root / "raw" / f"{digest}.json.gz").exists())
            self.assertEqual(list((root / "raw").iterdir()), [])

    def test_raw_gzip_rejects_corrupt_existing_content(self) -> None:
        payload = b"original bytes"
        with tempfile.TemporaryDirectory() as directory:
            store = RawPayloadStore(Path(directory))
            record = store.save(payload)
            path = Path(directory) / str(record["raw_payload_ref"])
            path.write_bytes(b"not gzip")
            with self.assertRaises(PersistenceError):
                store.save(payload)

    def test_raw_payload_repository_rejects_repository_internal_paths(self) -> None:
        with self.assertRaises(ValueError):
            RawPayloadStore(REPOSITORY_ROOT / "local-raw-test")

    def test_raw_save_failure_is_partial_and_summary_is_still_recorded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory) / "history.ndjson")
            with patch("boatrace_analyst.service.RawPayloadStore.save", side_effect=PersistenceError("simulated disk full")):
                result = run_ingestion(config, source=FakeSource(valid_payload()))
            self.assertEqual(result.persistence_status, "partial")
            self.assertFalse(result.raw_payload_saved)
            self.assertTrue(config.history_path.exists())
            saved = json.loads(config.history_path.read_text(encoding="utf-8").splitlines()[-1])
            self.assertEqual(saved["persistence_status"], "partial")

    def test_ndjson_has_run_id_hash_reference_without_raw_json_body(self) -> None:
        raw = b'{"private_marker":"not-embedded-in-ndjson"}'
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory) / "history.ndjson")
            result = run_ingestion(config, source=FakeSource(raw))
            line = config.history_path.read_text(encoding="utf-8").splitlines()[-1]
            saved = json.loads(line)
            self.assertNotIn("not-embedded-in-ndjson", line)
            self.assertEqual(saved["run_id"], result.run_id)
            self.assertEqual(saved["payload_sha256"], hashlib.sha256(raw).hexdigest())
            self.assertTrue(saved["raw_payload_ref"].endswith(f"{saved['payload_sha256']}.json.gz"))
            self.assertTrue(saved["raw_payload_saved"])

    def test_ndjson_root_and_payload_reference_resolve_to_saved_raw_json(self) -> None:
        raw = b'{"resolvable":"snapshot"}'
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory) / "history.ndjson")
            result = run_ingestion(config, source=FakeSource(raw))
            saved = json.loads(config.history_path.read_text(encoding="utf-8").splitlines()[-1])
            resolved = resolve_raw_payload_path(saved["raw_payload_root_ref"], saved["raw_payload_ref"])
            self.assertEqual(resolved, (config.raw_data_path / str(saved["raw_payload_ref"])).resolve())
            self.assertEqual(gzip.decompress(resolved.read_bytes()), raw)
            self.assertEqual(saved["run_id"], result.run_id)
            self.assertEqual(saved["payload_sha256"], hashlib.sha256(raw).hexdigest())

    def test_file_raw_reference_must_match_raw_data_directory(self) -> None:
        with tempfile.TemporaryDirectory(prefix="phase1 raw ") as directory:
            external = Path(directory) / "raw-data"
            matching_ref = external.resolve().as_uri()
            self.assertIn("%20", matching_ref)
            values = {"PHASE1_RAW_DATA_DIR": str(external), "PHASE1_RAW_DATA_REF": matching_ref}
            config = AppConfig.from_environment(TARGET, values)
            self.assertEqual(config.raw_data_ref, matching_ref)

            values["PHASE1_RAW_DATA_REF"] = (Path(directory) / "different-root").resolve().as_uri()
            with self.assertRaisesRegex(ValueError, "does not match PHASE1_RAW_DATA_DIR"):
                AppConfig.from_environment(TARGET, values)

            with self.assertRaisesRegex(ValueError, "does not match PHASE1_RAW_DATA_DIR"):
                RawPayloadStore(external, values["PHASE1_RAW_DATA_REF"])

    def test_home_raw_reference_must_match_raw_data_directory(self) -> None:
        home = Path.home().resolve()
        raw_path = home / ".local" / "state" / "boatrace-analyst" / "reference-check"
        matching_ref = "~/" + raw_path.relative_to(home).as_posix()
        values = {"PHASE1_RAW_DATA_DIR": str(raw_path), "PHASE1_RAW_DATA_REF": matching_ref}
        config = AppConfig.from_environment(TARGET, values)
        self.assertEqual(config.raw_data_ref, matching_ref)

        values["PHASE1_RAW_DATA_REF"] = "~/.local/state/boatrace-analyst/other-root"
        with self.assertRaisesRegex(ValueError, "does not match PHASE1_RAW_DATA_DIR"):
            AppConfig.from_environment(TARGET, values)

    def test_artifact_raw_reference_is_bound_to_actions_runner_directory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            runner_temp = Path(directory) / "runner-temp"
            raw_dir = runner_temp / "phase1-output"
            artifact_name = "phase1-run-123456-1"
            values = {
                "GITHUB_ACTIONS": "true", "RUNNER_TEMP": str(runner_temp),
                "GITHUB_RUN_ID": "123456", "GITHUB_RUN_ATTEMPT": "1",
                "PHASE1_ARTIFACT_NAME": artifact_name,
                "PHASE1_ARTIFACT_DATA_DIR": str(raw_dir),
                "PHASE1_RAW_DATA_DIR": str(raw_dir),
                "PHASE1_RAW_DATA_REF": f"artifact://{artifact_name}",
            }
            config = AppConfig.from_environment(TARGET, values)
            self.assertEqual(config.raw_data_ref, f"artifact://{artifact_name}")

            values["PHASE1_RAW_DATA_DIR"] = str(runner_temp / "other-output")
            with self.assertRaisesRegex(ValueError, "PHASE1_ARTIFACT_DATA_DIR does not match"):
                AppConfig.from_environment(TARGET, values)

            values["PHASE1_RAW_DATA_DIR"] = str(raw_dir)
            values["PHASE1_ARTIFACT_NAME"] = "phase1-run-other"
            with self.assertRaisesRegex(ValueError, "artifact name does not match"):
                AppConfig.from_environment(TARGET, values)

            values["PHASE1_ARTIFACT_NAME"] = artifact_name
            values["GITHUB_ACTIONS"] = "false"
            with self.assertRaisesRegex(ValueError, "require a GitHub Actions runner"):
                AppConfig.from_environment(TARGET, values)

    def test_artifact_name_changes_with_run_attempt_and_rejects_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            runner_temp = Path(directory) / "runner-temp"
            raw_dir = runner_temp / "phase1-output"
            values = {
                "GITHUB_ACTIONS": "true", "RUNNER_TEMP": str(runner_temp),
                "GITHUB_RUN_ID": "123456", "GITHUB_RUN_ATTEMPT": "1",
                "PHASE1_ARTIFACT_NAME": "phase1-run-123456-1",
                "PHASE1_ARTIFACT_DATA_DIR": str(raw_dir),
                "PHASE1_RAW_DATA_DIR": str(raw_dir),
                "PHASE1_RAW_DATA_REF": "artifact://phase1-run-123456-1",
            }
            initial = AppConfig.from_environment(TARGET, values)
            self.assertEqual(initial.raw_data_ref, "artifact://phase1-run-123456-1")

            rerun_values = dict(values)
            rerun_values.update({
                "GITHUB_RUN_ATTEMPT": "2",
                "PHASE1_ARTIFACT_NAME": "phase1-run-123456-2",
                "PHASE1_RAW_DATA_REF": "artifact://phase1-run-123456-2",
            })
            rerun = AppConfig.from_environment(TARGET, rerun_values)
            self.assertEqual(rerun.raw_data_ref, "artifact://phase1-run-123456-2")
            self.assertNotEqual(initial.raw_data_ref, rerun.raw_data_ref)

            rerun_values["PHASE1_RAW_DATA_REF"] = "artifact://phase1-run-123456-1"
            with self.assertRaisesRegex(ValueError, "artifact name does not match"):
                AppConfig.from_environment(TARGET, rerun_values)

            rerun_values["PHASE1_RAW_DATA_REF"] = "artifact://phase1-run-123456-2"
            rerun_values["GITHUB_RUN_ATTEMPT"] = "0"
            with self.assertRaisesRegex(ValueError, "positive numeric values"):
                AppConfig.from_environment(TARGET, rerun_values)

            del rerun_values["GITHUB_RUN_ATTEMPT"]
            with self.assertRaisesRegex(ValueError, "require a GitHub Actions runner"):
                AppConfig.from_environment(TARGET, rerun_values)

    def test_artifact_reference_resolves_payload_relative_to_downloaded_artifact(self) -> None:
        payload = b"artifact raw snapshot"
        digest = hashlib.sha256(payload).hexdigest()
        artifact_name = "phase1-run-123456-1"
        with tempfile.TemporaryDirectory() as directory:
            extracted_root = Path(directory) / "downloaded-artifact"
            raw_path = extracted_root / "raw" / f"{digest}.json.gz"
            raw_path.parent.mkdir(parents=True)
            raw_path.write_bytes(gzip.compress(payload))

            resolved = resolve_raw_payload_path(
                f"artifact://{artifact_name}", f"raw/{digest}.json.gz",
                artifact_root=extracted_root, artifact_name=artifact_name,
            )
            self.assertEqual(resolved, raw_path.resolve())
            self.assertEqual(gzip.decompress(resolved.read_bytes()), payload)
            with self.assertRaisesRegex(ValueError, "does not match the NDJSON reference"):
                resolve_raw_payload_path(
                    f"artifact://{artifact_name}", f"raw/{digest}.json.gz",
                    artifact_root=extracted_root, artifact_name="another-run",
                )

    def test_external_raw_root_requires_non_absolute_reference_setting(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            external = Path(directory) / "raw"
            values = {"PHASE1_RAW_DATA_DIR": str(external)}
            with self.assertRaisesRegex(ValueError, "PHASE1_RAW_DATA_REF is required"):
                AppConfig.from_environment(TARGET, values)

    def test_reference_mismatch_never_records_success_with_a_wrong_raw_pointer(self) -> None:
        raw = valid_payload()
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory) / "history.ndjson")
            wrong_ref = (Path(directory) / "wrong-root").resolve().as_uri()
            invalid_config = replace(config, raw_data_ref=wrong_ref)
            result = run_ingestion(invalid_config, source=FakeSource(raw))

            self.assertEqual(result.persistence_status, "partial")
            self.assertFalse(result.raw_payload_saved)
            self.assertIsNone(result.raw_payload_ref)
            self.assertIsNone(result.raw_payload_root_ref)
            saved = json.loads(config.history_path.read_text(encoding="utf-8").splitlines()[-1])
            self.assertEqual(saved["persistence_status"], "partial")
            self.assertFalse(saved["raw_payload_saved"])
            self.assertIsNone(saved["raw_payload_ref"])
            self.assertIsNone(saved["raw_payload_root_ref"])
            self.assertFalse((config.raw_data_path / "raw" / f"{result.payload_sha256}.json.gz").exists())

    def test_bad_reference_settings_do_not_change_existing_raw_or_history(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "raw-data"
            raw_dir = root / "raw"
            raw_dir.mkdir(parents=True)
            existing_raw = raw_dir / "existing.json.gz"
            existing_raw.write_bytes(b"pre-existing raw bytes")
            history_path = Path(directory) / "history.ndjson"
            history_path.write_bytes(b'{"existing":"history"}\n')
            previous_raw = existing_raw.read_bytes()
            previous_history = history_path.read_bytes()

            values = {
                "PHASE1_LOCAL_HISTORY_PATH": str(history_path),
                "PHASE1_RAW_DATA_DIR": str(root),
                "PHASE1_RAW_DATA_REF": (Path(directory) / "wrong-root").resolve().as_uri(),
            }
            with self.assertRaisesRegex(ValueError, "does not match PHASE1_RAW_DATA_DIR"):
                AppConfig.from_environment(TARGET, values)
            with self.assertRaisesRegex(ValueError, "does not match PHASE1_RAW_DATA_DIR"):
                RawPayloadStore(root, values["PHASE1_RAW_DATA_REF"])

            self.assertEqual(existing_raw.read_bytes(), previous_raw)
            self.assertEqual(history_path.read_bytes(), previous_history)

    def test_ndjson_appends_runs_and_groups_not_raw_findings(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(Path(directory) / "history.ndjson")
            repository = JsonlHistoryRepository(config.history_path)
            first = run_ingestion(config, source=FakeSource(valid_payload()), repository=repository)
            first_line = config.history_path.read_text(encoding="utf-8").splitlines()[0]
            second = run_ingestion(config, source=FakeSource(valid_payload()), repository=repository)
            lines = config.history_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(lines[0], first_line)
            self.assertEqual(json.loads(lines[1])["run_id"], second.run_id)
            self.assertIn("finding_aggregates", lines[0])
            self.assertNotIn('"findings":', lines[0])
            self.assertEqual(json.loads(lines[0])["finding_total_occurrences"], len(first.findings))

    def test_cli_exit_codes_cover_all_verification_states(self) -> None:
        cases = (("valid", 0), ("invalid", 1), ("unconfirmed", 2), ("fetch_failed", 3))
        for status, expected_code in cases:
            with self.subTest(status=status):
                output, errors = StringIO(), StringIO()
                with patch.object(cli.AppConfig, "from_environment", return_value=object()), \
                     patch.object(cli, "run_ingestion", return_value=self.cli_result(status)), \
                     redirect_stdout(output), redirect_stderr(errors):
                    actual = cli.main(["run", "--target-date", TARGET.isoformat()])
                self.assertEqual(actual, expected_code)
                if status == "unconfirmed":
                    self.assertIn("未確定・検証未完了", errors.getvalue())

    def test_cli_persistence_failure_takes_priority_and_returns_four(self) -> None:
        for verification_status in ("valid", "invalid", "unconfirmed", "fetch_failed"):
            for persistence_status in ("partial", "failed", "not_saved", "mystery"):
                with self.subTest(verification=verification_status, persistence=persistence_status), \
                     patch.object(cli.AppConfig, "from_environment", return_value=object()), \
                     patch.object(cli, "run_ingestion", return_value=self.cli_result(verification_status, persistence_status)), \
                     redirect_stdout(StringIO()), redirect_stderr(StringIO()):
                    self.assertEqual(cli.main(["run"]), 4)

    def test_cli_unknown_validation_status_is_not_success(self) -> None:
        result = self.cli_result("valid")
        result.validation_status = "future_status"  # type: ignore[assignment]
        output, errors = StringIO(), StringIO()
        with patch.object(cli.AppConfig, "from_environment", return_value=object()), \
             patch.object(cli, "run_ingestion", return_value=result), \
             redirect_stdout(output), redirect_stderr(errors):
            self.assertEqual(cli.main(["run"]), 5)
        self.assertIn("検証状態不明", errors.getvalue())
        self.assertNotIn("検証完了: valid", errors.getvalue())

    def test_cli_step_summary_shows_states_and_does_not_call_unconfirmed_success(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "summary.md"
            run = self.sample_run_result().to_dict()
            run["verification_status"] = "unconfirmed"
            run["finding_total_occurrences"] = 4
            run["finding_aggregates"] = [{"severity": "info", "occurrence_count": 2}]
            outcome = VenueOutcome(
                venue_code=3, venue_name="江戸川", fetch_status=FetchStatus.SUCCESS,
                json_presence=JsonPresence.PRESENT, validation_status=ValidationStatus.UNCONFIRMED,
                calendar_status=CalendarStatus.UNCONFIRMED, race_count=12,
                calendar_source="mock://calendar/3", calendar_evidence="mock evidence",
            )
            run["venue_summary"] = summarize_venue_outcomes([outcome])
            run["venues"] = [outcome.to_dict()]
            with patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(path)}, clear=False):
                cli._write_github_summary(run)
            text = path.read_text(encoding="utf-8")
            self.assertIn("未確定・検証未完了", text)
            self.assertIn("success", text)
            self.assertIn("Finding総数: 4", text)
            self.assertIn("info=2", text)
            self.assertIn("JSON収録状態: あり=1", text)
            self.assertIn("24場照合合計: 1/1", text)
            self.assertIn("開催予定は、実際にレースが開催された証明ではありません。", text)
            self.assertIn("mock://calendar/3", text)
            self.assertIn("mock evidence", text)

    def test_cli_displays_daily_json_failure_and_affected_venues_without_per_venue_fetch_claim(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            run_result = run_ingestion(
                self.config(Path(directory) / "history.ndjson"),
                source=FakeSource(error_code="network_error"),
            )
            summary_path = Path(directory) / "summary.md"
            with patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary_path)}, clear=False):
                cli._write_github_summary(run_result.to_dict())
            output = summary_path.read_text(encoding="utf-8")

        self.assertIn("日次JSON取得状態: `failed`（日次JSON取得要求数=1）", output)
        self.assertIn("日次JSON取得失敗の影響場数: 24", output)
        self.assertIn("場別DataStatus内訳（取得試行回数ではありません）", output)
        self.assertIn("JSON収録状態: あり=0, なし=0, 未観測=24", output)
        self.assertIn("| not_observed | 0 | 0 | 24 |", output)  # calendar-unconfirmed remains separate
        self.assertNotIn("24場の取得状態", output)
        self.assertNotIn("| 場コード | 場名 | 取得 |", output)
        self.assertNotIn("fetch_status", output)
        self.assertEqual(
            output.count("| not_observed | unconfirmed | unconfirmed | — |"), 24
        )

    def test_workflow_is_manual_only_keeps_artifact_on_nonzero_and_retains_30_days(self) -> None:
        workflow = (REPOSITORY_ROOT / ".github" / "workflows" / "phase1-ingestion.yml").read_text(encoding="utf-8")
        self.assertIn("workflow_dispatch:", workflow)
        self.assertNotIn("\n  push:\n", workflow)
        self.assertIn("retention-days: 30", workflow)
        self.assertIn("if: always()", workflow)
        self.assertIn("continue-on-error: true", workflow)
        self.assertIn("PHASE1_RAW_DATA_DIR", workflow)
        self.assertIn(
            "PHASE1_RAW_DATA_REF: artifact://phase1-run-${{ github.run_id }}-${{ github.run_attempt }}",
            workflow,
        )
        self.assertIn(
            "PHASE1_ARTIFACT_NAME: phase1-run-${{ github.run_id }}-${{ github.run_attempt }}",
            workflow,
        )
        self.assertIn("PHASE1_ARTIFACT_DATA_DIR: ${{ github.workspace }}/.phase1-output", workflow)
        self.assertIn("name: ${{ env.PHASE1_ARTIFACT_NAME }}", workflow)
        self.assertIn("path: ${{ env.PHASE1_ARTIFACT_DATA_DIR }}", workflow)
        self.assertIn("local_saved|postgres_saved", workflow)
        self.assertIn("Unknown or failed persistence state", workflow)
        self.assertIn("Unknown validation state", workflow)
        self.assertIn("case \"$STATUS\" in", workflow)
        self.assertNotIn("schedule:", workflow)
        self.assertNotIn("pull_request:", workflow)
        self.assertNotIn("push:", workflow)
        self.assertIn('PHASE1_DB_WRITE_ENABLED: "false"', workflow)

    def test_sql_guards_history_tables_against_update_and_delete(self) -> None:
        schema = (REPOSITORY_ROOT / "sql" / "001_phase1.sql").read_text(encoding="utf-8")
        self.assertGreaterEqual(schema.count("BEFORE UPDATE OR DELETE"), 3)
        self.assertIn("Phase 1 history is append-only", schema)
        for column in ("raw_payload BYTEA", "payload_sha256", "validator_version", "schema_version",
                       "aggregation_version", "raw_payload_saved", "raw_payload_size",
                       "compressed_payload_size", "raw_payload_ref", "prediction_status",
                       "raw_payload_root_ref", "preview_validation_status", "result_validation_status"):
            self.assertIn(column, schema)

    def test_sql_migration_is_idempotent_and_preserves_unrecorded_legacy_states(self) -> None:
        schema = (REPOSITORY_ROOT / "sql" / "001_phase1.sql").read_text(encoding="utf-8")
        self.assertIn("ADD COLUMN IF NOT EXISTS prediction_status", schema)
        self.assertIn("ADD COLUMN IF NOT EXISTS raw_payload_root_ref", schema)
        self.assertIn("ingestion_runs_prediction_state_v2", schema)
        self.assertIn("ingestion_runs_preview_state_v2", schema)
        self.assertIn("ingestion_runs_result_state_v2", schema)
        self.assertIn("ingestion_runs_persistence_state_v2", schema)
        self.assertIn("DEFAULT 'not_recorded'", schema)
        self.assertIn("'unknown'", schema)
        self.assertIn("VALIDATE CONSTRAINT ingestion_runs_prediction_state_v2", schema)
        self.assertIn("DROP CONSTRAINT IF EXISTS validation_findings_severity_check", schema)
        self.assertIn("CHECK (severity IN ('error', 'unconfirmed', 'info')) NOT VALID", schema)
        self.assertIn("VALIDATE CONSTRAINT validation_findings_severity_check", schema)
        self.assertIn("BEFORE UPDATE OR DELETE ON validation_findings", schema)
        self.assertNotRegex(schema, r"UPDATE\s+ingestion_runs\s+SET")
        self.assertNotRegex(schema, r"UPDATE\s+validation_findings\s+SET")
        self.assertNotRegex(schema, r"DELETE\s+FROM\s+validation_findings")
        self.assertGreaterEqual(schema.count("DROP TRIGGER IF EXISTS"), 3)

    def test_venue_daily_fetch_status_migration_renames_legacy_column_idempotently(self) -> None:
        schema = (REPOSITORY_ROOT / "sql" / "001_phase1.sql").read_text(encoding="utf-8")
        self.assertIn(
            "daily_json_fetch_status TEXT NOT NULL CHECK (daily_json_fetch_status IN ('not_attempted', 'success', 'failed'))",
            schema,
        )
        self.assertIn("has_legacy_fetch_status BOOLEAN", schema)
        self.assertIn("has_daily_json_fetch_status BOOLEAN", schema)
        self.assertIn("IF has_legacy_fetch_status AND has_daily_json_fetch_status THEN", schema)
        self.assertIn("RENAME COLUMN fetch_status TO daily_json_fetch_status", schema)
        self.assertIn("Both venue fetch-status columns exist", schema)
        self.assertIn(
            "Neither legacy fetch_status nor daily_json_fetch_status exists; reconcile the schema before migration",
            schema,
        )
        self.assertNotIn("ADD COLUMN daily_json_fetch_status", schema)
        self.assertIn("COMMENT ON COLUMN venue_acquisition_history.daily_json_fetch_status", schema)
        self.assertNotRegex(schema, r"UPDATE\s+venue_acquisition_history\s+SET")
        self.assertNotRegex(schema, r"DROP\s+COLUMN\s+fetch_status")


if __name__ == "__main__":
    unittest.main()
