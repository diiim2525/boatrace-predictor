"""Command-line entry point with explicit verification and persistence outcomes."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter

from .config import AppConfig
from .models import PersistenceStatus, ValidationStatus
from .postgres import PostgresHistoryRepository
from .repository import repository_for
from .service import run_ingestion


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="boatrace-phase1")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="Fetch, validate, and append one target-date run")
    run.add_argument("--target-date", default=None, help="Target date YYYY-MM-DD; defaults to Japan local date")
    commands.add_parser("migrate", help="Apply the Phase 1 schema using an explicitly enabled DB")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        config = AppConfig.from_environment(getattr(args, "target_date", None))
        if args.command == "migrate":
            if not config.db_write_enabled or not config.database_url:
                print("DB migration refused: DATABASE_URL and PHASE1_DB_WRITE_ENABLED=true are required", file=sys.stderr)
                return 5
            PostgresHistoryRepository(config.database_url).migrate()
            print("Phase 1 schema applied")
            return 0
        result = run_ingestion(config)
    except Exception as exc:
        print(f"Phase 1 execution error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 5

    print(json.dumps(result.to_dict(), ensure_ascii=False, separators=(",", ":")))
    if result.persistence_status == PersistenceStatus.PARTIAL.value:
        print("保存は部分成功です。原文またはDB保存が完了していません。", file=sys.stderr)
    elif result.persistence_status == PersistenceStatus.FAILED.value:
        print("保存失敗: レポートの永続保存を確認できません。", file=sys.stderr)
    elif result.persistence_status == PersistenceStatus.LOCAL_SAVED.value:
        print("ローカル保存です。PostgreSQLへの保存完了を意味しません。", file=sys.stderr)
    elif result.persistence_status == PersistenceStatus.NOT_SAVED.value:
        print("未保存です。", file=sys.stderr)
    elif result.persistence_status not in {
        PersistenceStatus.POSTGRES_SAVED.value,
        PersistenceStatus.NOT_SAVED.value,
    }:
        print("保存状態不明です。保存成功とは扱いません。", file=sys.stderr)

    if result.verification_status == "unconfirmed":
        print("未確定・検証未完了", file=sys.stderr)
    elif result.verification_status == "fetch_failed":
        print("取得失敗", file=sys.stderr)
    elif result.verification_status == "invalid":
        print("データ不正", file=sys.stderr)
    elif result.verification_status == ValidationStatus.VALID.value:
        print("検証完了: valid", file=sys.stderr)
    else:
        print("検証状態不明。成功とは扱いません。", file=sys.stderr)

    _write_github_summary(result.to_dict())
    return _exit_code(result.verification_status, result.persistence_status)


def _exit_code(verification_status: str, persistence_status: str) -> int:
    if persistence_status not in {
        PersistenceStatus.LOCAL_SAVED.value,
        PersistenceStatus.POSTGRES_SAVED.value,
    }:
        return 4
    if verification_status == "fetch_failed":
        return 3
    if verification_status == ValidationStatus.INVALID.value:
        return 1
    if verification_status == ValidationStatus.UNCONFIRMED.value:
        return 2
    if verification_status == ValidationStatus.VALID.value:
        return 0
    return 5


def _write_github_summary(run: dict[str, object]) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    venues = run.get("venues") if isinstance(run.get("venues"), list) else []
    raw_venue_summary = run.get("venue_summary")
    venue_summary = raw_venue_summary if isinstance(raw_venue_summary, dict) else {}
    data_counts = _summary_group(venue_summary, "data_status_counts")
    validation_counts = _summary_group(venue_summary, "validation_status_counts")
    calendar_counts = _summary_group(venue_summary, "calendar_status_counts")
    json_presence_counts = _summary_group(venue_summary, "json_presence_counts")
    json_calendar_counts = _summary_group(venue_summary, "json_calendar_combinations")
    absent_calendar_counts = _summary_group(json_calendar_counts, "absent")
    daily_json_fetch_status = venue_summary.get("daily_json_fetch_status", "unknown")
    daily_json_request_count = venue_summary.get("daily_json_request_count", "unknown")
    failed_affected_venues = venue_summary.get("daily_json_fetch_failed_affected_venue_count", "unknown")
    fetch_status_matches = venue_summary.get("venue_fetch_status_matches_daily_json", False)
    report_venue_total = venue_summary.get("total_venues", "unknown")
    matrix_total = venue_summary.get("matrix_total", "unknown")
    venue_set_complete = venue_summary.get("complete_24_venue_set", False)
    aggregates = run.get("finding_aggregates") if isinstance(run.get("finding_aggregates"), list) else []
    groups_by_severity: Counter[str] = Counter()
    for group in aggregates:
        if isinstance(group, dict):
            groups_by_severity[str(group.get("severity", "unknown"))] += int(group.get("occurrence_count", 0))
    status = run.get("verification_status", "unknown")
    title = "未確定・検証未完了" if status == "unconfirmed" else str(status)
    lines = [
        "## BOATRACE ANALYST Phase 1",
        "",
        f"- 検証状態: **{title}**",
        f"- 予測入力（出走表・直前）: `{run.get('prediction_status', 'unknown')}`",
        f"- 直前情報: `{run.get('preview_validation_status', 'unknown')}` / 結果情報: `{run.get('result_validation_status', 'unknown')}`",
        f"- 保存状態: `{run.get('persistence_status', 'unknown')}`",
        f"- Finding総数: {run.get('finding_total_occurrences', 0)}",
        f"- Finding件数（severity別）: error={groups_by_severity['error']}, unconfirmed={groups_by_severity['unconfirmed']}, info={groups_by_severity['info']}",
        f"- 日次JSON取得状態: `{daily_json_fetch_status}`（日次JSON取得要求数={daily_json_request_count}）",
        f"- 日次JSON取得失敗の影響場数: {failed_affected_venues}",
        f"- 場別DataStatus内訳（取得試行回数ではありません）: {json.dumps(dict(sorted(data_counts.items())), ensure_ascii=False)}",
        f"- 場別fetch状態との整合: {fetch_status_matches}",
        f"- 24場の検証状態: {json.dumps(dict(sorted(validation_counts.items())), ensure_ascii=False)}",
        f"- 24場の開催状態: {json.dumps(dict(sorted(calendar_counts.items())), ensure_ascii=False)}",
        f"- JSON収録状態: あり={json_presence_counts.get('present', 0)}, なし={json_presence_counts.get('absent', 0)}, 未観測={json_presence_counts.get('not_observed', 0)}",
        f"- 開催予定状態: 予定あり={calendar_counts.get('scheduled', 0)}, 予定なし確認={calendar_counts.get('no_event', 0)}, 未確認={calendar_counts.get('unconfirmed', 0)}",
        f"- 照合: 予定あり・JSON未掲載={absent_calendar_counts.get('scheduled', 0)}, 予定なし・JSONなし={absent_calendar_counts.get('no_event', 0)}",
        f"- 24場照合合計: {matrix_total}/{report_venue_total}; コードが1〜24を網羅={venue_set_complete}",
        "- JSON収録状態×開催予定状態:",
        "| JSON状態 | 予定あり | 予定なし確認 | 未確認 |",
        "| --- | ---: | ---: | ---: |",
        *[
            f"| {json_state} | {_summary_group(json_calendar_counts, json_state).get('scheduled', 0)} | {_summary_group(json_calendar_counts, json_state).get('no_event', 0)} | {_summary_group(json_calendar_counts, json_state).get('unconfirmed', 0)} |"
            for json_state in ("present", "absent", "not_observed")
        ],
        "",
        "開催予定は、実際にレースが開催された証明ではありません。",
        "",
        "### 場別状態",
        "",
        "| 場コード | 場名 | JSON内 | 開催予定 | 検証 | レース数 | カレンダー取得元 | 根拠 |",
        "| ---: | --- | --- | --- | --- | ---: | --- | --- |",
        *[
            "| " + " | ".join(_summary_cell(item.get(key)) for key in (
                "venue_code", "venue_name", "json_presence", "calendar_status",
                "validation_status", "race_count", "calendar_source",
                "calendar_evidence",
            )) + " |"
            for item in venues if isinstance(item, dict)
        ],
        "",
    ]
    try:
        with open(summary_path, "a", encoding="utf-8") as stream:
            stream.write("\n".join(lines))
    except OSError:
        print("GitHub Step Summaryの書き込みに失敗しました。", file=sys.stderr)


def _summary_cell(value: object) -> str:
    if value is None:
        return "—"
    return str(value).replace("|", "\\|").replace("\r", " ").replace("\n", " ")


def _summary_group(summary: dict[str, object], key: str) -> dict[str, object]:
    value = summary.get(key)
    return value if isinstance(value, dict) else {}


if __name__ == "__main__":
    raise SystemExit(main())
