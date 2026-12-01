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
    data_counts = Counter(item.get("data_status", "unknown") for item in venues if isinstance(item, dict))
    validation_counts = Counter(item.get("validation_status", "unknown") for item in venues if isinstance(item, dict))
    calendar_counts = Counter(item.get("calendar_status", "unknown") for item in venues if isinstance(item, dict))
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
        f"- 24場の取得状態: {json.dumps(dict(sorted(data_counts.items())), ensure_ascii=False)}",
        f"- 24場の検証状態: {json.dumps(dict(sorted(validation_counts.items())), ensure_ascii=False)}",
        f"- 24場の開催状態: {json.dumps(dict(sorted(calendar_counts.items())), ensure_ascii=False)}",
        "",
    ]
    try:
        with open(summary_path, "a", encoding="utf-8") as stream:
            stream.write("\n".join(lines))
    except OSError:
        print("GitHub Step Summaryの書き込みに失敗しました。", file=sys.stderr)


if __name__ == "__main__":
    raise SystemExit(main())
