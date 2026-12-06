import argparse
import json
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from aviation_ops.config import Settings, get_settings
from aviation_ops.storage import MinIOStorage


def inspect_quarantine(
    *,
    source: str = "all",
    date_filter: str | None = None,
    limit: int = 20,
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
) -> dict[str, Any]:
    """Scan MinIO dead-letter quarantine JSONL logs and summarize rejection causes."""
    cfg = settings or get_settings()
    store = storage or MinIOStorage(cfg)

    prefix = "quarantine/" if source == "all" else f"quarantine/{source}/"
    candidate_keys = [k for k in store.list_keys(prefix) if k.endswith(".jsonl")]

    if date_filter:
        parts = date_filter.strip().split("-")
        if len(parts) != 3 or any(not p.isdigit() for p in parts):
            raise ValueError(f"Expected YYYY-MM-DD for --date, got {date_filter!r}")
        hive_date = f"year={parts[0]}/month={parts[1].zfill(2)}/day={parts[2].zfill(2)}"
        candidate_keys = [k for k in candidate_keys if hive_date in k]

    by_source: Counter[str] = Counter()
    by_reason: Counter[str] = Counter()
    sample_records: list[dict[str, Any]] = []
    total_records = 0

    for key in sorted(candidate_keys, reverse=True):
        key_parts = key.split("/")
        src_name = key_parts[1] if len(key_parts) > 1 else "unknown"
        raw_text = store.read_text(key)
        for line in raw_text.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            try:
                rec = json.loads(stripped)
            except json.JSONDecodeError:
                rec = {"error_reason": "unparseable_jsonl_line", "raw_payload": stripped}
            if not isinstance(rec, dict):
                rec = {"error_reason": "non_object_jsonl_line", "raw_payload": rec}

            total_records += 1
            by_source[src_name] += 1
            reason = str(rec.get("error_reason") or "unknown_reason")
            by_reason[reason] += 1

            if len(sample_records) < max(limit, 0):
                sample_records.append(
                    {
                        "s3_key": key,
                        "source": src_name,
                        "batch_id": rec.get("batch_id"),
                        "rejected_at_utc": rec.get("rejected_at_utc"),
                        "error_reason": reason,
                        "raw_payload": rec.get("raw_payload"),
                    }
                )

    return {
        "files_scanned": len(candidate_keys),
        "total_quarantined_records": total_records,
        "counts_by_source": dict(by_source),
        "top_error_reasons": dict(by_reason.most_common(10)),
        "sample_records": sample_records,
    }


def _format_quarantine_report(summary: dict[str, Any]) -> str:
    lines = [
        "=== Aviation Lakehouse Dead-Letter Quarantine Summary ===",
        f"Files scanned             : {summary['files_scanned']}",
        f"Total quarantined records : {summary['total_quarantined_records']}",
    ]
    by_source: dict[str, int] = summary["counts_by_source"]
    if by_source:
        lines.append("By source:")
        for src, count in sorted(by_source.items()):
            lines.append(f"  - {src}: {count}")

    reasons: dict[str, int] = summary["top_error_reasons"]
    if reasons:
        lines.append("Top rejection reasons:")
        for reason, count in reasons.items():
            lines.append(f"  - [{count}x] {reason}")

    samples: list[dict[str, Any]] = summary["sample_records"]
    if samples:
        lines.append(f"Recent sample records (showing {len(samples)}):")
        for idx, rec in enumerate(samples, start=1):
            lines.append(
                f"  {idx}. [{rec['source']}] batch={rec['batch_id']} "
                f"at={rec['rejected_at_utc']} | {rec['error_reason']}"
            )
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="aviation-ops",
        description="Aviation Operations Lakehouse CLI utilities.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    quarantine_parser = subparsers.add_parser(
        "quarantine",
        help="Dead-letter quarantine inspection commands.",
    )
    q_sub = quarantine_parser.add_subparsers(dest="quarantine_action", required=True)
    inspect_parser = q_sub.add_parser(
        "inspect",
        help="Summarize and inspect rejected JSONL records in MinIO quarantine.",
    )
    inspect_parser.add_argument(
        "--source",
        choices=("all", "opensky", "metar"),
        default="all",
        help="Filter quarantine prefix by source feed.",
    )
    inspect_parser.add_argument(
        "--date",
        default=None,
        help="Optional UTC partition date filter (YYYY-MM-DD).",
    )
    inspect_parser.add_argument(
        "--limit",
        type=int,
        default=10,
        help="Maximum sample rejected records to display.",
    )
    inspect_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit machine-readable JSON output.",
    )

    demo_parser = subparsers.add_parser(
        "demo",
        help="Replay the recorded 6-hour monsoon squall dataset through the pipeline.",
    )
    demo_parser.add_argument(
        "--replay-dir",
        type=Path,
        default=Path("data/recorded_squall"),
        help="Directory containing recorded squall seed files.",
    )

    metrics_parser = subparsers.add_parser(
        "metrics-server",
        help="Run the Prometheus /metrics HTTP exporter.",
    )
    metrics_parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="Bind address for /metrics HTTP server.",
    )
    metrics_parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="TCP port for /metrics HTTP server (defaults to METRICS_PORT).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "quarantine" and args.quarantine_action == "inspect":
        summary = inspect_quarantine(
            source=args.source,
            date_filter=args.date,
            limit=args.limit,
        )
        if args.as_json:
            print(json.dumps(summary, indent=2, default=str))
        else:
            print(_format_quarantine_report(summary))
        return 0

    if args.command == "demo":
        from aviation_ops.orchestration.flows import aviation_ops_pipeline

        aviation_ops_pipeline(replay_dir=args.replay_dir)
        return 0

    if args.command == "metrics-server":
        from aviation_ops.observability import run_metrics_server_forever

        port = args.port if args.port is not None else get_settings().metrics_port
        run_metrics_server_forever(host=args.host, port=port)
        return 0

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
