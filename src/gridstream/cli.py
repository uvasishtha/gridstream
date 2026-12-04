"""Command-line entry point."""

import argparse
from datetime import date, timedelta
import logging

from gridstream.caiso import ingest_trade_date
from gridstream.settings import Settings
from gridstream.pipeline import run_backfill, run_incremental


def main() -> None:
    settings = Settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser(description="Ingest CAISO day-ahead demand forecasts")
    parser.add_argument("--date", type=date.fromisoformat, default=date.today() - timedelta(days=2),
                        help="California trade date, YYYY-MM-DD (default: two days ago)")
    parser.add_argument("--market-run", default="DAM", choices=("DAM", "2DA", "7DA"))
    commands = parser.add_subparsers(dest="command")
    backfill = commands.add_parser("backfill", help="Ingest an inclusive historical date range")
    backfill.add_argument("--start", type=date.fromisoformat, required=True)
    backfill.add_argument("--end", type=date.fromisoformat, required=True)
    backfill.add_argument("--interval", type=float, default=1.0, help="Seconds between trade-date requests")
    backfill.add_argument("--retry-failed", action="store_true")
    backfill.add_argument("--force", action="store_true", help="Re-fetch dates already marked complete")
    incremental = commands.add_parser("incremental", help="Fill missing dates in a trailing window")
    incremental.add_argument("--end", type=date.fromisoformat, default=date.today() - timedelta(days=2))
    incremental.add_argument("--lookback-days", type=int, default=3)
    incremental.add_argument("--interval", type=float, default=1.0)
    args = parser.parse_args()
    if args.command == "backfill":
        summary = run_backfill(args.start, args.end, settings.database_path, settings.raw_dir,
                               request_interval_seconds=args.interval, retry_failed_only=args.retry_failed,
                               force=args.force, market_run_id=args.market_run)
        print(summary)
        return
    if args.command == "incremental":
        summary = run_incremental(args.end, args.lookback_days, settings.database_path, settings.raw_dir,
                                  request_interval_seconds=args.interval, market_run_id=args.market_run)
        print(summary)
        return
    count = ingest_trade_date(args.date, settings.database_path, settings.raw_dir, args.market_run)
    print(f"Ingested {count} demand forecast intervals for {args.date}")


if __name__ == "__main__":
    main()

