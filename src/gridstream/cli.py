"""Command-line entry point."""

import argparse
from datetime import date, timedelta
import logging

from gridstream.caiso import ingest_trade_date
from gridstream.settings import Settings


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
    args = parser.parse_args()
    count = ingest_trade_date(args.date, settings.database_path, settings.raw_dir, args.market_run)
    print(f"Ingested {count} demand forecast intervals for {args.date}")


if __name__ == "__main__":
    main()

