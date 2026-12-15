"""CAISO actual demand and day-ahead LMP ingestion clients."""

from __future__ import annotations

import csv
import hashlib
import io
import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import urlencode
from zipfile import BadZipFile, ZipFile

from gridstream.caiso import (
    IngestionError,
    _column,
    _parse_timestamp,
    fetch_archive,
    parse_archive,
    request_window,
)
from gridstream.db import connect

BASE_URL = "https://oasis.caiso.com/oasisapi/SingleZip"
DEFAULT_HUB_NODE = "TH_SP15_GEN-APND"


@dataclass(frozen=True)
class PriceRecord:
    interval_start: datetime
    interval_end: datetime
    node: str
    price_type: str
    price_per_mwh: float


def build_lmp_url(start: datetime, end: datetime, node: str = DEFAULT_HUB_NODE) -> str:
    """Build documented OASIS PRC_LMP DAM request for one explicitly selected node."""
    params = {
        "queryname": "PRC_LMP", "market_run_id": "DAM", "resultformat": "6",
        "startdatetime": start.strftime("%Y%m%dT%H:%M-0000"),
        "enddatetime": end.strftime("%Y%m%dT%H:%M-0000"), "version": "12", "node": node,
    }
    return f"{BASE_URL}?{urlencode(params)}"


def parse_price_archive(payload: bytes, requested_node: str = DEFAULT_HUB_NODE) -> list[PriceRecord]:
    """Parse PRC_LMP CSV output; negative prices are valid CAISO market outcomes."""
    try:
        with ZipFile(io.BytesIO(payload)) as archive:
            csv_names = [name for name in archive.namelist() if name.lower().endswith(".csv")]
            if not csv_names:
                raise IngestionError("CAISO LMP ZIP archive contains no CSV member")
            content = archive.read(csv_names[0]).decode("utf-8-sig")
    except BadZipFile as exc:
        raise IngestionError("CAISO LMP response is not a valid ZIP archive") from exc
    reader = csv.DictReader(io.StringIO(content))
    if not reader.fieldnames:
        raise IngestionError("CAISO LMP CSV has no header")
    start_col = _column(reader.fieldnames, ("INTERVALSTARTTIME_GMT", "INTERVAL_START_GMT", "INTERVALSTARTTIME"))
    end_col = _column(reader.fieldnames, ("INTERVALENDTIME_GMT", "INTERVAL_END_GMT", "INTERVALENDTIME"))
    value_col = _column(reader.fieldnames, ("LMP_PRC", "MW", "VALUE", "PRICE"))
    node_col = _column(reader.fieldnames, ("NODE", "PNODE_ID", "NODE_ID"))
    normalized = {name.strip().upper(): name for name in reader.fieldnames if name}
    type_col = next((normalized[key] for key in ("LMP_TYPE", "XML_DATA_ITEM") if key in normalized), None)
    records: list[PriceRecord] = []
    for line, row in enumerate(reader, 2):
        try:
            start, end = _parse_timestamp(row[start_col]), _parse_timestamp(row[end_col])
            value = float(row[value_col])
            node = (row[node_col] or requested_node).strip()
            price_type = ((row.get(type_col) if type_col else None) or "LMP").strip()
        except (ValueError, TypeError, KeyError) as exc:
            raise IngestionError(f"Invalid CAISO LMP row at CSV line {line}") from exc
        if end <= start or not math.isfinite(value) or not node:
            raise IngestionError(f"Invalid interval, price, or node at LMP CSV line {line}")
        records.append(PriceRecord(start, end, node, price_type, value))
    if not records:
        raise IngestionError("CAISO LMP CSV contains no price records")
    return records


def ingest_actual_demand(
    trade_date: date,
    database_path: Path | str = "data/gridstream.duckdb",
    raw_dir: Path | str = "data/raw",
    fetcher: Callable[[str], bytes] = fetch_archive,
) -> int:
    """Fetch SLD_FCST with CAISO's documented ACTUAL market/process selection."""
    start, end = request_window(trade_date)
    url = f"{BASE_URL}?{urlencode({'queryname':'SLD_FCST','market_run_id':'ACTUAL','resultformat':'6','startdatetime':start.strftime('%Y%m%dT%H:%M-0000'),'enddatetime':end.strftime('%Y%m%dT%H:%M-0000'),'version':'1'})}"
    payload = fetcher(url)
    records = parse_archive(payload, "ACTUAL")
    fetched_at = datetime.now(UTC)
    path = Path(raw_dir) / "caiso" / f"sld_actual_{trade_date.isoformat()}.zip"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    con = connect(database_path)
    try:
        con.execute("BEGIN TRANSACTION")
        con.execute("""INSERT OR REPLACE INTO raw.caiso_responses VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    [f"SLD_FCST:ACTUAL:{trade_date}", "CAISO OASIS SLD_FCST ACTUAL", start, end,
                     fetched_at, str(path), hashlib.sha256(payload).hexdigest(), payload])
        con.executemany("""INSERT OR REPLACE INTO analytics.actual_demand VALUES (?, ?, ?, ?, ?, ?)""",
                        [(r.interval_start, r.interval_end, r.area, r.demand_mw,
                          "CAISO OASIS SLD_FCST ACTUAL", fetched_at) for r in records])
        con.execute("""INSERT OR REPLACE INTO ops.ingestion_metadata
            VALUES ('actual_demand', ?, 'success', ?, ?, NULL)""", [trade_date, len(records), fetched_at])
        con.execute("DELETE FROM ops.failed_ingestions WHERE dataset='actual_demand' AND trade_date=?", [trade_date])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()
    return len(records)


def ingest_lmp(
    trade_date: date,
    database_path: Path | str = "data/gridstream.duckdb",
    raw_dir: Path | str = "data/raw",
    node: str = DEFAULT_HUB_NODE,
    fetcher: Callable[[str], bytes] = fetch_archive,
) -> int:
    """Fetch one day of DAM hourly prices for a configured node or hub."""
    start, end = request_window(trade_date)
    payload = fetcher(build_lmp_url(start, end, node))
    records = parse_price_archive(payload, node)
    fetched_at = datetime.now(UTC)
    path = Path(raw_dir) / "caiso" / f"prc_lmp_DAM_{node}_{trade_date.isoformat()}.zip"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    con = connect(database_path)
    try:
        con.execute("BEGIN TRANSACTION")
        con.execute("""INSERT OR REPLACE INTO raw.caiso_responses VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    [f"PRC_LMP:DAM:{node}:{trade_date}", "CAISO OASIS PRC_LMP DAM", start, end,
                     fetched_at, str(path), hashlib.sha256(payload).hexdigest(), payload])
        con.executemany("""INSERT OR REPLACE INTO analytics.wholesale_prices VALUES (?, ?, 'DAM', ?, ?, ?, ?, ?)""",
                        [(r.interval_start, r.interval_end, r.node, r.price_type, r.price_per_mwh,
                          "CAISO OASIS PRC_LMP DAM", fetched_at) for r in records])
        con.execute("""INSERT OR REPLACE INTO ops.ingestion_metadata
            VALUES ('wholesale_prices', ?, 'success', ?, ?, NULL)""", [trade_date, len(records), fetched_at])
        con.execute("DELETE FROM ops.failed_ingestions WHERE dataset='wholesale_prices' AND trade_date=?", [trade_date])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()
    return len(records)
