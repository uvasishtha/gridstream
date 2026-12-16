"""Runtime configuration loaded from environment variables."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    database_path: Path = Path(os.getenv("GRIDSTREAM_DATABASE", "data/gridstream.duckdb"))
    raw_dir: Path = Path(os.getenv("GRIDSTREAM_RAW_DIR", "data/raw"))
    log_level: str = os.getenv("GRIDSTREAM_LOG_LEVEL", "INFO")

