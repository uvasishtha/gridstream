"""Runtime configuration loaded from environment variables."""

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    database_path: Path = field(
        default_factory=lambda: Path(os.getenv("GRIDSTREAM_DATABASE", "data/gridstream.duckdb"))
    )
    raw_dir: Path = field(default_factory=lambda: Path(os.getenv("GRIDSTREAM_RAW_DIR", "data/raw")))
    log_level: str = field(default_factory=lambda: os.getenv("GRIDSTREAM_LOG_LEVEL", "INFO"))

