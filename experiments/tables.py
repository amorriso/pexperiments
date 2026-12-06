"""Explicit CSV and Parquet helpers, backed by the optional pandas extra."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any


def _pandas():
    try:
        import pandas as pd
    except ImportError as exc:
        raise RuntimeError("Install experiment-archive[tables] for CSV/Parquet table helpers") from exc
    return pd


def read_table(path: str | os.PathLike[str], **kwargs: Any):
    """Read a .csv or .parquet file into a pandas DataFrame."""
    source = Path(path)
    suffix = source.suffix.lower()
    pd = _pandas()
    if suffix == ".csv":
        return pd.read_csv(source, **kwargs)
    if suffix in {".parquet", ".pq"}:
        return pd.read_parquet(source, **kwargs)
    raise ValueError(f"Expected a .csv or .parquet file, got {source.name!r}")


def write_table(frame: Any, path: str | os.PathLike[str], **kwargs: Any) -> Path:
    """Write a DataFrame as CSV or Parquet, selected by the destination suffix."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    suffix = destination.suffix.lower()
    if suffix == ".csv":
        frame.to_csv(destination, index=False, **kwargs)
    elif suffix in {".parquet", ".pq"}:
        frame.to_parquet(destination, index=False, **kwargs)
    else:
        raise ValueError(f"Expected a .csv or .parquet file, got {destination.name!r}")
    return destination
