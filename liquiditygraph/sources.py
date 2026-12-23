"""Normalize FRED CSV snapshots without inventing publication availability."""

import csv
import hashlib
import io
from datetime import date
from decimal import Decimal


def parse_fred_csv(
    text, series, retrieved_at, units, currency=None, provenance="parser_fixture"
):
    """Unknown publication dates prohibit historical availability claims."""
    checksum = hashlib.sha256(text.encode()).hexdigest()
    for record in csv.DictReader(io.StringIO(text)):
        observation = date.fromisoformat(record["observation_date"])
        value = record[series]
        yield {
            "source_id": f"FRED:{series}",
            "observation_date": observation.isoformat(),
            "available_at": None,
            "retrieved_at": retrieved_at.isoformat(),
            "units": units,
            "currency": currency,
            "source_url": f"https://fred.stlouisfed.org/series/{series}",
            "snapshot_sha256": checksum,
            "value": None if value in {"", "."} else str(Decimal(value)),
            "provenance": provenance,
        }


def join_context(row, observations, source_id):
    """Select the newest observation/vintage available by prediction time."""
    from datetime import datetime

    if not source_id.startswith("FRED:"):
        raise ValueError("institution observations require an explicit mapping")
    point = datetime.fromisoformat(row["prediction_timestamp"])
    eligible = [
        item
        for item in observations
        if item["source_id"] == source_id
        and item["available_at"] is not None
        and datetime.fromisoformat(item["available_at"]) <= point
        and date.fromisoformat(item["observation_date"]) <= point.date()
    ]
    latest = (
        max(eligible, key=lambda item: (item["observation_date"], item["available_at"]))
        if eligible
        else None
    )
    return {
        **row,
        "context": latest["value"] if latest else None,
        "context_provenance": latest,
    }
