"""Validate the versioned Flink feature output, without computing features."""

import json
import math
from datetime import datetime


def decode_feature(payload):
    try:
        data = json.loads(payload)
        point = datetime.fromisoformat(data["prediction_timestamp"])
        if (
            type(data["schema_version"]) is not int
            or data["schema_version"] != 1
            or point.tzinfo is None
        ):
            raise ValueError("invalid feature version/time")
        if any(
            not isinstance(data[k], str) or not data[k]
            for k in ("simulation_id", "institution_id", "feature_id")
        ):
            raise ValueError("missing feature identity")
        expected = f"{data['simulation_id']}:{data['institution_id']}:{int(point.timestamp() * 1000)}"
        if data["feature_id"] != expected or data["provenance"] != "synthetic":
            raise ValueError("invalid feature identity/provenance")
        if (
            type(data["available_liquidity"]) is not int
            or data["available_liquidity"] < 0
        ):
            raise ValueError("integer liquidity required")
        if data["utilization"] is not None and not math.isfinite(data["utilization"]):
            raise ValueError("invalid utilization")
        if data["window_convention"] != "(t-window,t]":
            raise ValueError("incorrect rolling window boundary")
        if set(data["windows"]) != {"60", "300", "900", "3600"}:
            raise ValueError("four rolling windows required")
        for row in data["windows"].values():
            for key in (
                "incoming",
                "outgoing",
                "net_cash_flow",
                "rolling_net_outflow",
                "transaction_count",
            ):
                if type(row[key]) is not int:
                    raise ValueError("integer financial features required")
            if (
                min(row["incoming"], row["outgoing"], row["transaction_count"]) < 0
                or row["net_cash_flow"] != row["incoming"] - row["outgoing"]
                or row["rolling_net_outflow"] != -row["net_cash_flow"]
            ):
                raise ValueError("inconsistent financial features")
            if (
                not 0 <= row["rejected_ratio"] <= 1
                or not math.isfinite(row["volatility"])
                or row["volatility"] < 0
            ):
                raise ValueError("invalid financial ratios")
        return data
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("invalid feature record") from exc
