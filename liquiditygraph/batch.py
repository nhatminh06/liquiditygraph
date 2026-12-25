"""Bronze contracts, independent parity oracle and deferred Spark/Delta adapter."""

import json
from datetime import datetime
from decimal import Decimal
from math import sqrt
from pathlib import Path

from .finance import Transaction
from .generator import validate_dataset

TRANSACTION_DDL = "event_id STRING, schema_version BIGINT, timestamp TIMESTAMP, sender STRING, receiver STRING, amount BIGINT, currency STRING, category STRING, outcome STRING, scenario STRING"


def reconcile(events, initial):
    """Deterministically collapse exact duplicates; reject conflicting identifiers."""
    unique = {}
    for event in events:
        if event.event_id in unique and unique[event.event_id] != event:
            raise ValueError("conflicting event identifier")
        unique[event.event_id] = event
    ordered = sorted(unique.values(), key=lambda e: (e.timestamp, e.event_id))
    balances = dict(initial)
    total = sum(initial.values())
    if not balances or any(type(v) is not int or v < 0 for v in balances.values()):
        raise ValueError("invalid initial balances")
    for e in ordered:
        if (
            e.sender not in balances
            or e.receiver not in balances
            or type(e.amount) is not int
        ):
            raise ValueError("invalid settlement input")
        outcome = (
            "settled"
            if balances[e.sender] >= e.amount
            else "rejected_insufficient_liquidity"
        )
        if e.outcome != outcome:
            raise ValueError("financial reconciliation failed")
        if outcome == "settled":
            balances[e.sender] -= e.amount
            balances[e.receiver] += e.amount
        if min(balances.values()) < 0 or sum(balances.values()) != total:
            raise ValueError("liquidity invariant failed")
    return ordered, balances


def feature_oracle(events, initial, point):
    """Small independent hand-fixture oracle; not a scalable processing engine."""
    history = [e for e in events if e.timestamp <= point]
    result = []
    for bank, opening in initial.items():
        balance = opening + sum(
            e.amount * ((e.receiver == bank) - (e.sender == bank))
            for e in history
            if e.outcome == "settled"
        )
        row = {
            "institution_id": bank,
            "prediction_timestamp": point.isoformat(),
            "available_liquidity": balance,
            "utilization": (opening - balance) / opening if opening else None,
        }
        for seconds in (60, 300, 900, 3600):
            selected = [
                e
                for e in history
                if bank in (e.sender, e.receiver)
                and (point - e.timestamp).total_seconds() < seconds
            ]
            incoming = sum(
                e.amount
                for e in selected
                if e.receiver == bank and e.outcome == "settled"
            )
            outgoing = sum(
                e.amount
                for e in selected
                if e.sender == bank and e.outcome == "settled"
            )
            flows = [
                Decimal(e.amount) * (1 if e.sender == bank else -1)
                for e in selected
                if e.outcome == "settled"
            ]
            mean = sum(flows) / len(flows) if flows else Decimal(0)
            row[str(seconds)] = {
                "incoming": incoming,
                "outgoing": outgoing,
                "net_cash_flow": incoming - outgoing,
                "rolling_net_outflow": outgoing - incoming,
                "transaction_count": len(selected),
                "rejected_ratio": sum(e.outcome != "settled" for e in selected)
                / len(selected)
                if selected
                else 0,
                "volatility": sqrt(
                    float(sum((v - mean) ** 2 for v in flows) / len(flows))
                )
                if flows
                else 0,
            }
        result.append(row)
    return result


def feature_sql(seconds):
    """Spark SQL against events and prediction_points(institution_id,prediction_time)."""
    if seconds not in (60, 300, 900, 3600):
        raise ValueError("unsupported window")
    return f"""SELECT p.institution_id, p.prediction_time,
      COALESCE(SUM(CASE WHEN e.outcome='settled' AND e.receiver=p.institution_id THEN e.amount ELSE 0 END),0) AS incoming,
      COALESCE(SUM(CASE WHEN e.outcome='settled' AND e.sender=p.institution_id THEN e.amount ELSE 0 END),0) AS outgoing,
      COUNT(e.event_id) AS transaction_count,
      CASE WHEN COUNT(e.event_id)=0 THEN 0.0 ELSE SUM(CASE WHEN e.outcome='rejected_insufficient_liquidity' THEN 1 ELSE 0 END)/COUNT(e.event_id) END AS rejected_ratio,
      COALESCE(STDDEV_POP(CASE WHEN e.outcome='settled' THEN CASE WHEN e.sender=p.institution_id THEN e.amount ELSE -e.amount END END),0.0) AS volatility
    FROM prediction_points p LEFT JOIN events e ON
      (e.sender=p.institution_id OR e.receiver=p.institution_id)
      AND e.timestamp > p.prediction_time - INTERVAL {seconds} SECONDS
      AND e.timestamp <= p.prediction_time
    GROUP BY p.institution_id,p.prediction_time"""


def ingest(spark, source, table):
    """One immutable dataset per Delta table; exact replay is a no-op.

    Runtime execution requires separate Spark/Delta security qualification.
    """
    source = Path(source)
    identity = validate_dataset(source)
    manifest = json.loads(Path(str(source) + ".manifest.json").read_text())
    initial = {
        f"institution-{i:03d}": manifest["config"]["initial_liquidity"]
        for i in range(manifest["config"]["institutions"])
    }
    events = []
    with source.open() as stream:
        for line in stream:
            data = json.loads(line)
            data["timestamp"] = datetime.fromisoformat(data["timestamp"])
            events.append(Transaction(**data))
    _, balances = reconcile(events, initial)
    if balances != manifest["final_balances"]:
        raise ValueError("reported final balance mismatch")
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if DeltaTable.isDeltaTable(spark, str(table)):
        existing = (
            spark.read.format("delta")
            .load(str(table))
            .select("dataset_sha256")
            .distinct()
            .collect()
        )
        if len(existing) != 1 or existing[0][0] != identity["sha256"]:
            raise ValueError("immutable table conflict")
        return spark.read.format("delta").load(str(table))
    frame = (
        spark.read.schema(TRANSACTION_DDL).option("mode", "FAILFAST").json(str(source))
    )
    frame = frame.dropDuplicates(["event_id"]).withColumn(
        "dataset_sha256", F.lit(identity["sha256"])
    )
    frame.write.format("delta").mode("errorifexists").save(str(table))
    return spark.read.format("delta").load(str(table))


def spark_features(spark, events, prediction_points, initial_balances):
    """Flat Spark feature rows; initial_balances has institution_id, initial_liquidity.

    Query results are unqualified until actual runtime parity is executed.
    """
    events.createOrReplaceTempView("events")
    prediction_points.createOrReplaceTempView("prediction_points")
    initial_balances.createOrReplaceTempView("initial_balances")
    result = spark.sql("""SELECT p.institution_id,p.prediction_time,
      i.initial_liquidity,
      i.initial_liquidity + COALESCE(SUM(CASE WHEN e.outcome='settled' THEN
      CASE WHEN e.receiver=p.institution_id THEN e.amount ELSE -e.amount END ELSE 0 END),0) AS available_liquidity
      FROM prediction_points p JOIN initial_balances i ON p.institution_id=i.institution_id
      LEFT JOIN events e ON (e.sender=p.institution_id OR e.receiver=p.institution_id)
      AND e.timestamp<=p.prediction_time
      GROUP BY p.institution_id,p.prediction_time,i.initial_liquidity""")
    from pyspark.sql import functions as F

    result = result.withColumn(
        "utilization",
        F.when(
            F.col("initial_liquidity") != 0,
            (F.col("initial_liquidity") - F.col("available_liquidity"))
            / F.col("initial_liquidity"),
        ),
    )
    for seconds in (60, 300, 900, 3600):
        window = spark.sql(feature_sql(seconds))
        window = window.withColumn(
            "net_cash_flow", F.col("incoming") - F.col("outgoing")
        ).withColumn("rolling_net_outflow", F.col("outgoing") - F.col("incoming"))
        for column in (
            "incoming",
            "outgoing",
            "net_cash_flow",
            "rolling_net_outflow",
            "transaction_count",
            "rejected_ratio",
            "volatility",
        ):
            window = window.withColumnRenamed(column, f"{seconds}_{column}")
        result = result.join(window, ["institution_id", "prediction_time"], "left")
    return result
