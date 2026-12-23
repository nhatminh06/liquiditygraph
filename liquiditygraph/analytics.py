"""Parameterized Gold query contracts; no Trino runtime qualification implied."""

import re
from datetime import datetime


def query(kind, table, start, prediction_time, dialect="trino"):
    """Query (start,prediction_time]; input is validated reconciled Silver data.

    Returns SQL and positional parameters for a DBAPI-compatible cursor.
    Exact duplicates collapse; conflicting event IDs must be rejected upstream.
    Counterparty volumes are observed synthetic payments, not real credit exposures.
    """
    if not re.fullmatch(r"[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*){0,2}", table):
        raise ValueError("controlled table identifier required")
    if kind not in {"flows", "counterparties", "concentration", "stress"}:
        raise ValueError("unknown Gold query")
    begin = datetime.fromisoformat(start)
    end = datetime.fromisoformat(prediction_time)
    if begin.tzinfo is None or end.tzinfo is None or begin >= end:
        raise ValueError("ordered aware timestamps required")
    # Bind all data values. Table names are controlled identifiers, never values.
    if dialect not in {"trino", "sqlite"}:
        raise ValueError("unsupported verification dialect")
    parameter = (
        "CAST(from_iso8601_timestamp(?) AT TIME ZONE 'UTC' AS TIMESTAMP(6))"
        if dialect == "trino"
        else "?"
    )
    source = f"""WITH events AS (
      SELECT DISTINCT event_id,timestamp,sender,receiver,amount,outcome FROM {table}
      WHERE timestamp > {parameter} AND timestamp <= {parameter}),
      legs AS (
        SELECT sender AS institution_id, receiver AS counterparty,
          CAST(0 AS BIGINT) AS incoming,
          CASE WHEN outcome='settled' THEN amount ELSE 0 END AS outgoing,
          CASE WHEN outcome='rejected_insufficient_liquidity' THEN 1 ELSE 0 END AS rejected
        FROM events
        UNION ALL
        SELECT receiver,sender,CASE WHEN outcome='settled' THEN amount ELSE 0 END,
          CAST(0 AS BIGINT),CASE WHEN outcome='rejected_insufficient_liquidity' THEN 1 ELSE 0 END
        FROM events)
    """
    if kind == "flows":
        body = """SELECT institution_id,SUM(incoming) AS incoming,SUM(outgoing) AS outgoing,
          SUM(incoming)-SUM(outgoing) AS net_flow,COUNT(*) AS transaction_count,SUM(rejected) AS rejected_count
          FROM legs GROUP BY institution_id ORDER BY institution_id"""
    elif kind == "counterparties":
        body = """SELECT sender,receiver,SUM(amount) AS settled_cents FROM events WHERE outcome='settled'
          GROUP BY sender,receiver ORDER BY sender,receiver"""
    elif kind == "concentration":
        body = """SELECT institution_id,MAX(payment_cents) AS largest_counterparty_cents,SUM(payment_cents) AS total_outgoing_cents,
          CASE WHEN SUM(payment_cents)=0 THEN NULL ELSE 1.0*MAX(payment_cents)/SUM(payment_cents) END AS largest_share,
          CASE WHEN SUM(payment_cents)=0 THEN NULL ELSE SUM(1.0*payment_cents*payment_cents)/(1.0*SUM(payment_cents)*SUM(payment_cents)) END AS hhi
          FROM (SELECT institution_id,counterparty,SUM(outgoing) AS payment_cents FROM legs GROUP BY institution_id,counterparty) c
          GROUP BY institution_id ORDER BY institution_id"""
    else:
        # This is a flow-pressure indicator, not the future stress prediction label.
        body = """SELECT institution_id,SUM(outgoing)-SUM(incoming) AS net_outflow_cents,
          SUM(rejected) AS rejected_count,COUNT(*) AS attempts,
          1.0*SUM(rejected)/COUNT(*) AS rejected_ratio
          FROM legs GROUP BY institution_id ORDER BY institution_id"""
    return source + body, (begin.isoformat(), end.isoformat())
