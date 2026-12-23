"""Reference trailing features; caller provides ordered settled history."""

from math import sqrt


def features(events, initial, prediction_time):
    """Use (prediction_time-window, prediction_time], including all equal-time events."""
    from collections import deque
    from datetime import timedelta

    history = deque()
    balances = dict(initial)
    cutoff = prediction_time - timedelta(seconds=3600)
    for event in events:
        if event.timestamp > prediction_time:
            break
        if event.outcome == "settled":
            balances[event.sender] -= event.amount
            balances[event.receiver] += event.amount
        history.append(event)
        while history and history[0].timestamp <= cutoff:
            history.popleft()
    rows = []
    for institution, opening in initial.items():
        balance = balances[institution]
        row = {
            "institution_id": institution,
            "prediction_timestamp": prediction_time.isoformat(),
            "available_liquidity": balance,
            "utilization": (opening - balance) / opening if opening else None,
        }
        for seconds in (60, 300, 900, 3600):
            window = [
                e
                for e in history
                if 0 <= (prediction_time - e.timestamp).total_seconds() < seconds
                and institution in (e.sender, e.receiver)
            ]
            incoming = sum(
                e.amount
                for e in window
                if e.receiver == institution and e.outcome == "settled"
            )
            outgoing = sum(
                e.amount
                for e in window
                if e.sender == institution and e.outcome == "settled"
            )
            flows = [
                e.amount * (1 if e.sender == institution else -1)
                for e in window
                if e.outcome == "settled"
            ]
            mean = sum(flows) / len(flows) if flows else 0
            row[str(seconds)] = {
                "incoming": incoming,
                "outgoing": outgoing,
                "net_cash_flow": incoming - outgoing,
                "rolling_net_outflow": outgoing - incoming,
                "transaction_count": len(window),
                "rejected_ratio": sum(e.outcome != "settled" for e in window)
                / len(window)
                if window
                else 0,
                "volatility": sqrt(sum((v - mean) ** 2 for v in flows) / len(flows))
                if flows
                else 0,
            }
        rows.append(row)
    return rows


def training_rows(
    events, initial, prediction_times, horizon_seconds=900, threshold=0.2
):
    """Labels use future post-settlement balances in (t,t+h]; omit censored rows."""
    from datetime import timedelta

    if horizon_seconds <= 0 or not 0 < threshold < 1:
        raise ValueError("invalid label parameters")
    events = list(events)
    for point in sorted(prediction_times):
        end = point + timedelta(seconds=horizon_seconds)
        if not events or end > events[-1].timestamp:
            continue
        for row in features(events, initial, point):
            institution = row["institution_id"]
            balance = row["available_liquidity"]
            stressed = balance < threshold * initial[institution]
            for event in events:
                if point < event.timestamp <= end and event.outcome == "settled":
                    balance += event.amount * (
                        (event.receiver == institution) - (event.sender == institution)
                    )
                    stressed |= balance < threshold * initial[institution]
            yield {
                **row,
                "label": int(stressed),
                "scenario": events[0].scenario,
                "provenance": "synthetic",
            }
