import sqlite3

import pytest

from liquiditygraph.analytics import query


@pytest.fixture
def database():
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE silver(event_id TEXT,timestamp TEXT,sender TEXT,receiver TEXT,amount INTEGER,outcome TEXT)"
    )
    rows = [
        ("a", "2026-01-01T00:00:00+00:00", "a", "b", 30, "settled"),
        ("a", "2026-01-01T00:00:00+00:00", "a", "b", 30, "settled"),
        ("b", "2026-01-01T00:01:00+00:00", "b", "a", 10, "settled"),
        (
            "c",
            "2026-01-01T00:01:00+00:00",
            "a",
            "b",
            200,
            "rejected_insufficient_liquidity",
        ),
        ("d", "2026-01-01T00:01:01+00:00", "a", "b", 99, "settled"),
    ]
    db.executemany("INSERT INTO silver VALUES(?,?,?,?,?,?)", rows)
    yield db
    db.close()


def test_flow_contract(database):
    sql, params = query(
        "flows",
        "silver",
        "2026-01-01T00:00:00+00:00",
        "2026-01-01T00:01:00+00:00",
        dialect="sqlite",
    )
    rows = database.execute(sql, params).fetchall()
    assert rows == [("a", 10, 0, 10, 2, 1), ("b", 0, 10, -10, 2, 1)]
    assert sum(row[3] for row in rows) == 0


def test_counterparties_and_empty(database):
    sql, params = query(
        "counterparties",
        "silver",
        "2025-12-31T00:00:00+00:00",
        "2026-01-01T00:01:00+00:00",
        dialect="sqlite",
    )
    assert database.execute(sql, params).fetchall() == [("a", "b", 30), ("b", "a", 10)]
    sql, params = query(
        "flows",
        "silver",
        "2027-01-01T00:00:00+00:00",
        "2027-01-02T00:00:00+00:00",
        dialect="sqlite",
    )
    assert database.execute(sql, params).fetchall() == []
    with pytest.raises(ValueError):
        query("flows", "silver; DROP TABLE silver", "x", "y")
    with pytest.raises(ValueError):
        query("other", "silver", "x", "y")


def test_concentration_and_pressure(database):
    start = "2025-12-31T00:00:00+00:00"
    end = "2026-01-01T00:01:00+00:00"
    sql, args = query("concentration", "silver", start, end, dialect="sqlite")
    assert database.execute(sql, args).fetchall() == [
        ("a", 30, 30, 1.0, 1.0),
        ("b", 10, 10, 1.0, 1.0),
    ]
    sql, args = query("stress", "silver", start, end, dialect="sqlite")
    result = database.execute(sql, args).fetchall()
    assert result[0][:4] == ("a", 20, 1, 3)
    assert result[0][4] == pytest.approx(1 / 3)
    sql, args = query("flows", "catalog.schema.silver", start, end)
    assert "from_iso8601_timestamp(?)" in sql and args == (start, end)
    with pytest.raises(ValueError):
        query("flows", "silver", end, start)


def test_large_integer_precision(database):
    database.execute("DELETE FROM silver")
    cents = 2**53 + 1
    database.execute(
        "INSERT INTO silver VALUES(?,?,?,?,?,?)",
        ("big", "2026-01-01T00:00:00+00:00", "a", "b", cents, "settled"),
    )
    sql, args = query(
        "flows",
        "silver",
        "2025-12-31T00:00:00+00:00",
        "2026-01-02T00:00:00+00:00",
        dialect="sqlite",
    )
    result = database.execute(sql, args).fetchall()
    assert result[0][2] == cents and result[1][1] == cents


def test_python_reference_parity(database):
    from datetime import UTC, datetime, timedelta

    from liquiditygraph.features import features
    from liquiditygraph.finance import Transaction

    start = datetime(2026, 1, 1, tzinfo=UTC)
    point = start + timedelta(seconds=60)
    events = [
        Transaction("a", 1, start, "a", "b", 30, "USD", "payment", "settled", "normal"),
        Transaction("b", 1, point, "b", "a", 10, "USD", "payment", "settled", "normal"),
        Transaction(
            "c",
            1,
            point,
            "a",
            "b",
            200,
            "USD",
            "payment",
            "rejected_insufficient_liquidity",
            "normal",
        ),
    ]
    reference = features(events, {"a": 100, "b": 100}, point)
    sql, params = query(
        "flows", "silver", start.isoformat(), point.isoformat(), dialect="sqlite"
    )
    actual = database.execute(sql, params).fetchall()
    for row, expected in zip(actual, reference, strict=True):
        assert row[0] == expected["institution_id"]
        assert (
            row[1] == expected["60"]["incoming"]
            and row[2] == expected["60"]["outgoing"]
        )
        assert row[3] == expected["60"]["net_cash_flow"]
