import httpx
import pytest

from liquiditygraph import dashboard


@pytest.mark.parametrize(
    "status,message",
    [
        (404, "No feature"),
        (409, "stale"),
        (503, "unavailable"),
        (401, "authentication"),
    ],
)
def test_prediction_error_states(monkeypatch, status, message):
    transport = httpx.MockTransport(lambda request: httpx.Response(status, json={}))
    original = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **kwargs: original(transport=transport, **kwargs)
    )
    with pytest.raises(dashboard.ServiceError, match=message):
        dashboard.api(
            "/v1/predict/institution",
            {"schema_version": 1, "institution_id": "institution-000"},
        )


def test_prediction_response_is_preserved(monkeypatch):
    payload = {
        "probability": 0.125,
        "threshold": 0.2,
        "version": "1",
        "request_id": "request",
    }
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
    original = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **kwargs: original(transport=transport, **kwargs)
    )
    assert dashboard.api("/v1/predict", {}) == payload


def test_all_sections_work_with_optional_services_unavailable(monkeypatch):
    from streamlit.testing.v1 import AppTest

    def unavailable(*args, **kwargs):
        raise dashboard.ServiceError("Service unavailable")

    monkeypatch.setattr(dashboard, "api", unavailable)
    monkeypatch.setattr(dashboard, "analytics", unavailable)
    app = AppTest.from_string("from liquiditygraph.dashboard import main; main()").run()
    assert not app.exception
    app.button[0].click().run()
    assert not app.exception
    for section in ["Institution Risk", "Transaction Flows", "Platform Health"]:
        app.radio[0].set_value(section).run()
        if section != "Platform Health":
            app.button[0].click().run()
        assert not app.exception


def test_connected_sections_render_predictions_and_analytics(monkeypatch):
    from streamlit.testing.v1 import AppTest

    prediction = {
        "probability": 0.3,
        "threshold": 0.2,
        "predicted_stress": True,
        "feature_age_seconds": 2,
        "model": "liquiditygraph-logistic",
        "version": "1",
        "request_id": "verified",
    }
    monkeypatch.setattr(dashboard, "api", lambda *args: prediction)
    monkeypatch.setattr(
        dashboard,
        "analytics",
        lambda *args: [
            {"institution_id": "institution-000", "incoming": 100, "outgoing": 200}
        ],
    )
    app = AppTest.from_string("from liquiditygraph.dashboard import main; main()").run()
    app.button[1].click().run()
    assert not app.exception
    app.radio[0].set_value("Institution Risk").run()
    app.button[0].click().run()
    assert not app.exception
    assert app.metric[0].value == "30.00%"
    app.radio[0].set_value("Transaction Flows").run()
    app.button[0].click().run()
    assert not app.exception


def test_cloud_chart_requires_digest_and_preserves_resource_bounds():
    import subprocess

    import yaml

    base = ["helm", "template", "dashboard", "charts/liquiditygraph-dashboard"]
    refused = subprocess.run(
        base + ["--set", "image.digest="], capture_output=True, text=True, check=False
    )
    assert refused.returncode != 0
    rendered = subprocess.run(
        base + ["--set", "image.digest=sha256:" + "a" * 64],
        capture_output=True,
        text=True,
        check=True,
    )
    documents = list(yaml.safe_load_all(rendered.stdout))
    deployment = next(x for x in documents if x["kind"] == "Deployment")
    pod = deployment["spec"]["template"]["spec"]
    assert deployment["spec"]["strategy"]["type"] == "Recreate"
    assert pod["automountServiceAccountToken"] is False
    container = pod["containers"][0]
    assert container["resources"] == {
        "requests": {"cpu": "100m", "memory": "256Mi"},
        "limits": {"cpu": "500m", "memory": "512Mi"},
    }
    assert container["securityContext"]["readOnlyRootFilesystem"] is True
    assert not any(x["kind"] in ("PersistentVolumeClaim", "Ingress") for x in documents)
    assert (
        next(x for x in documents if x["kind"] == "Service")["spec"]["type"]
        == "ClusterIP"
    )
    assert all(v.get("emptyDir") for v in pod["volumes"])


def test_data_explorer_passes_selected_analysis_and_window_to_trino(monkeypatch):
    import trino

    calls = {}

    class Cursor:
        description = (("institution_id",), ("net_flow",))

        def execute(self, sql, parameters=None):
            calls.setdefault("executions", []).append((sql, parameters))

        def fetchall(self):
            return [("institution-000", 42)]

        def close(self):
            pass

        def cancel(self):
            pass

    class Connection:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    def connect(**kwargs):
        calls["connection"] = kwargs
        return Connection()

    monkeypatch.setattr(trino.dbapi, "connect", connect)
    rows = dashboard.analytics(
        "stress",
        "delta.batch.mii2_minio_pilot_68969bf7",
        "2026-02-01T00:00:00+00:00",
        "2026-03-01T00:00:00+00:00",
    )

    assert rows == [{"institution_id": "institution-000", "net_flow": 42}]
    sql, parameters = calls["executions"][1]
    assert "SUM(rejected)/COUNT(*)" in sql
    assert parameters == (
        "2026-02-01T00:00:00+00:00",
        "2026-03-01T00:00:00+00:00",
    )


def test_data_explorer_connection_failure_is_a_safe_service_error(monkeypatch):
    import trino

    def fail_connect(**kwargs):
        raise OSError("private endpoint detail")

    monkeypatch.setattr(trino.dbapi, "connect", fail_connect)
    with pytest.raises(dashboard.ServiceError, match="timed out or failed") as error:
        dashboard.analytics(
            "flows",
            "delta.batch.mii2_minio_pilot_68969bf7",
            "2026-01-01T00:00:00+00:00",
            "2027-01-01T00:00:00+00:00",
        )
    assert "private endpoint detail" not in str(error.value)


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([], "No transactions in this time window."),
        (
            [
                {
                    "institution_id": "institution-000",
                    "incoming": 100,
                    "outgoing": 58,
                    "net_flow": 42,
                    "transaction_count": 4,
                    "rejected_count": 0,
                }
            ],
            None,
        ),
    ],
)
def test_data_explorer_renders_results_or_explicit_empty_state(
    monkeypatch, rows, message
):
    from streamlit.testing.v1 import AppTest

    calls = []
    monkeypatch.setattr(
        dashboard, "analytics", lambda *args: calls.append(args) or rows
    )
    app = AppTest.from_string("from liquiditygraph.dashboard import main; main()").run()
    app.radio[0].set_value("Transaction Flows").run()
    app.button[0].click().run()

    assert not app.exception
    assert calls == [
        (
            "flows",
            "delta.batch.mii2_minio_pilot_68969bf7",
            "2026-01-01T00:00:00+00:00",
            "2027-01-01T00:00:00+00:00",
        )
    ]
    if message:
        assert any(message == element.value for element in app.info)
    else:
        assert app.dataframe


def test_data_explorer_renders_service_failure(monkeypatch):
    from streamlit.testing.v1 import AppTest

    def unavailable(*args):
        raise dashboard.ServiceError("Trino query timed out or failed.")

    monkeypatch.setattr(dashboard, "analytics", unavailable)
    app = AppTest.from_string("from liquiditygraph.dashboard import main; main()").run()
    app.radio[0].set_value("Transaction Flows").run()
    app.button[0].click().run()

    assert not app.exception
    assert any("timed out or failed" in item.value for item in app.warning)


@pytest.mark.parametrize(
    ("kind", "rows"),
    [
        (
            "flows",
            [
                {
                    "institution_id": "institution-000",
                    "incoming": 100,
                    "outgoing": 58,
                    "net_flow": 42,
                    "transaction_count": 4,
                    "rejected_count": 0,
                }
            ],
        ),
        ("counterparties", [{"sender": "institution-000", "settled_cents": 17}]),
        ("concentration", [{"institution_id": "institution-000", "hhi": 0.2}]),
        ("stress", [{"institution_id": "institution-000", "rejected_ratio": 0.0}]),
    ],
)
def test_data_explorer_submits_each_analysis_and_timestamp_window(
    monkeypatch, kind, rows
):
    from streamlit.testing.v1 import AppTest

    submitted = []
    monkeypatch.setattr(
        dashboard, "analytics", lambda *args: submitted.append(args) or rows
    )
    app = AppTest.from_string("from liquiditygraph.dashboard import main; main()")
    app.run()
    app.radio[0].set_value("Transaction Flows").run()
    app.selectbox[0].set_value(kind).run()
    start, end = "2026-02-01T00:00:00+00:00", "2026-03-01T00:00:00+00:00"
    app.text_input[0].set_value(start).run()
    app.text_input[1].set_value(end).run()
    app.button[0].click().run()

    assert not app.exception
    assert submitted == [(kind, "delta.batch.mii2_minio_pilot_68969bf7", start, end)]
    assert app.dataframe


def test_synthetic_scenarios_use_existing_vectors_and_live_batch_api(monkeypatch):
    import json
    from pathlib import Path

    from streamlit.testing.v1 import AppTest

    fixtures = json.loads(Path(".github/release-model-v1.0.1.json").read_text())[
        "parity"
    ]
    expected = [
        min(fixtures, key=lambda x: x["features"]["utilization"])["features"],
        max(fixtures, key=lambda x: x["features"]["utilization"])["features"],
    ]
    calls = []
    prediction = {
        "probability": 0.25,
        "threshold": 0.2,
        "predicted_stress": True,
        "model": "liquiditygraph-logistic",
        "version": "1",
        "horizon_seconds": 900,
        "request_id": "scenario-request",
    }

    def predict(path, body=None):
        calls.append((path, body))
        return {"predictions": [prediction, prediction]}

    monkeypatch.setattr(dashboard, "api", predict)
    app = AppTest.from_string("from liquiditygraph.dashboard import main; main()").run()
    app.radio[0].set_value("Stress Scenarios").run()
    app.button[0].click().run()
    assert not app.exception
    assert calls == [("/v1/predict/batch", {"schema_version": 1, "rows": expected})]
    assert len(app.dataframe) == 2


def test_network_activity_is_historical_and_survives_watchlist_refresh(monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.setattr(
        dashboard,
        "analytics",
        lambda *args: [
            {"institution_id": "institution-000", "incoming": 100, "outgoing": 50}
        ],
    )

    def unavailable(*args):
        raise dashboard.ServiceError(
            "No feature snapshot is available for this institution."
        )

    monkeypatch.setattr(dashboard, "api", unavailable)
    app = AppTest.from_string("from liquiditygraph.dashboard import main; main()").run()
    app.button[0].click().run()
    app.button[1].click().run()
    assert not app.exception
    assert app.metric[0].value == "100"
    assert len(app.dataframe) == 2
    assert any("not available cash balances" in x.value for x in app.caption)
