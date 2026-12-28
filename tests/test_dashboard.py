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
    for section in ["Risk Monitor", "Data Explorer", "Platform"]:
        app.radio[0].set_value(section).run()
        if section != "Platform":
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
    app.button[0].click().run()
    assert not app.exception
    app.radio[0].set_value("Risk Monitor").run()
    app.button[0].click().run()
    assert not app.exception
    assert app.metric[0].value == "30.00%"
    app.radio[0].set_value("Data Explorer").run()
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
