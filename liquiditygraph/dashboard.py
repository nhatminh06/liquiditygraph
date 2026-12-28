"""Private Streamlit workstation using existing inference and read-only analytics."""

import json
import os
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from liquiditygraph.analytics import query


class ServiceError(Exception):
    """A safe message suitable for display without leaking connection details."""


def api(path, body=None):
    endpoint = os.environ.get("LG_DASHBOARD_API", "http://127.0.0.1:18085")
    auth = None
    if os.environ.get("LG_DASHBOARD_USER"):
        auth = (
            os.environ["LG_DASHBOARD_USER"],
            os.environ.get("LG_DASHBOARD_PASSWORD", ""),
        )
    try:
        with httpx.Client(timeout=8, trust_env=False, auth=auth) as client:
            response = (
                client.get(endpoint + path)
                if body is None
                else client.post(endpoint + path, json=body)
            )
        if response.is_success:
            return response.json()
        messages = {
            404: "No feature snapshot is available for this institution.",
            409: "Feature snapshot is stale or future-dated. Refresh the streaming profile.",
            422: "The request or feature snapshot is invalid.",
            401: "Private gateway authentication is required.",
            503: "Prediction service or online features are unavailable.",
        }
        raise ServiceError(
            messages.get(
                response.status_code, "The service could not complete this request."
            )
        )
    except (httpx.HTTPError, ValueError) as exc:
        raise ServiceError(
            "Private inference service is unavailable. Check the local forward."
        ) from exc


def analytics(kind, table, start, end):
    import trino

    sql, parameters = query(kind, table, start, end)
    # Existing pilot timestamp columns are ISO strings. Normalize the bounded source
    # before reusing the shared financial query contract.
    sql = sql.replace(
        f"FROM {table}",
        f"FROM (SELECT event_id,CAST(from_iso8601_timestamp(timestamp) AT TIME ZONE 'UTC' AS TIMESTAMP(6)) AS timestamp,sender,receiver,amount,outcome FROM {table} WHERE event_id BETWEEN 'event-000000000000' AND 'event-000000009999')",
    )
    endpoint = urlsplit(os.environ.get("LG_DASHBOARD_TRINO", "http://127.0.0.1:18086"))
    connection = None
    cursor = None
    try:
        connection = trino.dbapi.connect(
            host=endpoint.hostname,
            port=endpoint.port or 8080,
            user="liquiditygraph-dashboard",
            http_scheme=endpoint.scheme,
            request_timeout=20,
            max_attempts=1,
        )
        cursor = connection.cursor()
        cursor.execute("SET SESSION query_max_run_time = '15s'")
        cursor.execute(sql + " LIMIT 200", parameters)
        return [
            dict(zip([c[0] for c in cursor.description], row, strict=True))
            for row in cursor.fetchall()
        ]
    except Exception as exc:
        if cursor is not None:
            with suppress(Exception):
                cursor.cancel()
        raise ServiceError(
            "The read-only Trino query timed out or failed. Check Trino and table registration, or narrow the time window."
        ) from exc
    finally:
        if cursor is not None:
            with suppress(Exception):
                cursor.close()
        if connection is not None:
            with suppress(Exception):
                connection.close()


def main():
    import pandas as pd
    import streamlit as st

    st.set_page_config(page_title="LiquidityGraph | Risk workstation", layout="wide")
    st.markdown(
        """<style>
    .stApp {background:linear-gradient(112deg,#10291f 0%,#162b29 48%,#202d3b 100%);color:#e5efeb}
    header[data-testid="stHeader"] {background:transparent} [data-testid="stToolbar"] {display:none}
    .block-container {padding:1.5rem 2.7rem;max-width:1500px}
    [data-testid="stSidebar"] {background:#0e1d1b;border-right:1px solid #30413e;min-width:280px;max-width:280px}
    [data-testid="stSidebar"] .block-container {padding:2rem 1.5rem}
    h1,h2,h3 {font-family:Arial,sans-serif!important;color:#e7f0ed!important;font-weight:650!important}
    h1 {font-size:2.6rem!important;letter-spacing:-1.4px;padding-bottom:.15rem!important}
    h3 {font-size:1.4rem!important;letter-spacing:-.4px}
    p,label,[data-testid="stCaptionContainer"] {color:#a6bdb3}
    [data-testid="stMetricValue"] {font-size:2.65rem;font-weight:600;letter-spacing:-1.5px;color:#e5efeb}
    [data-testid="stMetric"] {border-right:1px solid #354743;padding:0 16px 0 0}
    button,input,[data-baseweb="select"], [data-testid="stAlert"], [data-testid="stDataFrame"], [data-testid="stTextInput"] div {border-radius:0!important}
    button {border-color:#3a5148!important} button[kind="primary"] p {color:#10291f!important} hr {border-color:#354743;margin:1.2rem 0!important}
    [data-testid="stSidebar"] [role="radiogroup"] {gap:10px}
    [data-testid="stSidebar"] [data-testid="stRadio"] label {padding:13px 16px;width:100%;border-left:3px solid transparent}
    [data-testid="stSidebar"] label:has(input:checked) {background:#1d3530;border-left-color:#a2dfbf}
    [data-testid="stSidebar"] [data-testid="stRadio"] label>div:first-child {display:none}
    [data-testid="stSidebar"] [data-testid="stRadio"] label p {font-size:17px;color:#c5d6ce}
    .brand {display:flex;align-items:center;gap:14px;font-size:24px;font-weight:700;color:#e6efeb;margin-bottom:62px}
    .nav-title {font-size:12px;letter-spacing:3px;color:#789a8a;margin:20px 0}
    .crumb {color:#98b3a7;font-size:14px;margin:7px 0 12px}.subtitle {font-size:17px;color:#a6bdb3}
    .model-label {font-size:12px;letter-spacing:.7px;color:#91ad9e;margin:16px 0 4px}
    .model-name {font-size:23px;color:#e6efeb}.threshold {font-size:45px;letter-spacing:-1px;color:#e6efeb}
    </style>""",
        unsafe_allow_html=True,
    )
    with st.sidebar:
        st.markdown(
            '<div class="brand"><svg width="42" height="48" viewBox="0 0 42 48"><path d="M21 2 40 13v22L21 46 2 35V13Z M21 2v44M2 13l38 22M40 13 2 35" fill="none" stroke="#a1dfbd" stroke-width="2"/></svg>LiquidityGraph</div><div class="nav-title">WORKSPACE</div>',
            unsafe_allow_html=True,
        )
        section = st.radio(
            "Workspace",
            [
                "Network Overview",
                "Institution Risk",
                "Transaction Flows",
                "Stress Scenarios",
                "Platform Health",
            ],
            label_visibility="collapsed",
        )
        st.markdown(
            '<div style="margin-top:200px;border-top:1px solid #354743;padding-top:22px;color:#b4ccbf">Oracle Cloud<br><small>Educational simulation</small></div>',
            unsafe_allow_html=True,
        )
    heading = {
        "Network Overview": "Network liquidity",
        "Institution Risk": "Institution risk intelligence",
        "Transaction Flows": "Transaction flows",
        "Stress Scenarios": "Synthetic stress scenarios",
        "Platform Health": "Platform & model registry",
    }[section]
    st.markdown(
        f'<div class="crumb">Workspace / {section}</div>', unsafe_allow_html=True
    )
    st.title(heading)
    st.markdown(
        '<div class="subtitle">Financial network monitoring and predictive risk analytics.</div>',
        unsafe_allow_html=True,
    )
    st.divider()
    if section == "Network Overview":
        st.subheader("Network liquidity & transaction activity")
        st.caption(
            "Synthetic institutions · 15-minute stress prediction horizon. Live risk and historical transaction flows use separate sources."
        )
        if st.button("Load network activity"):
            try:
                with st.spinner("Loading historical transaction flows…"):
                    rows = analytics(
                        "flows",
                        os.environ.get(
                            "LG_DASHBOARD_TABLE",
                            "delta.batch.mii2_minio_pilot_68969bf7",
                        ),
                        "2026-01-01T00:00:00+00:00",
                        "2027-01-01T00:00:00+00:00",
                    )
                st.session_state["network_activity"] = rows
                st.session_state["network_activity_time"] = datetime.now(
                    UTC
                ).isoformat()
            except (ServiceError, ValueError) as exc:
                st.warning(str(exc))
        rows = st.session_state.get("network_activity")
        if rows:
            a, b, c = st.columns(3)
            a.metric(
                "Settled incoming · cents", f"{sum(r['incoming'] for r in rows):,}"
            )
            b.metric(
                "Settled outgoing · cents", f"{sum(r['outgoing'] for r in rows):,}"
            )
            c.metric("Institutions in historical slice", len(rows))
            st.caption("Fetched at " + st.session_state["network_activity_time"])
            st.caption(
                "Historical first 10,000 event IDs · flow totals are not available cash balances. Transaction legs appear at both endpoints."
            )
            st.dataframe(rows, hide_index=True, width="stretch")
            st.bar_chart(
                pd.DataFrame(rows).set_index("institution_id")[
                    ["incoming", "outgoing"]
                ],
                color=["#215c48", "#344f6c"],
            )
        elif rows == []:
            st.info("No historical transactions in this slice.")
        else:
            st.info(
                "Load the bounded historical network activity. No live transaction history is inferred."
            )
        st.subheader("Institution risk monitor")
        st.caption(
            "Fetch current Redis-backed predictions. Historical acceptance results are shown in Platform Health."
        )
        raw = "institution-000,institution-001,institution-002,institution-003,institution-004"
        if st.button("Refresh risk register"):
            with st.spinner("Refreshing live risk watchlist…"):
                rows = []
                for institution in raw.split(",")[:5]:
                    institution = institution.strip()
                    if not institution:
                        continue
                    try:
                        p = api(
                            "/v1/predict/institution",
                            {"schema_version": 1, "institution_id": institution},
                        )
                        rows.append(
                            {
                                "Institution": institution,
                                "Stress probability": p["probability"],
                                "Threshold": p["threshold"],
                                "Classification": "Stress"
                                if p["predicted_stress"]
                                else "Below threshold",
                                "Feature age (s)": p["feature_age_seconds"],
                                "Model": p["model"],
                                "Version": p["version"],
                            }
                        )
                    except ServiceError as exc:
                        rows.append(
                            {"Institution": institution, "Classification": str(exc)}
                        )
            st.session_state["risk_register"] = rows
        st.dataframe(
            st.session_state.get(
                "risk_register",
                [
                    {
                        "Institution": i,
                        "Net liquidity": "—",
                        "Stress probability": "—",
                        "Feature age": "—",
                        "Risk state": "Awaiting refresh",
                    }
                    for i in raw.split(",")
                ],
            ),
            hide_index=True,
            width="stretch",
        )
    elif section == "Institution Risk":
        st.subheader("Online institution assessment")
        institution = st.selectbox(
            "Institution", [f"institution-{i:03d}" for i in range(100)]
        )
        st.caption(
            "Live Redis-backed assessment · next 15 minutes. Raw online feature values are not exposed by the existing API; feature identity and freshness are returned with a successful prediction."
        )
        if st.button("Request prediction", type="primary"):
            try:
                with st.spinner("Requesting live institution prediction…"):
                    p = api(
                        "/v1/predict/institution",
                        {"schema_version": 1, "institution_id": institution},
                    )
                a, b, c = st.columns(3)
                a.metric("Stress probability", f"{p['probability']:.2%}")
                b.metric("Classification threshold", f"{p['threshold']:.2%}")
                c.metric(
                    "Assessment",
                    "Stress" if p["predicted_stress"] else "Below threshold",
                )
                st.dataframe(
                    [
                        {"Field": k.replace("_", " ").title(), "Value": str(v)}
                        for k, v in p.items()
                    ],
                    hide_index=True,
                    width="stretch",
                )
                st.caption("Live API response · " + datetime.now(UTC).isoformat())
            except ServiceError as exc:
                st.warning(str(exc))
    elif section == "Transaction Flows":
        st.subheader("Transaction analytics")
        st.caption(
            "Read-only Trino · Historical slice · first 10,000 event IDs · maximum 200 rows · 15-second query deadline. Monetary values are integer cents."
        )
        with st.form("transaction_query"):
            kind = st.selectbox(
                "Analysis", ["flows", "counterparties", "concentration", "stress"]
            )
            table = os.environ.get(
                "LG_DASHBOARD_TABLE", "delta.batch.mii2_minio_pilot_68969bf7"
            )
            a, b = st.columns(2)
            start = a.text_input(
                "Window start · UTC ISO timestamp", "2026-01-01T00:00:00+00:00"
            )
            end = b.text_input(
                "Window end · UTC ISO timestamp", "2027-01-01T00:00:00+00:00"
            )
            submitted = st.form_submit_button("Run bounded query", type="primary")
        if submitted:
            try:
                with st.spinner("Running bounded Trino query…"):
                    rows = analytics(kind, table, start, end)
                if rows:
                    st.dataframe(rows, hide_index=True, width="stretch")
                else:
                    st.info("No transactions in this time window.")
                if rows and kind == "counterparties":
                    import altair as alt

                    st.caption(
                        "Synthetic interbank settlement matrix · first 200 sender/receiver pairs in this bounded query. Not the complete network."
                    )
                    st.altair_chart(
                        alt.Chart(pd.DataFrame(rows))
                        .mark_rect()
                        .encode(
                            x=alt.X("receiver:N", title="Receiving institution"),
                            y=alt.Y("sender:N", title="Sending institution"),
                            color=alt.Color(
                                "settled_cents:Q",
                                scale=alt.Scale(range=["#203d37", "#a0dfbd"]),
                                title="Settled cents",
                            ),
                            tooltip=["sender", "receiver", "settled_cents"],
                        )
                        .properties(height=300),
                        width="stretch",
                    )
                if rows and kind == "flows":
                    frame = pd.DataFrame(rows).set_index("institution_id")[
                        ["incoming", "outgoing"]
                    ]
                    st.bar_chart(frame, color=["#215c48", "#344f6c"])
            except (ServiceError, ValueError) as exc:
                st.warning(str(exc))
    elif section == "Stress Scenarios":
        st.caption(
            "Approved historical synthetic feature vectors · compared through the current frozen model. These are simulations, not observed future stress or a risk time series."
        )
        root = Path(__file__).resolve().parents[1]
        scenarios = json.loads(
            (root / ".github/release-model-v1.0.1.json").read_text()
        )["parity"]
        # Existing reference vectors provide contrasting utilization without inventing inputs.
        normal = min(scenarios, key=lambda x: x["features"]["utilization"])
        stressed = max(scenarios, key=lambda x: x["features"]["utilization"])
        vectors = [normal["features"], stressed["features"]]
        st.dataframe(
            [
                {
                    "Financial feature": key,
                    "Normal · synthetic": vectors[0][key],
                    "Stressed · synthetic": vectors[1][key],
                }
                for key in (
                    "available_liquidity",
                    "utilization",
                    "900.incoming",
                    "900.outgoing",
                    "900.net_cash_flow",
                    "900.rejected_ratio",
                )
            ],
            hide_index=True,
            width="stretch",
        )
        st.caption(
            "Flow and available-liquidity amounts retain the model fixture's synthetic units; they are not historical Trino settlement cents."
        )
        if st.button("Compare model predictions", type="primary"):
            try:
                with st.spinner("Evaluating synthetic scenarios…"):
                    predictions = api(
                        "/v1/predict/batch", {"schema_version": 1, "rows": vectors}
                    )["predictions"]
                st.dataframe(
                    [
                        {
                            "Scenario": name,
                            "Stress probability": prediction["probability"],
                            "Threshold": prediction["threshold"],
                            "Predicted stress": prediction["predicted_stress"],
                            "Model": prediction["model"],
                            "Version": prediction["version"],
                            "Horizon (seconds)": prediction["horizon_seconds"],
                            "Request ID": prediction["request_id"],
                        }
                        for name, prediction in zip(
                            ["Normal · synthetic", "Stressed · synthetic"],
                            predictions,
                            strict=True,
                        )
                    ],
                    hide_index=True,
                    width="stretch",
                )
            except (ServiceError, KeyError) as exc:
                st.warning(
                    str(exc)
                    if isinstance(exc, ServiceError)
                    else "The prediction service returned an incomplete response."
                )
    else:
        root = Path(__file__).resolve().parents[1]
        metadata = json.loads(
            (
                root / "artifacts/release/liquiditygraph-logistic-v1.0.1/metadata.json"
            ).read_text()
        )
        a, b, c = st.columns(3)
        a.metric("Dataset volume · historical", "107.37 GB")
        b.metric("Processed records · pilot", "8.73 M")
        c.metric(
            "Test F1 · historical",
            f"{metadata['models']['logistic']['test']['f1']:.4f}",
        )
        st.caption(
            "F1: frozen logistic model; 1,200 held-out test rows. Separate 1,200-row validation split selected the threshold; training used 4,800 rows."
        )
        st.subheader("Batch reconciliation")
        st.dataframe(
            [
                {
                    "Source": "Spark Delta readback",
                    "Records": 8733552,
                    "Unique IDs": 8733552,
                    "Amount (cents)": 4367667826169928,
                },
                {
                    "Source": "Independent Trino",
                    "Records": 8733552,
                    "Unique IDs": 8733552,
                    "Amount (cents)": 4367667826169928,
                },
            ],
            hide_index=True,
            width="stretch",
        )
        st.caption(
            "Historical acceptance · 28 Dec 2026 · 16 source objects / 2,147,484,543 bytes. Amount includes the source transaction amounts across outcomes. Full source processing is excluded."
        )
        st.subheader("Execution and model evidence")
        st.dataframe(
            [
                {
                    "Component": "Airflow → Spark → Delta → Trino",
                    "Evidence": "Historical PASS · 8,733,552 unique rows · 28 Dec 2026",
                },
                {
                    "Component": "Kafka → Flink → Redis",
                    "Evidence": "Historical PASS · 1,001 transactions / 5 snapshots / zero consumer lag",
                },
                {
                    "Component": "Hera → MLflow",
                    "Evidence": "Historical PASS · 7,200-row DVC training lineage",
                },
                {
                    "Component": "KFP",
                    "Evidence": "Compiled · runtime blocked by image approvals",
                },
            ],
            hide_index=True,
            width="stretch",
        )
        try:
            st.json(api("/v1/model"))
        except ServiceError as exc:
            st.info(str(exc))
        st.subheader("Registered model evaluation")
        st.caption("Read current registry metadata through the private MLflow forward.")
        if st.button("Fetch MLflow runs"):
            endpoint = os.environ.get("LG_DASHBOARD_MLFLOW", "http://127.0.0.1:15000")
            try:
                with st.spinner("Fetching private MLflow metadata…"):
                    r = httpx.post(
                        endpoint + "/api/2.0/mlflow/experiments/search",
                        json={"max_results": 20},
                        timeout=8,
                        trust_env=False,
                    )
                    r.raise_for_status()
                    experiments = r.json().get("experiments", [])
                    r = httpx.post(
                        endpoint + "/api/2.0/mlflow/runs/search",
                        json={
                            "experiment_ids": [x["experiment_id"] for x in experiments],
                            "max_results": 20,
                        },
                        timeout=8,
                        trust_env=False,
                    )
                    r.raise_for_status()
                    st.dataframe(
                        [
                            {
                                "Run": x["info"]["run_id"],
                                "Status": x["info"]["status"],
                                "Metrics": str(
                                    {
                                        m["key"]: m["value"]
                                        for m in x["data"].get("metrics", [])
                                    }
                                ),
                            }
                            for x in r.json().get("runs", [])
                        ],
                        hide_index=True,
                        width="stretch",
                    )
            except httpx.HTTPError, KeyError, ValueError:
                st.info("Private MLflow metadata is unavailable.")
        st.subheader("Application telemetry")
        st.caption(
            "Current Prometheus query results. Each value is retrieved on demand."
        )
        if st.button("Fetch service metrics"):
            endpoint = os.environ.get(
                "LG_DASHBOARD_PROMETHEUS", "http://127.0.0.1:19090"
            )
            with st.spinner("Fetching current service metrics…"):
                rows = []
                for expression in [
                    "sum(lg_predictions_total)",
                    "sum(lg_inference_failures_total)",
                    "max(lg_model_ready)",
                    "sum(rate(lg_request_seconds_sum[5m])) / sum(rate(lg_request_seconds_count[5m]))",
                ]:
                    try:
                        r = httpx.get(
                            endpoint + "/api/v1/query",
                            params={"query": expression},
                            timeout=5,
                            trust_env=False,
                        )
                        r.raise_for_status()
                        results = r.json()["data"]["result"]
                        rows.append(
                            {
                                "Metric": expression,
                                "Value": results[0]["value"][1]
                                if results
                                else "No series",
                            }
                        )
                    except httpx.HTTPError, KeyError, ValueError:
                        rows.append({"Metric": expression, "Value": "Unavailable"})
                st.dataframe(rows, hide_index=True, width="stretch")
        st.subheader("Private operator access")
        st.write(
            "Use the owner-approved private OKE kubeconfig and loopback forwards. Run each command in a separate terminal."
        )
        st.code(
            'kubectl --kubeconfig "$OKE_KUBECONFIG" -n liquiditygraph port-forward svc/oci-grafana 13000:3000\nkubectl --kubeconfig "$OKE_KUBECONFIG" -n lg-registry port-forward svc/mlflow 15000:5000\nkubectl --kubeconfig "$OKE_KUBECONFIG" -n lg-batch port-forward svc/minio 19000:9000\nkubectl --kubeconfig "$OKE_KUBECONFIG" -n argocd get applications\nkubectl --kubeconfig "$OKE_KUBECONFIG" -n lg-batch logs airflow-cloud-batch-mii2'
        )
        st.caption(
            "Argo CD uses CLI access. Airflow is a finite scheduler run with retained task evidence. MLflow validation metrics require private registry access. The MLflow UI is available through the forward."
        )
    st.divider()
    st.caption(
        "LiquidityGraph · Private demonstration workstation · Predictions describe synthetic scenarios."
    )


if __name__ == "__main__":
    main()
