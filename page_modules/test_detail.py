"""Test detail view - full view of a single test."""

import streamlit as st

from components import detail, nav, ui
from components.charts import test_status_history_chart
from components.explorer import source_link
from components.formatting import format_timestamp, json_list, status_label, to_datetime
from components.issue_cards import render_test_issue_card
from services.models_service import get_model_by_name
from services.tests_service import get_test_details, get_test_run_history


def render(test_unique_id: str):
    details_df = get_test_details(test_unique_id)
    if details_df.empty:
        st.error(f"Test not found: {test_unique_id}")
        return

    details = details_df.iloc[0]
    days = nav.days()
    test_ns = details.get("TEST_NAMESPACE") or details.get("TEST_TYPE") or ""
    ui.page_header(details.get("SHORT_NAME") or details["TEST_NAME"], f"`{test_unique_id}`")

    column = details.get("TEST_COLUMN_NAME") or details.get("COLUMN_NAME")
    tags = json_list(details.get("TAGS"))
    meta = [
        test_ns,
        f"model {details['TABLE_NAME']}" if details.get("TABLE_NAME") else "",
        f"column {column}" if column else "",
        f"schema {details['SCHEMA_NAME']}" if details.get("SCHEMA_NAME") else "",
        f"severity {details['SEVERITY']}" if details.get("SEVERITY") else "",
        f"tags {', '.join(tags)}" if tags else "",
    ]
    st.caption(" · ".join(p for p in meta if p))
    source_link(details.get("ORIGINAL_PATH"))
    if details.get("DESCRIPTION"):
        st.markdown(details["DESCRIPTION"])

    _render_model_link(details)

    history = get_test_run_history(test_unique_id, days).copy()
    history["AT"] = history["DETECTED_AT"]
    runs = detail.executions(history)
    if history.empty:
        ui.empty_state(f"No runs in the last {days} days")
    else:
        passed = runs["STATUS"].eq("pass")
        failed = runs["STATUS"].isin(["fail", "error"])
        ui.metric_row([
            ("Latest", status_label(history.iloc[0]["STATUS"], dot=False)),
            ("Pass rate", f"{passed.mean():.1%}" if len(runs) else "N/A"),
            ("Executions", len(runs)), ("Failures in a row", int(failed.cumprod().sum())),
            ("Median", detail.duration(runs["EXECUTION_TIME"])),
            ("P95", detail.duration(runs["EXECUTION_TIME"], .95)),
        ])
        if not runs.empty:
            streak = runs["STATUS"].eq(runs.iloc[0]["STATUS"]).cumprod().sum()
            last_pass = format_timestamp(runs[passed].iloc[0]["AT"]) if passed.any() else "None in range"
            st.caption(f"Last pass · {last_pass}  |  {runs.iloc[0]['STATUS'].title()} since "
                       f"{format_timestamp(runs.iloc[int(streak) - 1]['AT'])} within {days} days  |  "
                       f"{len(history) - len(runs)} skipped")

    section = ui.section(["Overview", "Performance", "Runs", "Definition"], test_unique_id)
    if section == "Definition":
        if details.get("TEST_PARAMS"):
            st.json(details["TEST_PARAMS"])
        if not runs.empty and runs.iloc[0]["TEST_RESULTS_QUERY"]:
            st.code(runs.iloc[0]["TEST_RESULTS_QUERY"], language="sql")
        else:
            st.caption("No SQL captured for the latest execution in this range.")
    elif section == "Performance":
        detail.performance(test_unique_id, history)
    elif section == "Runs" and not history.empty:
        detail.history_table(history, "test_history")
    elif not history.empty:
        if not runs.empty and runs.iloc[0]["STATUS"] in ("fail", "warn", "error"):
            issue = {**details.to_dict(), **runs.iloc[0].to_dict()}
            render_test_issue_card(issue, key_prefix="detail_test", show_link=False)
        if len(history) > 1:
            timeline = to_datetime(history.copy(), "DETECTED_AT")
            st.altair_chart(test_status_history_chart(timeline))
            if timeline["FAILURES"].notna().any():
                st.line_chart(timeline, x="DETECTED_AT", y="FAILURES", y_label="Failing rows", height=180)
        st.subheader("Recent runs")
        detail.history_table(history.head(5), "test_recent")


def _render_model_link(details):
    """Button to the tested model, found by parent_model_unique_id (or by name
    for tests no longer in the manifest)."""
    model_uid = details.get("PARENT_MODEL_UNIQUE_ID")
    model_name = details.get("TABLE_NAME")
    if not model_uid and model_name:
        model_df = get_model_by_name(model_name)
        if not model_df.empty:
            model_uid = model_df.iloc[0]["UNIQUE_ID"]
    if model_uid:
        label = f"Open model {model_name}" if model_name else "Open model"
        if st.button(label, key="test_open_model", icon=":material/open_in_new:"):
            nav.open_model(model_uid)
