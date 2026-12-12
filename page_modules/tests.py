"""Manifest catalogue and test outcomes."""

import streamlit as st

from components import nav, ui
from components.explorer import filters
from components.formatting import status_label, to_datetime
from services.tests_service import get_models_without_tests, get_tests_summary


def render():
    ui.page_header(
        "Tests", f"Current definitions and results over {nav.days()} days. Skips are excluded from pass rates."
    )
    search = st.text_input("Search", placeholder="Test, model, schema or column", key="explore_tests")
    section = ui.section(
        [
            "All tests",
            "Failing",
            "Persistent",
            "Intermittent",
            "Warnings",
            "Expensive",
            "No executions",
            "Coverage gaps",
        ],
        "tests",
    )
    if section == "Coverage gaps":
        _render_coverage_gaps(search)
        return
    df = get_tests_summary(nav.days()).copy()
    df["STATUS_LABEL"] = df["LATEST_STATUS"].map(status_label)
    with st.expander("Filter tests"):
        df = filters(
            df,
            {
                "SCHEMA_NAME": "Schema",
                "TABLE_NAME": "Model",
                "TEST_COLUMN_NAME": "Column",
                "TEST_NAMESPACE": "Type",
                "SEVERITY": "Severity",
                "STATUS_LABEL": "Latest status",
            },
            "test",
        )
    df = ui.contains(
        df,
        ["TEST_NAME", "TABLE_NAME", "TEST_UNIQUE_ID", "TEST_COLUMN_NAME", "SCHEMA_NAME", "ORIGINAL_PATH"],
        search,
    )
    if section == "Failing":
        st.caption("Last execution failed or errored. A later skip does not clear a failure.")
        df = df[df["LAST_EXECUTION"].isin(["fail", "error"])]
    elif section == "Persistent":
        st.caption("Every execution failed or errored, with at least two executions.")
        df = df[(df["FAILURES"] >= 2) & (df["FAILURES"] == df["EXECUTIONS"])]
    elif section == "Intermittent":
        st.caption("Both a pass and a failure or error in the selected period.")
        df = df[(df["FAILURES"] > 0) & (df["PASS_RATE"] > 0)]
    elif section == "Warnings":
        df = df[df["WARNINGS"] > 0]
    elif section == "Expensive":
        st.caption("Ranked by cumulative test runtime. See Compute for attributed credits.")
        df = df.dropna(subset=["TOTAL_TIME"]).sort_values("TOTAL_TIME", ascending=False)
    elif section == "No executions":
        df = df[df["EXECUTIONS"] == 0]
    tests_table(df, "tests_table")


def tests_table(df, key):
    if df.empty:
        ui.empty_state("No matching tests")
        return
    df = to_datetime(df.copy(), "LAST_RUN")
    df["STATUS_LABEL"] = df["LATEST_STATUS"].map(status_label)
    df["OUTCOME"] = df["LAST_EXECUTION"].map(status_label)
    selected = ui.table(
        df,
        key=key,
        height=500,
        noun="tests",
        columns={
            "STATUS_LABEL": "Status",
            "TEST_NAME": "Test",
            "TABLE_NAME": "Model",
            "TEST_COLUMN_NAME": "Column",
            "OUTCOME": "Last execution",
            "SEVERITY": "Severity",
            "PASS_RATE": st.column_config.ProgressColumn("Pass rate", format="percent", min_value=0, max_value=1),
            "EXECUTIONS": "Runs",
            "FAILURES": "Failures",
            "WARNINGS": "Warnings",
            "SKIPS": "Skips",
            "MEDIAN_TIME": ui.seconds_column("Median"),
            "TOTAL_TIME": ui.seconds_column("Total"),
            "LAST_RUN": ui.datetime_column("Last run"),
            "TEST_NAMESPACE": "Type",
        },
    )
    if selected is not None:
        nav.open_test(selected["TEST_UNIQUE_ID"])


def _render_coverage_gaps(search: str):
    st.caption("Models with no tests defined on them.")
    df = get_models_without_tests()
    if df.empty:
        ui.empty_state("Every model has at least one test", ok=True)
        return
    df = ui.contains(df, ["NAME", "MODEL_PATH", "SCHEMA_NAME"], search)
    if df.empty:
        ui.empty_state("No untested models match the search")
        return

    selected = ui.table(
        df,
        key="coverage_gaps_table",
        height=600,
        noun="models without tests",
        columns={
            "NAME": "Model",
            "SCHEMA_NAME": "Schema",
            "DATABASE_NAME": "Database",
            "MODEL_PATH": st.column_config.TextColumn("Path", width="large"),
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])
