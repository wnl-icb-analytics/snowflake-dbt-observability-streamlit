"""Shared model and test execution history."""

import pandas as pd
import streamlit as st

from components import nav, ui
from components.formatting import (
    elapsed_label,
    format_timestamp,
    status_label,
    to_datetime,
)
from page_modules.compute import COVERAGE, metrics
from services.compute_service import compute_history
from services.jobs_service import commit_url, job_label


def executions(history):
    return history[history["STATUS"] != "skipped"]


def duration(values, quantile=0.5):
    value = pd.to_numeric(values, errors="coerce").dropna().quantile(quantile)
    if pd.isna(value):
        return "N/A"
    return elapsed_label(value) if value >= 60 else f"{value:,.2f}s"


def history_table(history, key):
    df = to_datetime(history.copy(), "AT")
    df["STATUS_LABEL"] = df["STATUS"].map(status_label)
    df["JOB"] = df["JOB_TYPE"].map(job_label)
    df["COMMIT"] = df["GIT_SHA"].map(commit_url)
    columns = {
        "STATUS_LABEL": "Status",
        "AT": ui.datetime_column("Run at"),
        "JOB": "Job",
        "EXECUTION_TIME": st.column_config.NumberColumn("Duration"),
        "COMMIT": st.column_config.LinkColumn("Commit", display_text=r".*/commit/(\w{7})"),
        "ROW_COUNT": st.column_config.NumberColumn("Rows", format="localized"),
        "FAILURES": st.column_config.NumberColumn("Failing rows", format="localized"),
        "MESSAGE": "Message",
        "TEST_RESULTS_DESCRIPTION": "Result",
        "SIZES": "Warehouse size",
        **metrics(),
    }
    durations = [key for key in ("EXECUTION_TIME", "QUEUE_S", "COMPUTE_S") if key in df]
    selected = ui.table(df, key=key, noun="runs", durations=durations,
                        columns={k: v for k, v in columns.items() if k in df})
    if selected is not None and pd.notna(selected["INVOCATION_ID"]):
        nav.open_run(selected["INVOCATION_ID"])


def comparison(df, boundary):
    before, after = df[df["AT"] < boundary], df[df["AT"] >= boundary]
    labels = {
        "EXECUTION_TIME": "Runtime (s)",
        "CREDITS": "Credits",
        "SCAN_GB": "Scanned (GB)",
        "LOCAL_GB": "Local spill (GB)",
        "REMOTE_GB": "Remote spill (GB)",
        "QUEUE_S": "Queue (s)",
        "ROW_COUNT": "Output rows",
        "FAILURES": "Failing rows",
    }
    rows = []
    for field, label in labels.items():
        if field not in df:
            continue
        a, b = before[field].dropna(), after[field].dropna()
        if a.empty or b.empty:
            continue
        x, y = float(a.median()), float(b.median())
        rows.append(
            {
                "Metric": label,
                "Before": x,
                "After": y,
                "Change": (y - x) / x if x else None,
                "Samples": f"{len(a)} / {len(b)}",
            }
        )
    return pd.DataFrame(rows)


def performance(unique_id, history):
    df = executions(history).copy()
    if df.empty:
        ui.empty_state("No executions in this period")
        return
    df = to_datetime(df, "AT")
    with st.spinner("Loading Snowflake query metrics..."):
        costs = compute_history(unique_id, nav.days())
    if costs is not None:
        df = df.merge(costs, on="INVOCATION_ID", how="left")
        st.caption(COVERAGE)
        if not costs.empty:
            st.caption(f"Snapshot refreshed {format_timestamp(costs['REFRESHED_AT'].max())} UK time")
    else:
        st.info("Snowflake metrics are unavailable. Showing dbt timings.")
    df["JOB"] = df["JOB_TYPE"].map(job_label)
    jobs = list(df["JOB"].unique())
    job_key = f"workload_{unique_id}"
    if job_key in st.session_state and st.session_state[job_key] not in jobs:
        del st.session_state[job_key]
    job = st.selectbox("Workload", jobs, key=job_key)
    df = df[df["JOB"] == job].copy()
    df["WORKLOAD"] = df["COMMAND"].fillna("") + " " + df["SELECTION"].fillna("")
    if df["WORKLOAD"].nunique() > 1:
        choices = list(df["WORKLOAD"].unique())
        workload = st.selectbox(
            "Command and selection", choices, format_func=lambda x: f"{choices.index(x) + 1}. {x[:160]}"
        )
        df = df[df["WORKLOAD"] == workload]
    if df["FULL_REFRESH"].nunique(dropna=False) > 1:
        refresh = st.selectbox("Refresh", ["Standard", "Full refresh"])
        df = df[df["FULL_REFRESH"].eq(refresh == "Full refresh")]
    if df.empty:
        ui.empty_state("No matching executions")
        return
    ui.metric_row(
        [
            ("Executions", len(df)),
            ("Median", duration(df["EXECUTION_TIME"])),
            ("P95", duration(df["EXECUTION_TIME"], 0.95)),
            ("Total time", elapsed_label(df["EXECUTION_TIME"].sum(min_count=1)) or "N/A"),
        ]
    )
    if "STATEMENTS" in df:
        matched = df["STATEMENTS"].notna().sum()
        st.caption(f"Matched Snowflake statements for {matched} of {len(df)} executions.")
        if matched:

            def total(field, precision=2):
                value = df[field].sum(min_count=1)
                return f"{value:,.{precision}f}" if pd.notna(value) else "N/A"

            ui.metric_row(
                [
                    ("Attributed credits", total("CREDITS", 5)),
                    ("Scanned GB", total("SCAN_GB")),
                    ("Local spill GB", total("LOCAL_GB")),
                    ("Remote spill GB", total("REMOTE_GB")),
                ]
            )
    if df["EXECUTION_TIME"].notna().any():
        st.line_chart(df, x="AT", y="EXECUTION_TIME", y_label="Seconds", height=200)
    comparable = df[df["STATUS"].isin(["pass", "success", "warn"])].dropna(subset=["AT"]).copy()
    if "ATTRIBUTED" in comparable:
        comparable.loc[comparable["ATTRIBUTED"] != comparable["STATEMENTS"], "CREDITS"] = None
    if comparable["AT"].nunique() > 1:
        st.subheader("Before and after")
        st.caption(
            "Medians for completed runs, including warnings. Credits require attribution for every matched "
            "statement. Sample counts are before / after. Choose the first run after a change."
        )
        choices = comparable.drop_duplicates("AT").sort_values("AT").iloc[1:]
        labels = {
            r.AT: f"{format_timestamp(r.AT)} · {str(r.GIT_SHA or '')[:7]} · {r.INVOCATION_ID[:8]}"
            for r in choices.itertuples()
        }
        key = f"compare_{unique_id}"
        if key in st.session_state and st.session_state[key] not in labels:
            del st.session_state[key]
        boundary = st.selectbox(
            "First run after change",
            list(labels),
            index=len(labels) // 2,
            format_func=labels.get,
            key=key,
        )
        summary = comparison(comparable, boundary)
        if not summary.empty:
            st.dataframe(
                summary,
                hide_index=True,
                width="stretch",
                column_config={"Change": st.column_config.NumberColumn(format="percent")},
            )
    else:
        st.caption("At least two completed runs of this workload are needed for comparison.")
    history_table(df, "performance_history")
