"""Compute attributed to production dbt statements."""

import pandas as pd
import streamlit as st

from components import nav, ui
from components.formatting import format_timestamp
from services import compute_service as service
from services.jobs_service import job_label

COVERAGE = (
    "Only uniquely matched production statements are included. Credits can arrive later than query history. "
    "Blank credits mean no attribution. Totals exclude idle compute and can be incomplete."
)


def metrics():
    return {
        "CREDITS": st.column_config.NumberColumn("Credits", format="%.5f"),
        "SCAN_GB": st.column_config.NumberColumn("Scanned GB", format="%.2f"),
        "LOCAL_GB": st.column_config.NumberColumn("Local spill GB", format="%.2f"),
        "REMOTE_GB": st.column_config.NumberColumn("Remote spill GB", format="%.2f"),
        "QUEUE_S": ui.seconds_column("Queued"),
        "COMPUTE_S": ui.seconds_column("SQL time"),
        "ATTRIBUTED": st.column_config.NumberColumn("Attributed", help="Statements with credit data"),
        "STATEMENTS": "Statements",
    }


def render():
    days = nav.days()
    ui.page_header("Compute", f"Production models and tests over {days} days. {COVERAGE}")
    section = ui.section(
        ["Models", "Tests", "Warehouse sizes", "Repeated view reads", "Unchanged inputs"], "compute"
    )
    if section == "Unchanged inputs":
        _unchanged(days)
        return
    reads = section == "Repeated view reads"
    warehouse = section == "Warehouse sizes"
    with st.spinner("Loading Snowflake query metrics..."):
        df = service.repeated_reads(days) if reads else service.compute_summary(days, warehouse)
    if df is None:
        st.info("Compute metrics require an engineering role and a configured viewer connection.")
        return
    df = df.copy()
    if not df.empty:
        st.caption(f"Snapshot refreshed {format_timestamp(df['REFRESHED_AT'].max())} UK time · every three hours")
    if reads:
        st.caption(
            "Direct SQL references to current staging and modelling views. A statement can read several views. "
            "Scanned GB covers the whole statement and can overlap between views."
        )
        columns = {
            "BUILDS": "Builds",
            "REPEATED": "Builds with repeat reads",
            "MAX_CONSUMERS": "Peak consumers",
            "READS": "Statements",
            "SCAN_GB": metrics()["SCAN_GB"],
        }
    else:
        if not warehouse:
            prefix = "test." if section == "Tests" else "model."
            df = df[df["UNIQUE_ID"].str.startswith(prefix)].copy()
        df["JOB"] = df["JOB_TYPE"].map(job_label)
        jobs = ["All jobs"] + sorted(df["JOB"].unique())
        if st.session_state.get("explore_compute_job", "All jobs") not in jobs:
            del st.session_state["explore_compute_job"]
        job = st.selectbox("Job", jobs, key="explore_compute_job")
        if job != "All jobs":
            df = df[df["JOB"] == job]
        columns = {"JOB": "Job", "BUILDS": "Invocations", **metrics()}
    if not warehouse:
        df = df.copy()
        df["NAME"] = df["UNIQUE_ID"].str.split(".").str[2]
        df.loc[df["REMOVED"], "NAME"] += " (removed)"
        df = ui.contains(df, ["UNIQUE_ID"], st.text_input("Search", key="explore_compute_search"))
    if df.empty:
        ui.empty_state("No matching statements")
        return
    if not reads:
        total = df["CREDITS"].sum(min_count=1)
        if total > 0:
            df["SHARE"] = df["CREDITS"] / total
            columns = {
                "SHARE": st.column_config.ProgressColumn(
                    "Share",
                    format="percent",
                    min_value=0,
                    max_value=1,
                    help="Share of attributed credits in the filtered results",
                ),
                **columns,
            }
        ui.metric_row(
            [
                ("Attributed credits", f"{total:,.3f}" if pd.notna(total) else "N/A"),
                ("Scanned GB", f"{df['SCAN_GB'].sum():,.1f}"),
                ("Remote spill GB", f"{df['REMOTE_GB'].sum():,.1f}"),
                ("Statements with credits", f"{df['ATTRIBUTED'].sum():,} / {df['STATEMENTS'].sum():,}"),
            ]
        )
    if warehouse:
        frame, config = ui.display_frame(df, {"WAREHOUSE_SIZE": "Size", **columns})
        st.dataframe(frame, column_config=config, hide_index=True, width="stretch")
        return
    selected = ui.table(
        df,
        key=f"compute_{section}",
        height=560,
        noun="results",
        columns={"NAME": "Test" if section == "Tests" else "Model", **columns},
    )
    if selected is not None:
        (nav.open_test if section == "Tests" else nav.open_model)(selected["UNIQUE_ID"])


def _unchanged(days):
    st.caption(
        "Daily staging builds where current source metadata predates the previous successful build. "
        "Code and time-dependent logic can still require a rebuild. These are candidates for review."
    )
    df = service.unchanged_inputs(days)
    if df is None:
        st.info("The source freshness snapshot is unavailable.")
        return
    if df.empty:
        ui.empty_state("No candidates with complete, recent source metadata")
        return
    selected = ui.table(
        df,
        key="unchanged",
        noun="candidates",
        columns={
            "NAME": "Model",
            "DAILY_BUILDS": "Daily builds",
            "UNCHANGED": "Unchanged inputs",
            "SECONDS": ui.seconds_column("Time on unchanged inputs"),
            "INPUTS": "Inputs",
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])
