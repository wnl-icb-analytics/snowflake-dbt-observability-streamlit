"""Compute attributed to production dbt statements."""

import pandas as pd
import streamlit as st

from components import nav, ui
from components.formatting import (
    duration_clock,
    elapsed_label,
    format_timestamp,
    to_datetime,
)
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
        "QUEUE_S": st.column_config.NumberColumn("Queued"),
        "COMPUTE_S": st.column_config.NumberColumn("SQL time"),
        "ATTRIBUTED": st.column_config.NumberColumn("Attributed", help="Statements with credit data"),
        "STATEMENTS": "Statements",
    }


def render():
    days = nav.days()
    ui.page_header("Compute", f"Production models and tests over {days} days.")
    if st.session_state.get("section_compute") == "Unchanged inputs":
        st.session_state["section_compute"] = "Rebuilds to review"
    section = ui.section(
        ["Models", "Tests", "Warehouse sizes", "Repeated view reads", "Rebuilds to review"], "compute"
    )
    if section == "Rebuilds to review":
        _unchanged(days)
        return
    reads = section == "Repeated view reads"
    warehouse = section == "Warehouse sizes"
    with st.spinner("Loading Snowflake query metrics..."):
        if warehouse:
            df = service.warehouse_runs(days)
        elif reads:
            df = service.repeated_reads(days)
        else:
            df = service.compute_summary(days)
    if df is None:
        st.info("Compute metrics require an engineering role and a configured viewer connection.")
        return
    df = df.copy()
    if not df.empty:
        st.caption(f"Snapshot refreshed {format_timestamp(df['REFRESHED_AT'].max())} UK time · every three hours")
    if reads:
        st.subheader("Which views do several statements read in the same build?")
        st.write("Each statement that scans data and references the view after the first counts as a repeat read. "
                 "A frequently read view can still be cheap to run.")
        st.caption(
            "GB covers whole statements. We separate model and test runs that reference one tracked view "
            "from those referencing several. Both can also read tables. Shared scans can appear on several rows. "
            "Check the query profile before deciding to materialise a view."
        )
        columns = {
            "REPEAT_READS": st.column_config.NumberColumn("Repeat reads"),
            "STATEMENTS": st.column_config.NumberColumn("Statements"),
            "BUILDS": st.column_config.NumberColumn("Builds"),
            "REPEATED": st.column_config.NumberColumn("Builds with repeats"),
            "MAX_CONSUMERS": st.column_config.NumberColumn(
                "Peak consumers", help="Most distinct models and tests referencing the view in a single build."
            ),
            "SINGLE_GB": st.column_config.NumberColumn("One tracked view (GB)", format="%.2f"),
            "SHARED_GB": st.column_config.NumberColumn("Several views (GB)", format="%.2f"),
            "SHARED_SHARE": st.column_config.ProgressColumn(
                "Shared scans", format="percent", min_value=0, max_value=1,
                help="Share of scanned bytes from consumers that also referenced other tracked staging or modelling views.",
            ),
        }
    else:
        st.caption(COVERAGE)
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
        if not warehouse and total > 0:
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
        _warehouse_sizes(df)
        return
    if not reads:
        # These tables can exceed the pandas Styler cell limit.
        st.caption("Queued and SQL time are cumulative across statements, shown as hours:minutes:seconds.")
        df = df.copy()
        for key, label in (("QUEUE_S", "Queued"), ("COMPUTE_S", "SQL time")):
            df[key] = duration_clock(df[key])
            columns[key] = st.column_config.TextColumn(label, help="Hours, minutes and seconds")
    selected = ui.table(
        df,
        key=f"compute_{section}",
        height=560,
        noun="results",
        columns={"NAME": st.column_config.TextColumn(
            "View" if reads else "Test" if section == "Tests" else "Model", width="large"
        ), **columns},
    )
    if selected is not None:
        (nav.open_test if section == "Tests" else nav.open_model)(selected["UNIQUE_ID"])


def _warehouse_sizes(df):
    st.subheader("Would a different warehouse size help?")
    runs = df.loc[(df["SIZE_COUNT"] == 1) & (df["ELAPSED_S"] >= 0)].copy()
    if runs.empty:
        st.info("No completed runs used a single observed size. Spend totals still include mixed runs.")
    else:
        sizes = runs["WAREHOUSE_SIZE"].unique()
        matched = runs.groupby(["JOB", "SELECTION_ID"])["WAREHOUSE_SIZE"].nunique()
        if len(sizes) == 1:
            st.write(f"Only **{sizes[0]}** has single-size runs here. Test the same workload on another size "
                     "and compare elapsed time and credits per run.")
        elif not matched.gt(1).any():
            st.write("No job ran the same selection and refresh mode on two different sizes.")
        else:
            st.write("Compare one selection at a time. Check that data volume and concurrent work were similar.")
            choices = matched[matched > 1].index.tolist()
            selection = st.selectbox("Selections seen on multiple sizes", choices,
                                     format_func=lambda pair: f"{pair[0]} · {pair[1]}")
            runs = runs[(runs["JOB"] == selection[0]) & (runs["SELECTION_ID"] == selection[1])].copy()
        runs["FULL_CREDITS"] = runs["CREDITS"].where(runs["ATTRIBUTED"] == runs["STATEMENTS"])
        runs["AVG_WAIT"] = runs["QUEUE_S"] / runs["STATEMENTS"].replace(0, float("nan"))
        summary = runs.groupby(["JOB", "WAREHOUSE_SIZE"], as_index=False).agg(
            RUNS=("INVOCATION_ID", "size"), ELAPSED_S=("ELAPSED_S", "median"),
            CREDITS=("FULL_CREDITS", "median"), AVG_WAIT=("AVG_WAIT", "median"),
            LOCAL_GB=("LOCAL_GB", "median"), REMOTE_GB=("REMOTE_GB", "median"),
            SELECTIONS=("SELECTION_ID", "nunique"),
        )
        st.caption("Medians per completed run using one observed size. Elapsed time covers the whole dbt run. "
                   "Credits require attribution for every matched statement. Multiple selections can vary in scope.")
        frame, config = ui.display_frame(summary, {
            "JOB": "Job", "WAREHOUSE_SIZE": "Size", "RUNS": st.column_config.NumberColumn("Runs"),
            "ELAPSED_S": st.column_config.NumberColumn("Elapsed"),
            "CREDITS": st.column_config.NumberColumn("Credits", format="%.3f"),
            "AVG_WAIT": st.column_config.NumberColumn("Wait per statement", format="%.2f s",
                help="Median of each run's total queue time divided by its matched statement count."),
            "LOCAL_GB": st.column_config.NumberColumn("Local spill GB", format="%.2f"),
            "REMOTE_GB": st.column_config.NumberColumn("Remote spill GB", format="%.2f"),
            "SELECTIONS": st.column_config.NumberColumn("Selections",
                help="Distinct combinations of command, selection, YAML selector and full refresh mode."),
        }, durations=("ELAPSED_S",))
        st.dataframe(frame, column_config=config, hide_index=True, width="stretch")
    st.caption("Long waits can mean too many statements running together. Check concurrency and warehouse startup. "
               "If the same queries repeatedly spill to remote storage, inspect their query profiles.")
    with st.expander("Totals by job and size, including mixed runs"):
        st.caption("Queued time includes overload, provisioning and repairs. Both queued and SQL time add up "
                   "parallel statements, so they can exceed the elapsed time of a build.")
        grouped = df.groupby(["JOB", "WAREHOUSE_SIZE"])
        totals = grouped[list(metrics())].sum(min_count=1)
        totals["RUNS"] = grouped.size()
        totals = totals.reset_index().sort_values("CREDITS", ascending=False)
        total = totals["CREDITS"].sum()
        totals["SHARE"] = totals["CREDITS"] / total if total > 0 else float("nan")
        frame, config = ui.display_frame(totals, {
            "JOB": "Job", "WAREHOUSE_SIZE": "Size", "RUNS": st.column_config.NumberColumn("Runs"),
            "SHARE": st.column_config.ProgressColumn("Credit share", format="percent", min_value=0, max_value=1),
            **metrics(),
        }, durations=("QUEUE_S", "COMPUTE_S"))
        st.dataframe(frame, column_config=config, hide_index=True, width="stretch")


def _unchanged(days):
    st.subheader("Which staging tables did dbt rebuild without a recorded source change?")
    st.write("A build is flagged when every source table was last modified before the previous "
             "successful build of that model. This check uses the latest source snapshot.")
    df = service.unchanged_inputs(days)
    if df is None:
        st.info("The source freshness snapshot is unavailable.")
        return
    if df.empty:
        ui.empty_state("No candidates with complete, recent source metadata")
        return
    df = to_datetime(df.copy(), "LAST_INPUT_CHANGE_UTC")
    top = df.iloc[0]
    source_count = int(top["INPUTS"])
    sources = "1 source table" if source_count == 1 else f"{source_count} source tables"
    duration = "Runtime unavailable."
    if pd.notna(top["SECONDS"]):
        duration = f"Total flagged runtime was **{elapsed_label(top['SECONDS'])}**."
    st.markdown(
        f"**{top['NAME']}** · {int(top['UNCHANGED'])} of {int(top['DAILY_BUILDS'])} daily builds flagged "
        f"across {sources}. {duration}"
    )
    st.caption("Model time is cumulative. Check for code changes and date-dependent logic before skipping a rebuild. "
               "The snapshot alone cannot establish that the output would be identical.")
    selected = ui.table(
        df,
        key="unchanged",
        noun="candidates",
        durations=("SECONDS",),
        columns={
            "NAME": st.column_config.TextColumn("Model", width="large"),
            "DAILY_BUILDS": "Daily builds",
            "UNCHANGED": "Flagged builds",
            "SECONDS": st.column_config.NumberColumn("Flagged model time"),
            "INPUTS": "Source tables",
            "LAST_INPUT_CHANGE_UTC": ui.datetime_column("Last source change (UK)"),
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])
