"""Performance page - build bottlenecks, recent slowdowns and total model time."""

import json

import streamlit as st

from components import nav, ui
from components.charts import top_models_bar_chart
from components.formatting import (
    format_duration,
    is_missing,
    to_datetime,
    to_local,
)
from config import (
    SLOWDOWN_BASELINE_DAYS,
    SLOWDOWN_MIN_EXTRA_SECONDS,
    SLOWDOWN_MIN_PRIOR_RUNS,
    SLOWDOWN_RATIO,
    SLOWDOWN_RUN_MIN_FLAGGED,
)
from services.jobs_service import job_label, trigger_label
from services.performance_service import (
    chain_impact,
    get_build_models,
    get_model_runtimes,
    get_run_model_edges,
    get_runtime_summary,
    get_slowdowns,
)
from services.runs_service import get_invocations


def render():
    days = nav.days()
    ui.page_header("Performance", f"Investigate a build or compare models across the last {days} days.")
    section = ui.section(["Build bottlenecks", "Latest slowdowns", "Total model time"], "performance")
    if section == "Build bottlenecks":
        _render_build(days)
    elif section == "Latest slowdowns":
        _render_slowdowns(days)
    else:
        _render_totals(days)


def _run_label(row):
    start, end = to_local(row["RUN_STARTED_AT"]), to_local(row["RUN_COMPLETED_AT"])
    label = f"{job_label(row['JOB_TYPE'])} · {trigger_label(row['TRIGGER_TYPE'])}"
    if start is None:
        return f"{label} · Start unavailable"
    if end is None or end < start:
        return f"{label} · Started {start:%d %b %Y %H:%M:%S} UK time"
    mins, seconds = divmod(int((end - start).total_seconds()), 60)
    finish = end.strftime("%H:%M:%S" if start.date() == end.date() else "%d %b %Y %H:%M:%S")
    return f"{label} · {start:%d %b %Y %H:%M:%S} to {finish} UK time · {mins}m {seconds:02d}s"


def _render_build(days):
    runs = get_invocations(days)
    runs = runs[(runs["TARGET_NAME"] == "prod") & (runs["COMMAND"] == "build")
                & runs["RUN_COMPLETED_AT"].notna() & (runs["MODELS_RUN"] > 0)]
    if runs.empty:
        ui.empty_state("No completed production builds in this period")
        return
    jobs = list(runs["JOB_TYPE"].unique())
    left, right = st.columns([1, 3])
    if st.session_state.get("explore_perf_job") not in jobs:
        st.session_state.pop("explore_perf_job", None)
    job = left.selectbox("Workload", jobs, format_func=job_label, index=jobs.index("daily") if "daily" in jobs else 0,
                         key="explore_perf_job")
    choices = runs[runs["JOB_TYPE"] == job].sort_values("RUN_STARTED_AT", ascending=False)
    labels = {row["INVOCATION_ID"]: f"{_run_label(row)} · {row['INVOCATION_ID'][:8]}" for _, row in choices.iterrows()}
    key = "explore_perf_build"
    requested = st.session_state.pop("perf_requested_run", None)
    if requested and requested not in labels:
        st.info("This build is outside the available run list. Showing the latest build for this workload.")
    if st.session_state.get(key) not in labels:
        st.session_state.pop(key, None)
    uid = right.selectbox("Production build", list(labels), format_func=labels.get, key=key)
    run = choices[choices["INVOCATION_ID"] == uid].iloc[0]
    if run["FAIL_COUNT"] or run["TESTS_FAILED"] or run["SKIPPED_COUNT"]:
        st.caption(f"{int(run['FAIL_COUNT'])} build errors · {int(run['TESTS_FAILED'])} failed tests · "
                   f"{int(run['SKIPPED_COUNT'])} skipped. Only completed models are included below.")
    models = get_build_models(uid).copy()
    if models.empty:
        ui.empty_state("No completed models with durations for this build")
        return
    edges = list(get_run_model_edges(uid).itertuples(index=False, name=None))
    durations = models.set_index("UNIQUE_ID")["EXECUTION_TIME"].astype(float).to_dict()
    controls, action = st.columns([4, 1], vertical_alignment="bottom")
    faster = controls.select_slider("What if one model ran faster?", [10, 25, 50, 75], value=25,
                                    format_func=lambda x: f"{x}% less", key="explore_perf_reduction")
    if action.button("Open run", icon=":material/history:", key=f"perf_run_{uid}"):
        nav.open_run(uid)
    length, impact = chain_impact(durations, edges, faster / 100)
    models["EXTRA"] = models["EXECUTION_TIME"] - models["MEDIAN_TIME"]
    comparable = (models["PRIOR_RUNS"] >= SLOWDOWN_MIN_PRIOR_RUNS) & (models["MEDIAN_TIME"] > 0)
    slow = models[comparable & (models["EXTRA"] >= SLOWDOWN_MIN_EXTRA_SECONDS)
                  & (models["EXECUTION_TIME"] >= SLOWDOWN_RATIO * models["MEDIAN_TIME"])].sort_values("EXTRA", ascending=False)
    if length is None:
        st.info("The current dependencies contain a cycle. No chain estimate is available.")
    else:
        _render_chain(models, impact, length, faster, uid)
    st.subheader(f"Slowdowns in this build ({len(slow):,})")
    st.caption(f"Includes models that ran again later. {comparable.sum():,} of {len(models):,} models have a baseline. "
               "Flagged models took at least "
               f"{SLOWDOWN_RATIO:g}× the median and {SLOWDOWN_MIN_EXTRA_SECONDS}s longer. "
               f"This needs {SLOWDOWN_MIN_PRIOR_RUNS} prior successes with the same selection and refresh mode "
               f"in the previous {SLOWDOWN_BASELINE_DAYS} days.")
    if not slow.empty:
        worst = slow.iloc[0]
        st.markdown(f"**{worst['NAME']}** added the most model time among flagged models. "
                    f"It took {worst['EXECUTION_TIME']:.1f}s against a median of {worst['MEDIAN_TIME']:.1f}s.")
        _open_model_table(slow, f"perf_extra_{uid}", {"EXTRA": ui.seconds_column("Extra time"),
                                                      "PRIOR_RUNS": "Prior runs"})


def _open_model_table(rows, key, extra):
    selected = ui.table(rows, key=key, noun="models", height=min(330, 38 + 35 * len(rows)), columns={
        "NAME": st.column_config.TextColumn("Model", width="large"),
        "EXECUTION_TIME": ui.seconds_column("This build"),
        "MEDIAN_TIME": ui.seconds_column("Prior median"),
        **extra,
    })
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])


def _render_chain(models, impact, length, faster, uid):
    rows = models[models["UNIQUE_ID"].isin(impact)].copy()
    rows["STEP"] = rows["UNIQUE_ID"].map({key: n for n, key in enumerate(impact, 1)})
    rows["REDUCTION"] = rows["UNIQUE_ID"].map(impact).round(2)
    rows = rows.sort_values(["REDUCTION", "EXECUTION_TIME"], ascending=False)
    top = rows.iloc[0]
    st.subheader("Which model could shorten the build?")
    if top["REDUCTION"] > 0:
        tied = int(rows["REDUCTION"].eq(top["REDUCTION"]).sum())
        note = f" {tied} models tie for the largest reduction." if tied > 1 else ""
        st.markdown(f"**{top['NAME']}** took {top['EXECUTION_TIME']:.1f}s. Cutting its runtime by {faster}% "
                    f"would shorten the estimated model chain by **{top['REDUCTION']:.1f}s**.{note}")
    else:
        st.write("Other paths are just as long. Speeding up a single model would leave the longest chain unchanged.")
    st.caption(f"Estimated longest chain · {len(rows)} models · {format_duration(length) or '0s'}. "
               "Each row changes one model and recalculates all paths. Another path can take over. "
               "This uses current dependencies and unlimited parallelism, excluding tests, queues and hooks. "
               "These estimates cannot be added together or treated as elapsed time saved.")
    _open_model_table(rows, f"perf_chain_{uid}", {
        "REDUCTION": ui.seconds_column("Shorter chain", help="Estimated reduction if only this model changes"),
        "STEP": st.column_config.NumberColumn("Step", help="Position along the longest model chain"),
    })


def _render_totals(days):
    st.caption("Successful model executions across all jobs. Parallel models contribute separately to total time.")

    summary = get_runtime_summary(days)
    if not summary.empty:
        row = summary.iloc[0]
        # SUM and AVG are NULL (NaN) when the range has no successful runs.
        avg = row["AVG_EXECUTION_TIME"]
        ui.metric_row([
            ("Total model time", format_duration(row["TOTAL_EXECUTION_TIME"]) or "N/A"),
            ("Model runs", f"{int(row['TOTAL_RUNS']):,}"),
            ("Models run", f"{int(row['MODELS_RUN']):,}"),
            ("Avg time per run", "N/A" if is_missing(avg) else f"{avg:.1f}s"),
        ])

    df = get_model_runtimes(days)
    if df.empty:
        ui.empty_state("No model runs found")
        return

    st.subheader("Top 15 by total time")
    st.altair_chart(top_models_bar_chart(df.head(15)))

    st.subheader("All models")
    st.caption("Share of time: the model's total time as a percentage of all model time in the range.")
    df = df.copy()
    df["SHARE"] = df["TOTAL_TIME"] / df["TOTAL_TIME"].sum() * 100
    search = st.text_input("Search", placeholder="Model name", key="perf_search")
    table_df = ui.contains(df, ["NAME", "UNIQUE_ID"], search)
    if table_df.empty:
        ui.empty_state("No models match the search")
        return

    table_df = table_df.copy()
    table_df["TREND"] = table_df["TREND"].map(lambda s: json.loads(s) if isinstance(s, str) else s)
    selected = ui.table(
        table_df,
        key="perf_table",
        height=600,
        noun="models",
        columns={
            "NAME": "Model",
            "SCHEMA_NAME": "Schema",
            "TOTAL_TIME": ui.seconds_column("Total"),
            "SHARE": st.column_config.ProgressColumn(
                "Share of time", format="%.1f%%", min_value=0, max_value=float(df["SHARE"].max()),
            ),
            "AVG_TIME": ui.seconds_column("Avg"),
            "MAX_TIME": ui.seconds_column("Max"),
            "RUN_COUNT": st.column_config.NumberColumn("Runs"),
            "TREND": st.column_config.LineChartColumn(f"Daily avg time ({days}d)", width="medium"),
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])


def _inspect_build(job, invocation_id):
    st.session_state["section_performance"] = "Build bottlenecks"
    st.session_state["explore_perf_job"] = job
    st.session_state["explore_perf_build"] = invocation_id
    st.session_state["perf_requested_run"] = invocation_id


def _render_slowdowns(days: int):
    """Each model appears once, even when it ran in several builds."""
    st.subheader("Models slower on their latest successful run")
    st.caption(
        f"Only the latest successful run per model in the last {days} days counts here. "
        "Use Build bottlenecks to see earlier runs. "
        f"Flagged models took at least {SLOWDOWN_RATIO:g}× their usual time and {SLOWDOWN_MIN_EXTRA_SECONDS}s longer. "
        f"The median uses at least {SLOWDOWN_MIN_PRIOR_RUNS} prior successes with the same target, command, "
        f"selector and refresh mode in the preceding {SLOWDOWN_BASELINE_DAYS} days."
    )
    df = get_slowdowns(days)
    if df.empty:
        ui.empty_state("No models with enough history crossed both slowdown thresholds.", ok=True)
        return

    df = to_datetime(df.copy(), "RUN_STARTED_AT", "RUN_COMPLETED_AT")
    df["JOB"] = df["JOB_TYPE"].map(job_label)
    for invocation_id, group in df.sort_values("RUN_STARTED_AT", ascending=False).groupby("INVOCATION_ID", sort=False):
        if len(group) < SLOWDOWN_RUN_MIN_FLAGGED:
            continue
        worst = group.loc[group["EXTRA_TIME"].idxmax()]
        with st.container(border=True):
            text, action = st.columns([5, 1], vertical_alignment="center")
            text.markdown(f"**{_run_label(worst)}**")
            text.write(f"{len(group):,} models last succeeded in this run and crossed both thresholds. "
                       f"The median slowdown was {group['RATIO'].median():.1f}×. "
                       f"{worst['NAME']} had the biggest increase (+{worst['EXTRA_TIME']:.1f}s).")
            text.caption(f"Target {worst['TARGET_NAME']} · {int(worst['RUN_MODELS']):,} successful models · "
                         f"Invocation {invocation_id}")
            if worst["TARGET_NAME"] == "prod" and worst["COMMAND"] == "build":
                action.button("Find bottlenecks", key=f"bottlenecks_{invocation_id}",
                              on_click=_inspect_build, args=(worst["JOB_TYPE"], invocation_id))
            if action.button("Open run", key=f"slowdown_run_{invocation_id}", icon=":material/history:"):
                nav.open_run(invocation_id)

    selected = ui.table(
        df,
        key="slowdowns_table",
        height=min(400, 38 + 35 * len(df)),
        noun="slowdowns",
        columns={
            "NAME": st.column_config.TextColumn("Model", width="large"),
            "SCHEMA_NAME": "Schema",
            "JOB": "Job",
            "LATEST_TIME": ui.seconds_column("Latest"),
            "MEDIAN_TIME": ui.seconds_column("Median"),
            "RATIO": st.column_config.NumberColumn("Ratio", format="%.1fx"),
            "EXTRA_TIME": st.column_config.NumberColumn("Extra", format="+%.0f s"),
            "PRIOR_RUNS": st.column_config.NumberColumn("Prior runs"),
            "RUN_STARTED_AT": ui.datetime_column("Job started (UK)"),
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])
