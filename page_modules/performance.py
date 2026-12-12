"""Performance page - build bottlenecks, recent slowdowns and total model time."""

import json

import streamlit as st

from components import nav, ui
from components.charts import path_comparison_chart, top_models_bar_chart
from components.formatting import (
    elapsed_label,
    format_duration,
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
    get_slowdowns,
)
from services.runs_service import get_invocations


def render():
    days = nav.days()
    ui.page_header("Performance", f"Model performance across the last {days} days.")
    section = ui.section(["Overview", "Build bottlenecks"], "performance_view")
    if section == "Build bottlenecks":
        _render_build(days)
    else:
        _render_overview(days)


def _run_label(row):
    start, end = to_local(row["RUN_STARTED_AT"]), to_local(row["RUN_COMPLETED_AT"])
    label = f"{job_label(row['JOB_TYPE'])} · {trigger_label(row['TRIGGER_TYPE'])}"
    if start is None:
        return f"{label} · Start unavailable"
    if end is None or end < start:
        return f"{label} · Started {start:%d %b %Y %H:%M:%S} UK time"
    elapsed = elapsed_label(int((end - start).total_seconds()))
    finish = end.strftime("%H:%M:%S" if start.date() == end.date() else "%d %b %Y %H:%M:%S")
    return f"{label} · {start:%d %b %Y %H:%M:%S} to {finish} UK time · {elapsed}"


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
    key = f"explore_perf_build_{job}"
    requested = st.session_state.pop("perf_requested_run", None)
    if requested and requested not in labels:
        st.info("This build is outside the available run list. Showing the latest build for this workload.")
    if requested or st.session_state.get("_perf_workload") != job or st.session_state.get(key) not in labels:
        st.session_state[key] = requested if requested in labels else next(iter(labels))
    st.session_state["_perf_workload"] = job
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
    faster = controls.select_slider("What if one model ran faster?", [5, 10, 25, 50, 75], value=25,
                                    format_func=lambda x: f"{x}% less", key="explore_perf_reduction")
    if action.button("Open run", icon=":material/history:", key=f"perf_run_{uid}"):
        nav.open_run(uid)
    length, impact, limits = chain_impact(durations, edges, faster / 100)
    models["EXTRA"] = models["EXECUTION_TIME"] - models["MEDIAN_TIME"]
    comparable = (models["PRIOR_RUNS"] >= SLOWDOWN_MIN_PRIOR_RUNS) & (models["MEDIAN_TIME"] > 0)
    slow = models[comparable & (models["EXTRA"] >= SLOWDOWN_MIN_EXTRA_SECONDS)
                  & (models["EXECUTION_TIME"] >= SLOWDOWN_RATIO * models["MEDIAN_TIME"])].sort_values("EXTRA", ascending=False)
    if length is None:
        st.info("The current dependencies contain a cycle. No chain estimate is available.")
    else:
        _render_chain(models, impact, limits, length, faster, uid)
    st.subheader(f"Slowdowns in this build ({len(slow):,})")
    st.caption(f"Includes models that ran again later. {comparable.sum():,} of {len(models):,} models have a baseline. "
               "Flagged models took at least "
               f"{SLOWDOWN_RATIO:g}× the median and {SLOWDOWN_MIN_EXTRA_SECONDS}s longer. "
               f"This needs {SLOWDOWN_MIN_PRIOR_RUNS} prior successes with the same selection and refresh mode "
               f"in the previous {SLOWDOWN_BASELINE_DAYS} days.")
    if not slow.empty:
        worst = slow.iloc[0]
        st.markdown(f"**{worst['NAME']}** added the most model time among flagged models. "
                    f"It took {elapsed_label(worst['EXECUTION_TIME'])} against a median of {elapsed_label(worst['MEDIAN_TIME'])}.")
        _open_model_table(slow, f"perf_extra_{uid}", {"EXTRA": st.column_config.NumberColumn("Extra time"),
                                                      "PRIOR_RUNS": "Prior runs"})


def _open_model_table(rows, key, extra):
    durations = [col for col in ("EXECUTION_TIME", "MEDIAN_TIME", "EXTRA", "SAVED", "REDUCTION") if col in rows]
    selected = ui.table(rows, key=key, noun="models", height=min(330, 38 + 35 * len(rows)), durations=durations, columns={
        "NAME": st.column_config.TextColumn("Model", width="large"),
        "EXECUTION_TIME": st.column_config.NumberColumn("This build"),
        "MEDIAN_TIME": st.column_config.NumberColumn("Prior median"),
        **extra,
    })
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])


def _render_chain(models, impact, limits, length, faster, uid):
    rows = models[models["UNIQUE_ID"].isin(impact)].copy()
    rows["STEP"] = rows["UNIQUE_ID"].map({key: n for n, key in enumerate(impact, 1)})
    rows["REDUCTION"] = rows["UNIQUE_ID"].map(impact)
    rows["SAVED"] = rows["EXECUTION_TIME"] * faster / 100
    rows["ESTIMATED"] = rows["EXECUTION_TIME"] - rows["SAVED"]
    rows = rows.sort_values(["REDUCTION", "EXECUTION_TIME"], ascending=False)
    top = rows.iloc[0]
    st.subheader("Which model could shorten the build?")
    st.markdown(f"**{top['NAME']}** · {faster}% less runtime")
    ui.metric_row([
        ("Recorded runtime", elapsed_label(top["EXECUTION_TIME"])),
        ("Estimated runtime", elapsed_label(top["ESTIMATED"])),
        ("Model time saved", elapsed_label(top["SAVED"])),
        ("Estimated chain reduction", elapsed_label(top["REDUCTION"])),
    ])
    if top["UNIQUE_ID"] in limits:
        st.write(f"The build needs every path to finish. Cutting this model's runtime brings its path down "
                 f"to {elapsed_label(length - top['SAVED'])}. Another path still takes "
                 f"{elapsed_label(length - top['REDUCTION'])}, so it sets the new finish time.")
    tied = int(rows["REDUCTION"].round(1).eq(round(float(top["REDUCTION"]), 1)).sum())
    if tied > 1:
        st.caption(f"{tied} models give the same estimated reduction at this setting.")
    if st.toggle("Compare paths", key="explore_perf_compare"):
        _compare_paths(models, rows, limits, length, faster, uid)
    st.caption(f"Estimated longest chain · {len(rows)} models · {elapsed_label(length)}. "
               "Each row changes one model and recalculates all paths. Another path can take over. "
               "This uses current dependencies and unlimited parallelism, excluding tests, queues and hooks. "
               "These estimates cannot be added together or treated as elapsed time saved.")
    _open_model_table(rows, f"perf_chain_{uid}", {
        "SAVED": st.column_config.NumberColumn("Model time saved"),
        "REDUCTION": st.column_config.NumberColumn("Shorter chain", help="Estimated reduction if only this model changes"),
        "STEP": st.column_config.NumberColumn("Step", help="Position along the longest model chain"),
    })


def _compare_paths(models, rows, limits, length, faster, uid):
    names = models.set_index("UNIQUE_ID")["NAME"].to_dict()
    times = models.set_index("UNIQUE_ID")["EXECUTION_TIME"].astype(float).to_dict()
    original = rows.sort_values("STEP")["UNIQUE_ID"].tolist()
    with st.container(border=True):
        chosen = st.selectbox("Model to speed up", rows["UNIQUE_ID"].tolist(),
                              format_func=names.get, key=f"perf_compare_{uid}")
        other = limits.get(chosen, [])
        after = length - times[chosen] * faster / 100
        finish = length - rows.loc[rows["UNIQUE_ID"] == chosen, "REDUCTION"].iloc[0]
        st.markdown(f"**{names[chosen]}** · {faster}% less runtime · estimated finish moves "
                    f"from **{elapsed_label(length)}** to **{elapsed_label(finish)}**.")
        if other:
            shared = set(original).intersection(other)
            overlap = (f"The two paths share {len(shared)} model{'s' if len(shared) != 1 else ''}."
                       if shared else "The two paths have no models in common.")
            st.write(f"{overlap} The other path finishes {elapsed_label(finish - after)} after the shortened one. "
                     "The dashed line marks the new finish.")
        else:
            st.write("This path still finishes last. The full model saving carries through to the estimate.")
        st.altair_chart(path_comparison_chart(original, other, chosen, faster, names, times))
        st.caption("Each block is a model. Hover for its name and duration. Times start at zero and assume "
                   "all models can start as soon as their dependencies finish.")
        with st.expander("Models in dependency order"):
            paths = [("Original path", original)]
            if other:
                paths.append(("Other path", other))
            for col, (title, path) in zip(st.columns(len(paths)), paths):
                col.markdown(f"**{title}**")
                for step, model in enumerate(path, 1):
                    label = f"{step}. {names[model]} · {elapsed_label(times[model])}"
                    col.write(f"**{label}**" if model == chosen else label)


def _render_overview(days):
    df = get_model_runtimes(days)
    if df.empty:
        ui.empty_state("No successful model runs in this period")
        return

    total = df["TOTAL_TIME"].sum()
    timed = df["TIMED_RUNS"].sum()
    ui.metric_row([
        ("Total model time", format_duration(total) or "N/A",
         {"help": "Successful runs across all jobs. Parallel models contribute separately."}),
        ("Model runs", f"{int(df['RUN_COUNT'].sum()):,}"),
        ("Models run", f"{len(df):,}"),
        ("Avg time per run", elapsed_label(total / timed) if timed else "N/A"),
    ])
    _render_slowdowns(days)

    st.subheader("Top 15 by total time")
    st.altair_chart(top_models_bar_chart(df.head(15)))

    st.subheader("All models")
    st.caption("Share of time: the model's total time as a percentage of all model time in the range.")
    df = df.copy()
    df["SHARE"] = df["TOTAL_TIME"] / total * 100 if total else 0.0
    search = st.text_input("Search", placeholder="Model name", key="explore_perf_search")
    table_df = ui.contains(df, ["NAME", "UNIQUE_ID"], search)
    if table_df.empty:
        ui.empty_state("No models match the search")
        return

    table_df = table_df.copy()
    table_df["TOTAL_MINUTES"] = table_df["TOTAL_TIME"] / 60
    table_df["TREND"] = table_df["TREND"].map(lambda s: json.loads(s) if isinstance(s, str) else s)
    selected = ui.table(
        table_df,
        key="perf_table",
        height=600,
        noun="models",
        columns={
            "NAME": st.column_config.TextColumn("Model", width="large"),
            "SCHEMA_NAME": "Schema",
            "TOTAL_MINUTES": st.column_config.NumberColumn("Total", format="%.2f min"),
            "SHARE": st.column_config.ProgressColumn(
                "Share of time", format="%.1f%%", min_value=0, max_value=float(df["SHARE"].max()) or 100,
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
    st.session_state["section_performance_view"] = "Build bottlenecks"
    st.session_state["explore_perf_job"] = job
    st.session_state["perf_requested_run"] = invocation_id


def _render_slowdowns(days: int):
    """Each model appears once, even when it ran in several builds."""
    df = get_slowdowns(days)
    st.subheader(f"Slowdowns ({len(df):,})", help=(
        f"The median uses at least {SLOWDOWN_MIN_PRIOR_RUNS} prior successes with the same target, command, "
        f"selector and refresh mode in the preceding {SLOWDOWN_BASELINE_DAYS} days."
    ))
    st.caption(f"Latest successful run per model · at least {SLOWDOWN_RATIO:g}× the usual runtime "
               f"and {SLOWDOWN_MIN_EXTRA_SECONDS}s above the median.")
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
                       f"{worst['NAME']} had the biggest increase (+{elapsed_label(worst['EXTRA_TIME'])}).")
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
        height=min(213, 38 + 35 * len(df)),
        noun="slowdowns",
        durations=("LATEST_TIME", "MEDIAN_TIME", "EXTRA_TIME"),
        columns={
            "NAME": st.column_config.TextColumn("Model", width="large"),
            "SCHEMA_NAME": "Schema",
            "JOB": "Job",
            "LATEST_TIME": st.column_config.NumberColumn("Latest"),
            "MEDIAN_TIME": st.column_config.NumberColumn("Median"),
            "RATIO": st.column_config.NumberColumn("Ratio", format="%.1fx"),
            "EXTRA_TIME": st.column_config.NumberColumn("Extra"),
            "PRIOR_RUNS": st.column_config.NumberColumn("Prior runs"),
            "RUN_STARTED_AT": ui.datetime_column("Job started (UK)"),
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])
