"""Home page - what is failing, warning, stale, losing rows or skipped now,
then the latest build and recent runs.

Open issues come from the latest result of every node and test in the current
manifest, across all runs (services/health_service.py), so this page owns the
"what is failing now" counts.
"""

import pandas as pd
import streamlit as st

from components import nav, ui
from components.formatting import (
    format_duration,
    format_hours,
    format_relative_time,
    format_timestamp,
    format_when,
    is_missing,
    issue_status,
    to_datetime,
    truncate,
    warning_age,
)
from components.issue_cards import (
    describe_test_warning,
    render_model_error_card,
    render_test_issue_card,
    where_it_broke,
)
from config import (
    JOB_SCHEDULES,
    ROW_DROP_PCT,
    STALE_GAP_MULTIPLIER,
    STALE_LOOKBACK_DAYS,
    STALE_MIN_AGE_HOURS,
    STALE_MIN_BUILDS,
)
from page_modules.runs import compile_show_control, runs_table
from services.alerts_service import (
    get_downstream_model_counts,
    get_downstream_skips,
    get_latest_build_summary,
    get_latest_build_test_results,
    get_latest_run_issues,
)
from services.health_service import (
    get_node_issues,
    get_row_count_drops,
    get_stale_outputs,
    get_test_issues,
)
from services.jobs_service import job_label, job_report
from services.metrics_service import (
    get_last_run_time,
    get_project_totals,
    get_recent_runs,
)

FAILING = ("fail", "error")


def _plural(n: int, noun: str) -> str:
    return f"{n:,} {noun}" + ("" if n == 1 else "s")


def _node_phrase(nodes: pd.DataFrame) -> str:
    """'3 models, 1 seed' from a node issues frame."""
    counts = nodes["RESOURCE_TYPE"].value_counts()
    return ", ".join(_plural(int(counts[t]), t) for t in ("model", "seed", "snapshot") if t in counts)


def _downstream_counts(unique_ids) -> dict:
    """unique_id -> number of models that depend on it (transitively)."""
    ids = [str(u) for u in unique_ids if not is_missing(u)]
    if not ids:
        return {}
    df = get_downstream_model_counts(ids)
    return {r["UNIQUE_ID"]: int(r["DOWNSTREAM_COUNT"]) for _, r in df.iterrows()}


def _skipped_since(row) -> str:
    """Note for an issue whose latest result is a skip."""
    if row.get("LATEST_STATUS") == "skipped":
        return f"Skipped in later runs, latest {format_when(row.get('LATEST_AT'))}"
    return ""


# --- banner and metrics -------------------------------------------------------

def _render_banner(failing_nodes, failing_tests, warnings, stale, drops):
    """Red when anything fails; amber for warnings, stale outputs or row-count
    drops only; green otherwise."""
    failing = [p for p in (_node_phrase(failing_nodes) if len(failing_nodes) else "",
                           _plural(len(failing_tests), "test") if len(failing_tests) else "") if p]
    amber = [p for p in (
        _plural(warnings, "warning") if warnings else "",
        _plural(stale, "overdue build") if stale else "",
        _plural(drops, "row-count drop") if drops else "",
    ) if p]
    if failing:
        text = f"**Failing: {' and '.join(failing)}**" + (f" · {' · '.join(amber)}" if amber else "")
        st.error(text, icon=":material/error:")
    elif amber:
        st.warning(f"**Nothing failing** · {' · '.join(amber)}", icon=":material/warning:")
    else:
        st.success("**Healthy** · nothing failing, warning, stale or dropping rows", icon=":material/check_circle:")


# --- open issue sections ------------------------------------------------------

def _render_failing(failing_nodes: pd.DataFrame, failing_tests: pd.DataFrame, days: int):
    st.subheader(f"Failing ({len(failing_nodes) + len(failing_tests):,})")
    st.caption(
        "Models, seeds, snapshots and tests whose latest non-skipped result is fail or error, "
        "across all runs. A later skip does not clear a failure. "
        "Broke = the first failing run of the current streak."
    )

    if not failing_nodes.empty:
        impact = _downstream_counts(failing_nodes["UNIQUE_ID"])
        ordered = failing_nodes.sort_values("UNIQUE_ID", key=lambda ids: ids.map(impact).fillna(0), ascending=False)
        for _, row in ordered.iterrows():
            uid = str(row["UNIQUE_ID"])
            meta = " · ".join(p for p in [
                row["RESOURCE_TYPE"],
                issue_status(row["STATUS"]),
                f"{int(row['FAILURES_IN_RANGE'] or 0)} failures in {days}d",
                f"last failed {format_relative_time(row['LAST_REAL_AT'])}",
                _skipped_since(row),
            ] if p)
            render_model_error_card(
                object_name=row["NAME"],
                message=row.get("MESSAGE"),
                unique_id=uid,
                meta_line=meta,
                key_prefix="open",
                downstream_total=impact.get(uid),
                broke=where_it_broke(row),
                broke_invocation_id=row.get("STREAK_INVOCATION_ID"),
                resource_type=row["RESOURCE_TYPE"],
            )

    for _, row in failing_tests.iterrows():
        note = " · ".join(p for p in [
            f"{int(row['FAILURES_IN_RANGE'] or 0)} failures in {days}d",
            _skipped_since(row),
        ] if p)
        render_test_issue_card(
            row,
            key_prefix="open_test",
            note=note,
            broke=where_it_broke(row),
            broke_invocation_id=row.get("STREAK_INVOCATION_ID"),
        )


def _issue_table(nodes: pd.DataFrame, tests: pd.DataFrame) -> pd.DataFrame:
    """Nodes and tests in one frame for a selectable table."""
    frames = []
    if not tests.empty:
        frames.append(pd.DataFrame({
            "KIND": "test",
            "NAME": tests["TEST_NAME"],
            "MODEL": tests["TABLE_NAME"],
            "ID": tests["TEST_UNIQUE_ID"],
            "SINCE": tests["STREAK_STARTED_AT"],
            "LATEST_AT": tests["LATEST_AT"],
            "LAST_REAL_AT": tests["LAST_REAL_AT"],
        }))
    if not nodes.empty:
        frames.append(pd.DataFrame({
            "KIND": nodes["RESOURCE_TYPE"],
            "NAME": nodes["NAME"],
            "MODEL": "",
            "ID": nodes["UNIQUE_ID"],
            "SINCE": nodes["STREAK_STARTED_AT"],
            "LATEST_AT": nodes["LATEST_AT"],
            "LAST_REAL_AT": nodes["LAST_REAL_AT"],
        }))
    df = pd.concat(frames, ignore_index=True)
    return to_datetime(df, "SINCE", "LATEST_AT", "LAST_REAL_AT")


def _open_selected(selected):
    if selected is None:
        return
    if selected["KIND"] == "test":
        nav.open_test(selected["ID"])
    else:
        nav.open_model(selected["ID"])


def _warning_change(row, cutoff):
    if pd.notna(row["SINCE"]) and row["SINCE"] >= cutoff:
        return "New"
    if pd.notna(row["LAST_REAL_AT"]) and row["LAST_REAL_AT"] < cutoff:
        return "Not rerun"
    if any(is_missing(row[key]) for key in ("SINCE", "LAST_REAL_AT", "COUNT", "PRIOR_COUNT")):
        return "No comparison"
    if row["COUNT"] == row["PRIOR_COUNT"]:
        return "Unchanged"
    return "Higher" if row["COUNT"] > row["PRIOR_COUNT"] else "Lower"


def _warning_table(warn_nodes: pd.DataFrame, warn_tests: pd.DataFrame, cutoff):
    df = _issue_table(warn_nodes, warn_tests)
    details = {}
    for _, row in warn_tests.iterrows():
        count = row["FAILURES"] if not is_missing(row["FAILURES"]) else row["FAILED_ROW_COUNT"]
        details[row["TEST_UNIQUE_ID"]] = (*describe_test_warning(row, count), count, row.get("PRIOR_COUNT"))
    for _, row in warn_nodes.iterrows():
        message = row.get("MESSAGE")
        if is_missing(message) or str(message).strip().lower() in ("", "warn", "warning"):
            message = "Built with a warning. dbt supplied no further detail."
        details[row["UNIQUE_ID"]] = ("", message, None, None)
    df[["FIELD", "FINDING", "COUNT", "PRIOR_COUNT"]] = pd.DataFrame(df["ID"].map(details).tolist(), index=df.index)
    df["MODEL"] = df["MODEL"].where(df["KIND"] == "test", df["NAME"])
    df["CHANGE"] = df.apply(_warning_change, axis=1, cutoff=cutoff)
    df.loc[df["CHANGE"].isin(["New", "Not rerun", "No comparison"]), "PRIOR_COUNT"] = None
    order = ["New", "Higher", "Lower", "Unchanged", "No comparison", "Not rerun"]
    df["PRIORITY"] = df["CHANGE"].map(order.index)
    return df.sort_values(["PRIORITY", "SINCE"], ascending=[True, False])


def _render_warnings(warn_nodes: pd.DataFrame, warn_tests: pd.DataFrame):
    now = pd.Timestamp.now(tz="UTC")
    days = nav.days()
    df = _warning_table(warn_nodes, warn_tests, now - pd.Timedelta(days=days))
    title, view = st.columns([4, 1], vertical_alignment="center")
    title.subheader(f"Warnings ({len(df):,})")
    table = view.toggle("Table view", key="home_warning_table_view")
    counts = df["CHANGE"].value_counts()
    summary = [f"{counts.get('New', 'No')} new warnings in the last {days} days"]
    for label, wording in (("Higher", "higher"), ("Lower", "lower"), ("Unchanged", "unchanged"),
                           ("No comparison", "without a comparison"), ("Not rerun", "not rerun")):
        if label in counts:
            summary.append(f"{counts[label]} {wording}")
    st.caption(" · ".join(summary), help=(
        "New warnings started in this period, including those that returned after a pass. "
        "Counts compare the latest warning with the last warning before the period. "
        "Unchanged counts can still involve different records."
    ))
    if not table:
        changed = df["CHANGE"].isin(["New", "Higher", "Lower"]).any()
        height = 460 if changed else 300
        with st.container(height=height if len(df) > 4 else "content", border=True):
            for _, row in df.iterrows():
                target, finding, dates, action = st.columns([3, 5, 2, 1.4], vertical_alignment="center")
                is_test = row["KIND"] == "test"
                target = target.container(gap=None)
                finding = finding.container(gap=None)
                target.markdown(f"**{row['MODEL'] or row['NAME']}**")
                if row["FIELD"]:
                    target.caption(row["FIELD"])
                finding.write(row["FINDING"])
                change = row["CHANGE"]
                if change in ("Higher", "Lower"):
                    change = f"{change} by {abs(row['COUNT'] - row['PRIOR_COUNT']):,.0f} (was {row['PRIOR_COUNT']:,.0f})"
                finding.caption(f"**{change}** · {row['NAME'] if is_test else row['KIND']}")
                dates.caption(
                    f"First {warning_age(row['SINCE'], now)}  \nLast {warning_age(row['LAST_REAL_AT'], now)}",
                    help=f"First warned {format_timestamp(row['SINCE'])}  \nLast warned {format_timestamp(row['LAST_REAL_AT'])} (UK time)",
                )
                if action.button(f"Open {row['KIND']}", type="tertiary", key=f"home_warn_{row['ID']}"):
                    _open_selected(row)
        return
    _open_selected(ui.table(
        df,
        key="home_warnings_table",
        noun="warnings",
        columns={
            "MODEL": "Model",
            "FIELD": "Column(s)",
            "FINDING": st.column_config.TextColumn("What triggered the warning", width="large"),
            "CHANGE": f"Change ({days}d)",
            "COUNT": st.column_config.NumberColumn("Count", format="localized"),
            "PRIOR_COUNT": st.column_config.NumberColumn("Previous", format="localized"),
            "SINCE": st.column_config.DatetimeColumn("First warned", format="distance"),
            "LAST_REAL_AT": st.column_config.DatetimeColumn("Last warned", format="distance"),
            "NAME": "Name",
            "KIND": "Type",
        },
    ))


def _render_stale(stale: pd.DataFrame):
    st.subheader(f"Overdue builds ({len(stale):,})")
    st.caption(
        f"Tables, incremental models and snapshots whose last successful build is older than "
        f"{STALE_GAP_MULTIPLIER}x their typical gap between scheduled builds, and at least "
        f"{STALE_MIN_AGE_HOURS}h old. Typical gap = median gap between days with a scheduled build in the "
        f"{STALE_LOOKBACK_DAYS} days before the last success; needs {STALE_MIN_BUILDS} such days. "
        "Views and seeds are excluded. A reused table can be current without a new build. Check the job summary."
    )
    df = to_datetime(stale.copy(), "LAST_SUCCESS_AT")
    impact = _downstream_counts(df["UNIQUE_ID"])
    df["DOWNSTREAM"] = df["UNIQUE_ID"].map(lambda u: impact.get(u, 0))
    df["TYPICAL_GAP"] = df["TYPICAL_GAP_HOURS"].map(format_hours)
    df["AGE"] = df["HOURS_SINCE_SUCCESS"].map(format_hours)
    selected = ui.table(
        df,
        key="home_stale_table",
        noun="overdue builds",
        columns={
            "NAME": st.column_config.TextColumn("Name", width="large"),
            "MATERIALIZATION": "Type",
            "LAST_SUCCESS_AT": ui.datetime_column("Last success"),
            "AGE": "Age",
            "TYPICAL_GAP": "Typical gap",
            "DOWNSTREAM": st.column_config.NumberColumn("Downstream models", help="Models that depend on this output"),
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])


def _render_drops(drops: pd.DataFrame):
    st.subheader(f"Row-count drops ({len(drops):,})")
    st.caption(
        f"Models whose latest logged run has 0 rows after a non-zero run, or more than {ROW_DROP_PCT}% "
        "fewer rows than the previous run. Row counts come from ROW_COUNT_LOG (table models)."
    )
    df = to_datetime(drops.copy(), "RUN_STARTED_AT")
    df["JOB"] = df["JOB_TYPE"].map(job_label)
    selected = ui.table(
        df,
        key="home_drops_table",
        noun="row-count drops",
        columns={
            "NAME": st.column_config.TextColumn("Model", width="large"),
            "PREVIOUS_ROW_COUNT": st.column_config.NumberColumn("Previous rows", format="localized"),
            "ROW_COUNT": st.column_config.NumberColumn("Rows", format="localized"),
            "CHANGE_PCT": st.column_config.NumberColumn("Change", format="%+.1f%%"),
            "RUN_STARTED_AT": ui.datetime_column("Run started"),
            "JOB": "Job",
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])


def _render_skipped(skipped_nodes: pd.DataFrame, skipped_tests: pd.DataFrame):
    label = f"Skipped ({_plural(len(skipped_tests), 'test')}, {_plural(len(skipped_nodes), 'model')})"
    with st.expander(label, expanded=False):
        st.caption(
            "Latest result is skipped, usually because something upstream failed, and the last real "
            "result passed. These have not checked or built anything since. Failures followed by a "
            "skip are listed under Failing."
        )
        df = _issue_table(skipped_nodes, skipped_tests)
        _open_selected(ui.table(
            df,
            key="home_skipped_table",
            noun="skipped",
            columns={
                "NAME": st.column_config.TextColumn("Name", width="large"),
                "KIND": "Type",
                "MODEL": "Model",
                "LATEST_AT": ui.datetime_column("Skipped"),
                "LAST_REAL_AT": ui.datetime_column("Last ran"),
            },
        ))


# --- latest build ---------------------------------------------------------------

def _render_latest_build():
    """Issues from the most recent build invocation (may be a partial run)."""
    summary = get_latest_build_summary()
    latest_df = get_latest_run_issues()

    st.subheader("Latest build")

    skipped_count = 0
    invocation_id = None
    if not summary.empty:
        s = summary.iloc[0]
        skipped_count = int(s["SKIPPED_COUNT"] or 0)
        invocation_id = s["INVOCATION_ID"]
        test_failed = int(s.get("TEST_FAILED_COUNT") or 0)
        test_warned = int(s.get("TEST_WARNED_COUNT") or 0)
        duration = format_duration(s["DURATION_S"]) or "Duration unavailable"
        if pd.notna(s["TYPICAL_S"]) and s["TYPICAL_S"] > 0 and pd.notna(s["DURATION_S"]):
            duration += f" ({s['DURATION_S'] / s['TYPICAL_S'] - 1:+.0%} vs 30-day median)"
        st.markdown(f"**{job_label(s['JOB_TYPE'])}** · {duration}")
        parts = [
            f"Started {format_when(s['RUN_STARTED_AT'])}",
            (f"models, seeds and snapshots: {int(s['SUCCESS_COUNT'] or 0)} ok, "
             f"{int(s['FAILED_COUNT'] or 0)} failed, {skipped_count} skipped"),
        ]
        if test_failed or test_warned:
            parts.append(f"tests: {test_failed} failed, {test_warned} warned")
        st.caption(" · ".join(parts))
        sel = s.get("SELECTED")
        if sel is not None and str(sel).strip() and str(sel).lower() != "none":
            st.caption(f"Selection: `{truncate(str(sel), 80)}`. Project-wide health is above.")
        if st.button("Open this run", key="latest_build_open", icon=":material/open_in_new:"):
            nav.open_run(invocation_id)
    else:
        ui.empty_state("No build recorded")
        return

    if latest_df.empty:
        ui.empty_state("Latest build completed without failures or warnings", ok=True)
        return

    # Blast radius: only walk the DAG when the build actually skipped models.
    skips_map = {}
    if skipped_count > 0 and invocation_id:
        ds = get_downstream_skips(invocation_id)
        skips_map = {r["UNIQUE_ID"]: int(r["DOWNSTREAM_SKIPPED"]) for _, r in ds.iterrows()}

    model_df = latest_df[latest_df["ISSUE_TYPE"] == "Model"]
    if not model_df.empty:
        st.markdown("**Build failures**")
        for _, row in model_df.iterrows():
            uid = row.get("UNIQUE_ID")
            uid = str(uid) if pd.notna(uid) else None
            meta = f"{row['RESOURCE_TYPE']} · {issue_status(row['CURRENT_STATUS'])} · {format_timestamp(row['EVENT_AT'])}"
            render_model_error_card(
                object_name=row["OBJECT_NAME"],
                message=row.get("SUMMARY"),
                unique_id=uid,
                meta_line=meta,
                key_prefix="latest",
                downstream_skipped=skips_map.get(uid),
                resource_type=row["RESOURCE_TYPE"],
            )

    test_results = get_latest_build_test_results()
    if not test_results.empty:
        st.markdown("**Test issues**")
        for _, row in test_results.iterrows():
            render_test_issue_card(row, key_prefix="latest_test")


def _render_recent_runs():
    st.subheader("Recent runs")
    include = compile_show_control(key="home_runs_compile_show")
    runs = get_recent_runs(limit=8, include_compile_show=include)
    if runs.empty:
        ui.empty_state("No recent runs")
        return
    selected = runs_table(runs, key="home_runs")
    if selected is not None:
        nav.open_run(selected["INVOCATION_ID"])


def render():
    days = nav.days()

    totals = get_project_totals()
    total_models = int(totals.iloc[0]["TOTAL_MODELS"] or 0) if not totals.empty else 0
    total_tests = int(totals.iloc[0]["TOTAL_TESTS"] or 0) if not totals.empty else 0
    last_run = get_last_run_time()
    last_at = last_run.iloc[0]["LAST_RUN_TIME"] if not last_run.empty else None
    ui.page_header(
        "Project health",
        f"{total_models:,} models · {total_tests:,} tests · Latest result {format_when(last_at)}",
    )

    nodes = get_node_issues(days)
    tests = get_test_issues(days)
    stale = get_stale_outputs()
    drops = get_row_count_drops()

    failing_nodes = nodes[nodes["STATUS"].isin(FAILING)]
    failing_tests = tests[tests["STATUS"].isin(FAILING)]
    warn_nodes = nodes[nodes["STATUS"] == "warn"]
    warn_tests = tests[tests["STATUS"] == "warn"]
    skipped_nodes = nodes[nodes["STATUS"] == "skipped"]
    skipped_tests = tests[tests["STATUS"] == "skipped"]
    warnings = len(warn_nodes) + len(warn_tests)

    _render_banner(failing_nodes, failing_tests, warnings, len(stale), len(drops))


    ui.metric_row([
        ("Failing models", len(failing_nodes), {"help": "Models, seeds and snapshots whose latest non-skipped result is an error"}),
        ("Failing tests", len(failing_tests), {"help": "Tests whose latest non-skipped result is fail or error"}),
        ("Warnings", warnings, {"help": "Tests (and models) whose latest non-skipped result is warn"}),
        ("Skipped", len(skipped_nodes) + len(skipped_tests), {"help": "Latest result skipped; the last real result passed"}),
        ("Overdue builds", len(stale)),
        ("Row-count drops", len(drops)),
    ])

    if len(failing_nodes) + len(failing_tests):
        _render_failing(failing_nodes, failing_tests, days)
    if warnings:
        _render_warnings(warn_nodes, warn_tests)
    if not stale.empty:
        _render_stale(stale)
    if not drops.empty:
        _render_drops(drops)
    if len(skipped_nodes) + len(skipped_tests):
        _render_skipped(skipped_nodes, skipped_tests)

    with st.container(border=True):
        _render_latest_build()
    view = ui.section(["Recent runs", "Scheduled jobs"], "home")
    if view == "Recent runs":
        _render_recent_runs()
    else:
        _, summary, _ = job_report(days)
        scheduled = summary[summary["JOB_TYPE"].isin(JOB_SCHEDULES)].copy()
        selected = ui.table(to_datetime(scheduled, "LAST_STARTED"), key="home_jobs", columns={
            "JOB_LABEL": "Job", "SCHEDULE": "UK schedule", "LAST_STARTED": ui.datetime_column("Last run"),
            "MISSING": "Missing", "NEXT_EXPECTED": "Next expected",
        })
        if selected is not None and pd.notna(selected["LAST_INVOCATION_ID"]):
            nav.open_run(selected["LAST_INVOCATION_ID"])
