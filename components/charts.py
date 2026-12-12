"""Reusable chart components using Altair."""

import altair as alt
import pandas as pd

from components.formatting import elapsed_label


def status_color(status: str) -> str:
    """Get color for status."""
    colors = {
        "pass": "#28a745",
        "success": "#28a745",
        "fail": "#dc3545",
        "error": "#dc3545",
        "warn": "#ffc107",
        "skip": "#6c757d",
    }
    return colors.get(status.lower(), "#6c757d")


def execution_time_chart(df: pd.DataFrame, height: int = 300) -> alt.Chart:
    """Line chart for execution time trends."""
    if df.empty:
        return alt.Chart().mark_text().encode(text=alt.value("No data"))

    chart = (
        alt.Chart(df)
        .mark_line(point=True)
        .encode(
            x=alt.X("RUN_DATE:T", title="Date"),
            y=alt.Y("AVG_TIME:Q", title="Avg Execution Time (s)"),
            tooltip=["RUN_DATE:T", "AVG_TIME:Q", "RUN_COUNT:Q"],
        )
        .properties(height=height)
    )
    return chart


def run_status_timeline(df: pd.DataFrame, height: int = 100) -> alt.Chart:
    """Mini timeline showing recent run statuses (sparkline-style)."""
    if df.empty:
        return alt.Chart().mark_text().encode(text=alt.value("No data"))

    chart = (
        alt.Chart(df.head(10))
        .mark_circle(size=60)
        .encode(
            x=alt.X("GENERATED_AT:T", title=None, axis=alt.Axis(labels=False)),
            color=alt.Color(
                "STATUS:N",
                scale=alt.Scale(
                    domain=["pass", "success", "fail", "error"],
                    range=["#28a745", "#28a745", "#dc3545", "#dc3545"],
                ),
                legend=None,
            ),
            tooltip=["STATUS:N", "GENERATED_AT:T", "EXECUTION_TIME:Q"],
        )
        .properties(height=height)
    )
    return chart


def row_count_trend_chart(df: pd.DataFrame, height: int = 300) -> alt.Chart:
    """Line chart for table row count trends (ROW_COUNT_LOG table)."""
    if df.empty:
        return alt.Chart().mark_text().encode(text=alt.value("No data"))

    chart = (
        alt.Chart(df)
        .mark_line(point=True)
        .encode(
            x=alt.X("RUN_STARTED_AT:T", title="Date"),
            y=alt.Y("ROW_COUNT:Q", title="Row Count", scale=alt.Scale(zero=False)),
            tooltip=["RUN_STARTED_AT:T", "ROW_COUNT:Q"],
        )
        .properties(height=height)
    )
    return chart


def row_count_change_chart(df: pd.DataFrame, height: int = 250) -> alt.Chart:
    """Bar chart showing daily row count changes (net change per day)."""
    if df.empty or len(df) < 2:
        return alt.Chart().mark_text().encode(text=alt.value("Not enough data"))

    df = df.sort_values("RUN_STARTED_AT").copy()
    df["DATE"] = pd.to_datetime(df["RUN_STARTED_AT"]).dt.date

    daily = df.groupby("DATE", as_index=False).agg(LAST_COUNT=("ROW_COUNT", "last"))
    daily["DATE"] = pd.to_datetime(daily["DATE"])

    # Calculate change from previous day's last count
    daily["PREV_COUNT"] = daily["LAST_COUNT"].shift(1)
    daily["CHANGE"] = daily["LAST_COUNT"] - daily["PREV_COUNT"]
    daily["CHANGE_PCT"] = ((daily["CHANGE"] / daily["PREV_COUNT"]) * 100).round(1)
    daily = daily.dropna(subset=["CHANGE"])

    if daily.empty:
        return alt.Chart().mark_text().encode(text=alt.value("Not enough data"))

    # Size bars relative to a calendar day, keeping gaps for days without runs.
    dates = pd.date_range(daily["DATE"].min(), daily["DATE"].max())
    width = 40 if len(dates) < 5 else {"band": 0.62}
    midpoints = [date.isoformat() for date in dates + pd.Timedelta(hours=12)]
    bars = alt.Chart(daily).mark_bar(width=width, cornerRadius=2).encode(
        x=alt.X(
            "yearmonthdate(DATE):T", title="Date",
            axis=alt.Axis(values=midpoints, format="%d %b", labelOverlap="greedy", labelFlush=False),
        ),
        y=alt.Y("CHANGE:Q", title="Row Change", stack=None),
        color=alt.condition(
            alt.datum.CHANGE >= 0,
            alt.value("#28a745"),
            alt.value("#dc3545"),
        ),
        tooltip=[
            alt.Tooltip("DATE:T", title="Date"),
            alt.Tooltip("CHANGE:Q", title="Change", format=","),
            alt.Tooltip("CHANGE_PCT:Q", title="Change %", format="+.1f"),
            alt.Tooltip("LAST_COUNT:Q", title="Total Rows", format=","),
        ],
    )

    # Zero line
    zero_line = alt.Chart(pd.DataFrame({"y": [0]})).mark_rule(
        strokeDash=[4, 4], color="#666"
    ).encode(y="y:Q")

    return (bars + zero_line).properties(height=height)


def path_comparison_chart(original, other, chosen, faster, names, times):
    """Lay out dependency paths on the same elapsed-time axis."""
    paths = [("Original", original), ("Shortened", original)]
    if other:
        paths.append(("Other path", other))
    blocks = []
    for label, path in paths:
        start = 0.0
        for model in path:
            seconds = times[model]
            if label == "Shortened" and model == chosen:
                seconds *= 1 - faster / 100
            end = start + seconds
            group = "Selected model" if model == chosen else "Other path" if label == "Other path" else "Rest of path"
            blocks.append({"Path": label, "Model": names[model], "Group": group,
                           "Start": start / 60, "End": end / 60,
                           "Duration": elapsed_label(seconds), "Finish": elapsed_label(end)})
            start = end
    data = pd.DataFrame(blocks)
    axis = alt.Scale(domain=[0, max(0.1, data["End"].max() * 1.18)])
    order = [label for label, _ in paths]
    bars = alt.Chart(data).mark_bar(size=30, strokeWidth=1, strokeOpacity=0.45, stroke="white").encode(
        x=alt.X("Start:Q", title="Minutes since start", scale=axis),
        x2="End:Q",
        y=alt.Y("Path:N", sort=order, title=None),
        color=alt.Color("Group:N", title=None, legend=alt.Legend(orient="bottom")),
        tooltip=["Model:N", "Duration:N", "Finish:N"],
    )
    labels = alt.Chart(data.groupby("Path", as_index=False).tail(1)).mark_text(
        align="left", dx=6
    ).encode(x="End:Q", y=alt.Y("Path:N", sort=order, title=None), text="Finish:N")
    finish = data.loc[data["Path"] != "Original", "End"].max()
    rule = alt.Chart(pd.DataFrame({"Finish": [finish]})).mark_rule(strokeDash=[5, 4]).encode(x="Finish:Q")
    return (bars + labels + rule).properties(height=52 * len(paths))


def top_models_bar_chart(df: pd.DataFrame, height: int = 400) -> alt.Chart:
    """Horizontal bar chart for slowest models."""
    if df.empty:
        return alt.Chart().mark_text().encode(text=alt.value("No data"))

    minutes = df["TOTAL_TIME"].max() >= 60
    data = df.assign(
        DURATION=df["TOTAL_TIME"] / (60 if minutes else 1),
        TOTAL=df["TOTAL_TIME"].map(elapsed_label),
        AVERAGE=df["AVG_TIME"].map(elapsed_label),
    )
    chart = (
        alt.Chart(data)
        .mark_bar()
        .encode(
            y=alt.Y("NAME:N", title=None, sort="-x", axis=alt.Axis(labelLimit=380)),
            x=alt.X("DURATION:Q", title="Total model time (minutes)" if minutes else "Total model time (seconds)"),
            color=alt.value("#4a90d9"),
            tooltip=[alt.Tooltip("NAME:N", title="Model"), alt.Tooltip("TOTAL:N", title="Total"),
                     alt.Tooltip("AVERAGE:N", title="Average"), alt.Tooltip("RUN_COUNT:Q", title="Runs")],
        )
        .properties(height=height)
    )
    return chart


def project_test_failures_chart(df: pd.DataFrame, height: int = 280) -> alt.Chart:
    """Layered trend chart for project-level test failures and resolutions."""
    if df.empty:
        return alt.Chart().mark_text().encode(text=alt.value("No data"))

    melted = df.melt(
        id_vars=["DATE"],
        value_vars=["FAILED_TEST_RUNS", "DISTINCT_TESTS_FAILING", "RESOLVED_TESTS"],
        var_name="METRIC",
        value_name="VALUE",
    )

    color_scale = alt.Scale(
        domain=["FAILED_TEST_RUNS", "DISTINCT_TESTS_FAILING", "RESOLVED_TESTS"],
        range=["#dc3545", "#f59e0b", "#28a745"],
    )

    label_map = {
        "FAILED_TEST_RUNS": "Failed test runs",
        "DISTINCT_TESTS_FAILING": "Distinct tests failing",
        "RESOLVED_TESTS": "Resolved tests",
    }
    melted["METRIC_LABEL"] = melted["METRIC"].map(label_map)

    chart = (
        alt.Chart(melted)
        .mark_line(point=True, strokeWidth=2.5)
        .encode(
            x=alt.X("DATE:T", title="Date"),
            y=alt.Y("VALUE:Q", title="Count"),
            color=alt.Color("METRIC_LABEL:N", scale=color_scale, title=None),
            tooltip=[
                alt.Tooltip("DATE:T", title="Date"),
                alt.Tooltip("METRIC_LABEL:N", title="Metric"),
                alt.Tooltip("VALUE:Q", title="Count"),
            ],
        )
        .properties(height=height)
    )
    return chart


def test_status_history_chart(df: pd.DataFrame, height: int = 140) -> alt.Chart:
    """Timeline of test run statuses over time."""
    if df.empty:
        return alt.Chart().mark_text().encode(text=alt.value("No data"))

    status_order = ["pass", "warn", "fail", "error", "skipped"]
    color_scale = alt.Scale(domain=status_order)

    chart = (
        alt.Chart(df)
        .mark_circle(size=90)
        .encode(
            x=alt.X("DETECTED_AT:T", title="Run time"),
            y=alt.Y("STATUS:N", title="Status", sort=status_order),
            color=alt.Color("STATUS:N", scale=color_scale, legend=None),
            tooltip=[
                alt.Tooltip("DETECTED_AT:T", title="Detected"),
                alt.Tooltip("STATUS:N", title="Status"),
                alt.Tooltip("TEST_RESULTS_DESCRIPTION:N", title="Details"),
            ],
        )
        .properties(height=height)
    )
    return chart


def resolution_duration_chart(df: pd.DataFrame, height: int = 220) -> alt.Chart:
    """Bar chart for fail-to-pass resolution durations."""
    if df.empty:
        return alt.Chart().mark_text().encode(text=alt.value("No resolved failures yet"))

    chart = (
        alt.Chart(df)
        .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
        .encode(
            x=alt.X("FAIL_STARTED_AT:T", title="Failure started"),
            y=alt.Y("RESOLUTION_HOURS:Q", title="Resolution time (hours)"),
            color=alt.value("#dc3545"),
            tooltip=[
                alt.Tooltip("FAIL_STARTED_AT:T", title="Failed at"),
                alt.Tooltip("RESOLVED_AT:T", title="Resolved at"),
                alt.Tooltip("RESOLUTION_HOURS:Q", title="Hours", format=".2f"),
                alt.Tooltip("FAILURE_RUNS:Q", title="Failing runs"),
            ],
        )
        .properties(height=height)
    )
    return chart
