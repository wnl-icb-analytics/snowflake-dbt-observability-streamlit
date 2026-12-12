"""Models page - all models with status and runtime, plus slow models."""

import json

import streamlit as st

from components import nav, ui
from components.explorer import filters
from components.formatting import status_label, to_datetime
from config import SLOW_MODEL_MIN_SECONDS
from services.models_service import get_models_summary
from services.performance_service import get_slowdowns


def _folders(paths) -> list[str]:
    """Every folder (and parent folder) in the model paths, sorted."""
    folders = set()
    for path in paths:
        if not path:
            continue
        parts = str(path).replace("\\", "/").split("/")[:-1]
        for i in range(1, len(parts) + 1):
            folders.add("/".join(parts[:i]))
    return sorted(folders)


def render():
    days = nav.days()
    ui.page_header(
        "Models", f"Latest status over {days} days. Durations include successful builds and builds with warnings."
    )

    df = get_models_summary(days=days)
    if df.empty:
        ui.empty_state("No models found")
        return

    df = to_datetime(df.copy(), "LAST_RUN")
    df["MODEL_PATH"] = df["MODEL_PATH"].fillna("").str.replace("\\", "/", regex=False)
    df["STATUS_LABEL"] = df["LATEST_STATUS"].map(status_label)

    left, right = st.columns([3, 2])
    search = left.text_input("Search", placeholder="Model, schema or path", key="explore_models")
    folder = right.selectbox("Folder", ["All folders"] + _folders(df["MODEL_PATH"]), key="explore_folder")
    with st.expander("Filter models"):
        df = filters(
            df,
            {
                "DATABASE_NAME": "Database",
                "SCHEMA_NAME": "Schema",
                "MATERIALIZATION": "Materialisation",
                "OWNER": "Owner",
                "TAGS": "Tag",
                "JOBS": "Job in range",
                "STATUS_LABEL": "Latest status",
            },
            "model",
        )
    df = ui.contains(df, ["NAME", "MODEL_PATH", "SCHEMA_NAME", "UNIQUE_ID"], search)
    if folder != "All folders":
        df = df[df["MODEL_PATH"].str.startswith(folder + "/")]

    section = ui.section(["All models", "Slow", "Regressing", "No runs"], "models")
    if section == "Slow":
        st.caption(f"Top 10% by average duration and at least {SLOW_MODEL_MIN_SECONDS}s.")
        df = df[df["IS_SLOW"]].sort_values("AVG_EXECUTION_TIME", ascending=False)
    elif section == "Regressing":
        st.caption("Latest successful run slower than its usual workload. See Performance for the baseline.")
        df = df[df["UNIQUE_ID"].isin(get_slowdowns(days)["UNIQUE_ID"])]
    elif section == "No runs":
        df = df[df["LATEST_STATUS"] == "no_runs"]
    if df.empty:
        ui.empty_state("No models match these filters")
        return

    df = df.copy()
    df["TREND"] = df["TREND"].map(lambda x: json.loads(x) if isinstance(x, str) else x)
    selected = ui.table(
        df,
        key="models_table",
        height=600,
        noun="models",
        columns={
            "STATUS_LABEL": "Status",
            "NAME": "Model",
            "SCHEMA_NAME": "Schema",
            "MATERIALIZATION": "Materialisation",
            "LAST_RUN": ui.datetime_column("Last run"),
            "MEDIAN_TIME": ui.seconds_column("Median"),
            "P95_TIME": ui.seconds_column("P95"),
            "TREND": st.column_config.LineChartColumn("Duration", help="Successful builds in execution order"),
            "ROW_COUNT": st.column_config.NumberColumn("Latest rows", format="localized"),
            "RUN_COUNT": "Runs",
            "AVG_EXECUTION_TIME": ui.seconds_column("Mean"),
            "MODEL_PATH": "Path",
        },
    )
    if selected is not None:
        nav.open_model(selected["UNIQUE_ID"])
