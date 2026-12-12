"""Model detail view - full view of a single model, snapshot or seed."""

import json

import pandas as pd
import streamlit as st

from components import detail, nav, ui
from components.charts import (
    execution_time_chart,
    row_count_change_chart,
    row_count_trend_chart,
)
from components.explorer import source_link
from components.formatting import (
    format_row_count,
    format_timestamp,
    json_list,
    status_label,
    to_datetime,
)
from page_modules.tests import tests_table
from services.models_service import (
    get_model_compiled_code,
    get_model_details,
    get_model_execution_trend,
    get_model_latest_row_count,
    get_model_row_count_history,
    get_model_run_history,
    get_models_summary,
)
from services.sources_service import get_lineage_edges
from services.tests_service import get_tests_summary


def _row_count_metric(details, latest_row_count_df):
    """(label, value, kwargs) for the latest row count with change from the previous run."""
    if latest_row_count_df.empty:
        materialization = (details.get("MATERIALIZATION") or "").lower()
        if materialization in ("view", "ephemeral"):
            return ("Row count", "N/A", {"help": f"Not tracked for {materialization} models"})
        return ("Row count", "N/A")

    row_data = latest_row_count_df.iloc[0]
    row_change = row_data.get("ROW_CHANGE")
    change_pct = row_data.get("CHANGE_PCT")
    if pd.isna(row_change) or pd.isna(change_pct):
        return ("Row count", format_row_count(row_data["ROW_COUNT"]))
    delta = f"{format_row_count(int(row_change), with_sign=True)} ({change_pct:+.1f}%)"
    return ("Row count", format_row_count(row_data["ROW_COUNT"]), {"delta": delta})


def _owners(details) -> list[str]:
    """Owner names from meta.owner (a name, a list, or {"name": ...}), else the
    owner column. Elementary stores a {"name": ...} owner as ["name"]."""
    try:
        meta = json.loads(details.get("META") or "{}")
    except (TypeError, ValueError):
        meta = {}
    owner = meta.get("owner") if isinstance(meta, dict) else None
    if isinstance(owner, dict):
        owner = owner.get("name") or [str(v) for v in owner.values() if v]
    if isinstance(owner, str) and owner.strip():
        return [owner.strip()]
    if isinstance(owner, list) and owner:
        return [str(o) for o in owner if o]
    return json_list(details.get("OWNER"))


def render(unique_id: str):
    details_df = get_model_details(unique_id)
    days = nav.days()
    if details_df.empty:
        _historical_model(unique_id, days)
        return

    details = details_df.iloc[0]
    ui.page_header(details["NAME"], f"`{unique_id}`")

    owners = _owners(details)
    tags = json_list(details.get("TAGS"))
    meta = [
        ".".join(p for p in [details.get("DATABASE_NAME"), details.get("SCHEMA_NAME")] if p),
        details.get("MATERIALIZATION") or "",
        f"owner {', '.join(owners)}" if owners else "",
        f"tags {', '.join(tags)}" if tags else "",
    ]
    st.caption(" · ".join(p for p in meta if p))
    path = details.get("ORIGINAL_PATH") or details.get("PATH")
    source_link(path)
    if details.get("DESCRIPTION"):
        st.markdown(details["DESCRIPTION"])

    history = get_model_run_history(unique_id, days).rename(columns={"GENERATED_AT": "AT"})
    counts = get_model_latest_row_count(details["NAME"])
    if history.empty:
        ui.empty_state(f"No runs in the last {days} days")
    else:
        latest = history.iloc[0]
        runs = detail.executions(history)
        built = runs[runs["STATUS"].isin(["success", "warn"])]
        rate = f"{len(built) / len(runs):.1%}" if len(runs) else "N/A"
        ui.metric_row([
            ("Latest", status_label(latest["STATUS"], dot=False)), ("Executions", len(runs)),
            ("Built", rate), ("Median", detail.duration(built["EXECUTION_TIME"])),
            ("P95", detail.duration(built["EXECUTION_TIME"], .95)), _row_count_metric(details, counts),
        ])

    section = ui.section(["Overview", "Performance", "Data", "Tests", "Lineage", "Runs", "SQL"], unique_id)
    if section == "Tests":
        tests_table(get_tests_summary(days, unique_id), "model_tests")
    elif section == "Lineage":
        _lineage(unique_id, days)
    elif section == "Data":
        if counts.empty:
            ui.empty_state("No row counts logged for this model")
        else:
            _data(details["NAME"], days)
    elif section == "SQL":
        compiled = get_model_compiled_code(unique_id)
        if not compiled.empty and compiled.iloc[0]["COMPILED_CODE"]:
            st.code(compiled.iloc[0]["COMPILED_CODE"], language="sql")
        else:
            ui.empty_state("No compiled SQL captured")
        st.json({key: details.get(key) for key in ("MATERIALIZATION", "ALIAS", "TAGS", "OWNER", "META")})
    elif section == "Performance":
        detail.performance(unique_id, history)
    elif not history.empty and section == "Runs":
        detail.history_table(history, "model_history")
    elif not history.empty:
        if not runs.empty and runs.iloc[0]["STATUS"] in ("fail", "error"):
            st.error(f"Last execution failed ({format_timestamp(runs.iloc[0]['AT'])})")
            st.code(str(runs.iloc[0]["MESSAGE"]), language="text")
        trend_df = get_model_execution_trend(unique_id, days)
        if len(trend_df) > 1:
            st.subheader("Execution time")
            st.altair_chart(execution_time_chart(trend_df, height=240))

        st.subheader("Recent runs")
        detail.history_table(history.head(5), "model_recent")


def _historical_model(unique_id, days):
    history = get_model_run_history(unique_id, days).rename(columns={"GENERATED_AT": "AT"})
    if history.empty:
        ui.empty_state(f"No current definition or runs in the last {days} days for {unique_id}")
        return
    ui.page_header(history.iloc[0]["NAME"], f"`{unique_id}`")
    st.info("Removed from the current project. Showing recorded executions only.")
    section = ui.section(["Performance", "Runs"], f"removed_{unique_id}")
    if section == "Performance":
        detail.performance(unique_id, history)
    else:
        detail.history_table(history, "removed_history")


def _data(name, days):
    df = to_datetime(get_model_row_count_history(name, days).copy(), "RUN_STARTED_AT")
    if len(df) < 2:
        ui.empty_state("At least two row counts are needed to chart changes")
        return
    left, right = st.columns(2)
    left.altair_chart(row_count_trend_chart(df, height=220))
    right.altair_chart(row_count_change_chart(df, height=220))


def _lineage(unique_id, days):
    from page_modules.sources import render_upstream_sources

    edges = get_lineage_edges()
    models = get_models_summary(days)
    for label, ids in [
        ("Direct upstream models", edges.loc[edges["CHILD_ID"] == unique_id, "PARENT_ID"]),
        ("Direct downstream models", edges.loc[edges["PARENT_ID"] == unique_id, "CHILD_ID"]),
    ]:
        df = models[models["UNIQUE_ID"].isin(ids)].copy()
        st.subheader(f"{label} ({len(df)})")
        if df.empty:
            continue
        df["STATUS"] = df["LATEST_STATUS"].map(status_label)
        selected = ui.table(df, key=label, columns={"NAME": "Model", "STATUS": "Latest status",
                            "SCHEMA_NAME": "Schema", "MEDIAN_TIME": ui.seconds_column("Median")})
        if selected is not None:
            nav.open_model(selected["UNIQUE_ID"])
    render_upstream_sources(unique_id)
