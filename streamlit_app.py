"""dbt Observability Dashboard - Main entry point."""

import os
import tomllib
from pathlib import Path

import streamlit as st

from config import PAGE_CONFIG

st.set_page_config(**PAGE_CONFIG)

from components import nav
from components.explorer import quick_search
from database import init_compute_connection
from page_modules import (
    alerts,
    compute,
    growth,
    home,
    jobs,
    model_detail,
    models,
    performance,
    run_detail,
    runs,
    sources,
    test_detail,
    tests,
)

LOGO_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", "dbt-logo.svg")
PROJECT = Path(__file__).with_name("pyproject.toml")

DETAIL_VIEWS = {
    "model": model_detail.render,
    "test": test_detail.render,
    "run": run_detail.render,
}


def page(render, title, icon, **kwargs):
    return nav.page(render, title, icon, DETAIL_VIEWS, **kwargs)


# Sidebar sections. Adding a page = one entry here (plus its import).
PAGES = {
    "Overview": [
        page(home.render, "Home", ":material/home:", default=True),
    ],
    "Explore": [
        page(models.render, "Models", ":material/deployed_code:"),
        page(tests.render, "Tests", ":material/rule:"),
        page(sources.render, "Sources", ":material/database:"),
    ],
    "Monitor": [
        page(alerts.render, "Alerts", ":material/notifications:"),
        page(jobs.render, "Jobs", ":material/schedule:"),
        page(runs.render, "Runs", ":material/history:"),
    ],
    "Optimise": [
        page(performance.render, "Performance", ":material/speed:"),
        page(compute.render, "Compute", ":material/query_stats:"),
        page(growth.render, "Growth", ":material/trending_up:"),
    ],
}


def main():
    init_compute_connection()
    st.logo(LOGO_PATH)
    current = st.navigation(PAGES)
    with st.sidebar:
        quick_search()
        nav.time_range_control()
        if PROJECT.is_file():
            version = tomllib.loads(PROJECT.read_text(encoding="utf-8"))["project"]["version"]
            st.caption(f"dbt Observability · v{version}")
    current.run()


if __name__ == "__main__":
    main()
