import pandas as pd
from streamlit.testing.v1 import AppTest

from components import detail, explorer, ui
from services.jobs_service import expected_slots, match_slots


def test_dispatch_uses_london_time_and_excludes_first():
    assert expected_slots("daily", "2026-07-01", "2026-07-03") == [pd.Timestamp("2026-07-02 05:00")]
    assert expected_slots("weekly", "2026-06-01", "2026-06-02") == []
    assert expected_slots("monthly-full-refresh", "2026-12-01", "2026-12-02") == [pd.Timestamp("2026-12-01 06:00")]


def test_afternoon_run_does_not_hide_missing_morning_slot():
    slots = expected_slots("sdl-intraday", "2026-12-02", "2026-12-03")
    assert match_slots(pd.Series([pd.Timestamp("2026-12-02 13:10")]), slots)[0] == pd.Timestamp("2026-12-02 13:00")


def test_comparison_excludes_skips_and_missing_metrics():
    df = pd.DataFrame(
        {
            "AT": [1, 2, 3, 4],
            "STATUS": ["success", "success", "skipped", "success"],
            "EXECUTION_TIME": [10, 30, 0, 10],
            "CREDITS": [None, None, 0, 1],
            "ROW_COUNT": [0, 0, 0, 5],
        }
    )
    result = detail.comparison(detail.executions(df), 3).set_index("Metric")
    assert result.loc["Runtime (s)", "Change"] == -0.5
    assert result.loc["Runtime (s)", "Samples"] == "2 / 1"
    assert "Credits" not in result.index
    assert pd.isna(result.loc["Output rows", "Change"])


def test_table_sends_only_displayed_fields():
    data = pd.DataFrame({"NAME": ["a"], "SQL": ["hidden"]}, index=[19])
    frame, _ = ui.display_frame(data, {"NAME": "Model"})
    assert list(frame) == ["NAME"]
    assert frame.iloc[0]["NAME"] == "a"


def test_lookup_binds_literal_search(monkeypatch):
    monkeypatch.setattr(explorer, "run_query", lambda q, params: (q, params))
    term = "patient's_id%"
    query, params = explorer.search(term)
    assert term not in query
    assert params == (term,) * 3


def test_catalogue_state_survives_nested_details():
    app = AppTest.from_string("""
import streamlit as st
from components import nav

def catalogue():
    st.text_input("Find", key="explore_name")
    if st.button("Open model"):
        nav.open_model("model.x.a")

def model(uid):
    if st.button("Open test"):
        nav.open_test("test.x.b")

views = {"model": model, "test": lambda uid: st.write(uid)}
st.navigation([nav.page(catalogue, "Models", ":material/home:", views, default=True)]).run()
""").run()
    app.text_input[0].set_value("staging").run()
    app.button[0].click().run()
    assert app.query_params["model"] == ["model.x.a"]
    app.button[1].click().run()
    assert app.query_params["test"] == ["test.x.b"]
    app.button[0].click().run()
    assert app.query_params["model"] == ["model.x.a"]
    app.button[0].click().run()
    assert not app.exception
    assert app.text_input[0].value == "staging"


def test_optional_metrics_only_hide_access_errors(monkeypatch):
    import pytest
    from snowflake.snowpark.exceptions import SnowparkSQLException

    import database

    def unavailable(code, params):
        raise SnowparkSQLException("query failed", sql_error_code=code)

    monkeypatch.setattr(database, "run_query", unavailable)
    assert database.optional_query("002003") is None
    assert database.optional_query(3001) is None
    with pytest.raises(SnowparkSQLException):
        database.optional_query("001003")


def test_failure_groups_keep_warnings_and_skips_separate(monkeypatch):
    from page_modules import tests

    data = pd.DataFrame(
        {
            "TEST_NAME": ["always", "sometimes", "warn", "absent", "skipped_after_error"],
            "LATEST_STATUS": ["fail", "pass", "warn", "no_runs", "skipped"],
            "LAST_EXECUTION": ["fail", "pass", "warn", None, "error"],
            "EXECUTIONS": [3, 3, 2, 0, 1],
            "FAILURES": [3, 1, 0, 0, 1],
            "PASS_RATE": [0, 0.67, 0, None, 0],
            "WARNINGS": [0, 0, 2, 0, 0],
        }
    )
    monkeypatch.setattr(tests, "get_tests_summary", lambda days: data)
    monkeypatch.setattr(tests, "filters", lambda df, *args: df)
    monkeypatch.setattr(tests, "tests_table", lambda df, key: tests.st.text(",".join(df["TEST_NAME"])))
    for group, names in [
        ("Failing", "always,skipped_after_error"),
        ("Persistent", "always"),
        ("Intermittent", "sometimes"),
        ("Warnings", "warn"),
        ("No executions", "absent"),
    ]:
        monkeypatch.setattr(ui, "section", lambda options, key, value=group: value)
        app = AppTest.from_string("from page_modules import tests; tests.render()").run()
        assert not app.exception
        assert app.text[0].value == names


def test_compute_credit_share_keeps_unattributed_rows(monkeypatch):
    from services import compute_service

    data = pd.DataFrame(
        {
            "UNIQUE_ID": ["model.x.one", "model.x.two", "model.x.three"],
            "JOB_TYPE": ["daily"] * 3,
            "BUILDS": [1] * 3,
            "CREDITS": [0.1, 0.3, None],
            "ATTRIBUTED": [1, 1, 0],
            "STATEMENTS": [1] * 3,
            "SCAN_GB": [2.0] * 3,
            "LOCAL_GB": [0.0] * 3,
            "REMOTE_GB": [0.0] * 3,
            "QUEUE_S": [0.0] * 3,
            "COMPUTE_S": [0.1] * 3,
        }
    )
    monkeypatch.setattr(compute_service, "compute_summary", lambda *args: data)
    app = AppTest.from_string("from page_modules import compute; compute.render()").run()
    assert not app.exception
    rows = app.dataframe[0].value
    assert len(rows) == 3
    assert rows.iloc[0]["SHARE"] == 0.25
    assert pd.isna(rows.iloc[2]["SHARE"])
