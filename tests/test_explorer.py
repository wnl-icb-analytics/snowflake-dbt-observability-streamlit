from unittest.mock import Mock

import pandas as pd
from streamlit.testing.v1 import AppTest

from components import charts, detail, explorer, ui
from components.formatting import duration_clock, elapsed_label, warning_age
from components.issue_cards import describe_test_warning
from page_modules.alerts import _calculate_test_resolution_metrics
from page_modules.home import _warning_table
from page_modules.performance import _run_label
from services.jobs_service import expected_slots, match_slots
from services.performance_service import chain_impact


def test_build_labels_use_uk_start_and_end_not_generated_time():
    label = _run_label({
        "JOB_TYPE": "daily", "TRIGGER_TYPE": "manual", "GENERATED_AT": "2026-07-12 06:39:00",
        "RUN_STARTED_AT": "2026-07-12 05:00:41", "RUN_COMPLETED_AT": "2026-07-12 05:45:32",
    })
    assert label == "Daily build · Workflow dispatch · 12 Jul 2026 06:00:41 to 06:45:32 UK time · 44m 51s"


def test_parallel_paths_limit_the_effect_of_a_faster_model():
    durations = {"a": 100, "b": 95, "end": 40}
    edges = [("end", "a"), ("end", "b")]
    for cut in (0.25, 0.5):
        length, impact, limits = chain_impact(durations, edges, cut)
        assert length == 140
        assert impact == {"a": 5, "end": 40 * cut}
        assert limits == {"a": ["b", "end"]}
    _, impact, limits = chain_impact(durations, edges, 0.02)
    assert impact["a"] == 2 and limits == {}
    assert durations["a"] == 100


def test_equal_paths_and_cycles_do_not_claim_savings():
    _, impact, limits = chain_impact({"a": 100, "b": 100}, [], 0.5)
    assert not any(impact.values())
    assert limits == {"a": ["b"]}
    assert chain_impact({"a": 1, "b": 1}, [("a", "b"), ("b", "a")], 0.5) == (None, {}, {})


def test_comparison_shows_separate_paths_and_only_shortens_the_chosen_model():
    times = {"a": 120, "b": 60, "c": 160}
    length, impact, limits = chain_impact(times, [("b", "a")], .25)
    assert length == 180 and impact["a"] == 20 and limits == {"a": ["c"]}
    chart = charts.path_comparison_chart(["a", "b"], limits["a"], "a", 25, {k: k for k in times}, times)
    chart.to_dict()
    blocks = chart.layer[0].data
    assert blocks["Duration"].tolist() == ["2m 00s", "1m 00s", "1m 30s", "1m 00s", "2m 40s"]
    assert blocks["Finish"].tolist() == ["2m 00s", "3m 00s", "1m 30s", "2m 30s", "2m 40s"]


def test_build_picker_resets_on_workload_change_and_honours_requested_build(monkeypatch):
    from page_modules import performance

    runs = pd.DataFrame([
        {"JOB_TYPE": job, "INVOCATION_ID": f"{job}{n}", "RUN_STARTED_AT": f"2026-12-0{n} 06:00",
         "RUN_COMPLETED_AT": f"2026-12-0{n} 06:15", "TARGET_NAME": "prod", "COMMAND": "build",
         "MODELS_RUN": 1, "FAIL_COUNT": 0, "TESTS_FAILED": 0, "SKIPPED_COUNT": 0, "TRIGGER_TYPE": "schedule"}
        for job in ("weekly", "daily") for n in (1, 2)
    ])
    get_models = Mock(return_value=pd.DataFrame())
    monkeypatch.setattr(performance, "get_invocations", lambda days: runs)
    monkeypatch.setattr(performance, "get_build_models", get_models)
    app = AppTest.from_string("""
import streamlit as st
from components import nav
from page_modules import performance
st.button("Inspect", on_click=performance._inspect_build, args=("weekly", "weekly1"))
st.navigation([nav.page(lambda: performance._render_build(7), "Performance", ":material/speed:", {}, default=True)]).run()
""").run()
    assert app.selectbox[1].value == "daily2"
    app.selectbox[1].select("daily1").run()
    assert app.selectbox[1].value == "daily1"
    app.selectbox[0].select("weekly").run()
    assert not app.exception and app.selectbox[1].value == "weekly2"
    assert all("Weekly build" in option for option in app.selectbox[1].options)
    get_models.assert_called_with("weekly2")
    app.selectbox[0].select("daily").run()
    assert app.selectbox[1].value == "daily2"
    app.button[0].click().run()
    assert app.selectbox[0].value == "weekly" and app.selectbox[1].value == "weekly1"
    get_models.assert_called_with("weekly1")


def test_performance_opens_with_the_whole_project_and_no_build_queries(monkeypatch):
    from page_modules import performance

    models = pd.DataFrame([
        ("model.x.a", "a", "x", 90, 30, 40, 3, 3, [30]),
        ("model.x.b", "b", "x", 10, 10, 10, 2, 1, [10]),
    ], columns=["UNIQUE_ID", "NAME", "SCHEMA_NAME", "TOTAL_TIME", "AVG_TIME", "MAX_TIME",
                "RUN_COUNT", "TIMED_RUNS", "TREND"])
    monkeypatch.setattr(performance, "get_model_runtimes", lambda days: models)
    monkeypatch.setattr(performance, "get_slowdowns", lambda days: pd.DataFrame())
    get_invocations = Mock()
    monkeypatch.setattr(performance, "get_invocations", get_invocations)
    at = AppTest.from_string("from page_modules.performance import render; render()").run()
    assert not at.exception and not at.select_slider
    get_invocations.assert_not_called()
    assert [m.value for m in at.metric] == ["1m 40s", "5", "2", "25.0s"]
    assert [s.value for s in at.subheader] == ["Slowdowns (0)", "Top 15 by total time", "All models"]
    assert len(at.dataframe[0].value) == 2


def test_performance_shows_all_flagged_models_without_a_toggle(monkeypatch):
    from page_modules import performance

    frame = pd.DataFrame([{
        "UNIQUE_ID": f"model.x.m{i}", "NAME": f"m{i}", "SCHEMA_NAME": "x", "INVOCATION_ID": "run1",
        "JOB_TYPE": "daily", "TRIGGER_TYPE": "manual", "TARGET_NAME": "prod", "COMMAND": "build", "RUN_MODELS": 20,
        "RUN_STARTED_AT": "2026-12-12 06:00:41", "RUN_COMPLETED_AT": "2026-12-12 06:45:32",
        "MEDIAN_TIME": 60, "LATEST_TIME": 180, "RATIO": 3, "EXTRA_TIME": 120, "PRIOR_RUNS": 6,
    } for i in range(12)])
    monkeypatch.setattr(performance, "get_slowdowns", lambda days: frame)
    at = AppTest.from_string("from page_modules.performance import _render_slowdowns; _render_slowdowns(14)").run()
    assert not at.exception
    assert "Daily build" in at.markdown[0].value and "44m 51s" in at.markdown[0].value
    assert not at.toggle and len(at.dataframe[0].value) == 12


def test_warning_ages_use_full_months_and_handle_missing_dates():
    now = pd.Timestamp("2026-12-12 12:00", tz="UTC")
    assert warning_age("2026-12-11 10:00", now) == "a day ago"
    assert warning_age("2026-09-12 10:00", now) == "3 months ago"
    assert warning_age("2026-09-13 10:00", now) == "2 months ago"
    assert warning_age(pd.NaT, now) == "Unknown"


def test_recent_and_increased_warnings_come_first_without_reusing_old_counts():
    rows = pd.DataFrame([
        {"TEST_UNIQUE_ID": f"test.x.{i}", "TEST_NAME": "unique", "TABLE_NAME": "orders",
         "STREAK_STARTED_AT": start, "LATEST_AT": last, "LAST_REAL_AT": last,
         "FAILURES": 4, "PRIOR_COUNT": prior}
        for i, (start, last, prior) in enumerate([
            ("2026-07-01", "2026-12-10", 4),
            ("2026-06-01", "2026-10-10", 4),
            ("2026-06-01", "2026-12-10", 0),
            ("2026-06-01", "2026-12-10", 9),
            ("2026-12-09", "2026-12-10", 7),
            ("2026-06-01", "2026-12-10", None),
        ])
    ])
    df = _warning_table(pd.DataFrame(), rows, pd.Timestamp("2026-12-05", tz="UTC"))
    assert df["CHANGE"].tolist() == ["New", "Higher", "Lower", "Unchanged", "No comparison", "Not rerun"]
    assert pd.isna(df.iloc[0]["PRIOR_COUNT"])
    assert df.iloc[1]["PRIOR_COUNT"] == 0
    assert df.iloc[1]["ID"] == "test.x.2"


def test_warning_explains_values_ranges_and_composite_keys():
    field, finding = describe_test_warning({
        "TEST_NAME": "accepted_values", "COLUMN_NAME": "gender_code",
        "TEST_PARAMS": '{"values": ["1", "2", "9", "X"]}',
    }, 37)
    assert field == "gender_code"
    assert finding == "37 distinct values outside the allowed set (1, 2, 9, X)"
    _, finding = describe_test_warning({
        "TEST_NAME": "accepted_range", "TEST_PARAMS": {"min_value": 0, "max_value": 5, "inclusive": False},
    }, 1)
    assert "1 row outside" in finding and "between 0 and 5 (exclusive)" in finding
    field, finding = describe_test_warning({
        "TEST_NAME": "unique_combination_of_columns", "TEST_PARAMS": {"combination_of_columns": ["id", "date"]},
    }, 1234)
    assert field == "id, date"
    assert finding == "1,234 duplicate key combinations"


def test_warning_keeps_zero_failures_and_handles_missing_metadata():
    _, finding = describe_test_warning({
        "TEST_NAME": "expect_table_row_count_to_be_between", "TEST_PARAMS": {"min_value": 1}, "WARN_IF": "< 1",
    }, 0)
    assert "at least 1" in finding and "0 failures" in finding and "< 1" in finding
    _, finding = describe_test_warning({
        "TEST_NAME": "custom", "TEST_PARAMS": "invalid", "TEST_RESULTS_DESCRIPTION": "Warn", "DESCRIPTION": "Check dates",
    }, None)
    assert "Check dates" in finding


def test_home_warnings_show_details_and_preserve_navigation():
    app = AppTest.from_string("""
import pandas as pd
from page_modules.home import _render_warnings
dates = dict(STREAK_STARTED_AT="2026-12-01", LATEST_AT="2026-12-07", LAST_REAL_AT="2026-12-06")
tests = pd.DataFrame([dict(dates, TEST_UNIQUE_ID="test.x.a", TABLE_NAME="orders", COLUMN_NAME="price",
                           TEST_NAME="not_null", FAILURES=None, FAILED_ROW_COUNT=4)])
nodes = pd.DataFrame([dict(dates, UNIQUE_ID="model.x.b", RESOURCE_TYPE="model", NAME="items", MESSAGE="Warn")])
_render_warnings(nodes, tests)
""").run()
    assert any("4 rows with a missing value" in item.value for item in app.markdown)
    assert any(item.value == "price" for item in app.caption)
    app.button[0].click().run()
    assert app.query_params["test"] == ["test.x.a"]
    app.button[1].click().run()
    assert app.query_params["model"] == ["model.x.b"]
    app.toggle[0].set_value(True).run()
    assert not app.exception
    table = app.dataframe[0].value
    assert table["MODEL"].tolist() == ["orders", "items"]
    assert table.iloc[0]["COUNT"] == 4
    assert "no further detail" in table.iloc[1]["FINDING"]


def test_alerts_keep_daily_counts_when_no_tests_recover():
    history = pd.DataFrame({
        "TEST_UNIQUE_ID": ["a", "a", "b"],
        "STATUS": ["fail", "error", "warn"],
        "DETECTED_AT": ["2026-12-01 06:00", "2026-12-01 07:00", "2026-12-03 06:00"],
    })
    daily, episodes = _calculate_test_resolution_metrics(history)
    assert episodes.empty
    assert daily["DATE"].tolist() == list(pd.date_range("2026-12-01", periods=3))
    assert daily["FAILED_TEST_RUNS"].tolist() == [2, 0, 0]
    assert daily["DISTINCT_TESTS_FAILING"].tolist() == [1, 0, 0]
    assert daily["RESOLVED_TESTS"].tolist() == [0, 0, 0]


def test_alerts_count_resolutions_on_the_day_of_the_pass():
    history = pd.DataFrame({
        "TEST_UNIQUE_ID": ["a", "a"],
        "STATUS": ["fail", "pass"],
        "DETECTED_AT": ["2026-12-01 23:00", "2026-12-02 01:00"],
    })
    daily, episodes = _calculate_test_resolution_metrics(history)
    assert daily["RESOLVED_TESTS"].tolist() == [0, 1]
    assert episodes["RESOLUTION_HOURS"].tolist() == [2]


def test_alerts_show_zero_counts_for_warnings_only():
    history = pd.DataFrame([{"TEST_UNIQUE_ID": "a", "STATUS": "warn", "DETECTED_AT": "2026-12-01 06:00"}])
    daily, episodes = _calculate_test_resolution_metrics(history)
    assert episodes.empty
    assert daily.set_index("DATE").values.tolist() == [[0, 0, 0]]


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


def test_sidebar_distinguishes_long_names_and_opens_the_selected_result(monkeypatch):
    name = "dim_person_demographics"
    longer = f"{name}_history"
    test_id = f"test.x.unique_{longer}.abc"
    matches = pd.DataFrame([
        ("Model", name, f"model.x.{name}", "REPORTING"),
        ("Model", longer, f"model.x.{longer}", "HISTORY"),
        ("Test", "unique", test_id, f"{longer} · id"),
    ], columns=["KIND", "NAME", "UNIQUE_ID", "CONTEXT"])
    monkeypatch.setattr(explorer, "search", lambda term: matches)
    app = AppTest.from_string("from components import explorer; explorer.quick_search()").run()
    app.text_input[0].set_value(name).run()
    assert app.code[0].value == name
    assert app.code[0].proto.wrap_lines
    assert app.radio[0].proto.captions[1] == "Model · HISTORY"
    app.radio[0].set_value(f"model.x.{longer}").run()
    assert app.code[0].value == longer
    app.button[0].click().run()
    assert app.query_params["model"] == [f"model.x.{longer}"]
    app.radio[0].set_value(test_id).run()
    app.button[0].click().run()
    assert app.query_params["test"] == [test_id]
    assert not app.exception


def test_metric_borders_follow_the_columns_when_only_one_has_a_delta():
    app = AppTest.from_string("""
from components.ui import metric_row
metric_row([("Latest", "Success"), ("Row count", "2.5M", {"delta": "+222"})])
""").run()
    assert len(app.metric) == 2
    assert all(col.proto.show_border for col in app.get("column"))
    assert app.metric[1].delta == "+222"


def test_row_change_bars_use_calendar_days_and_the_last_run_each_day():
    df = pd.DataFrame({
        "RUN_STARTED_AT": pd.to_datetime(["2026-12-01 06:00", "2026-12-02 06:00", "2026-12-02 09:00", "2026-12-07 06:00"]),
        "ROW_COUNT": [100, 105, 120, 90],
    })
    bars = charts.row_count_change_chart(df).layer[0]
    assert bars.data["CHANGE"].tolist() == [20, -30]
    spec = bars.to_dict()
    assert spec["mark"]["width"] == {"band": 0.62}
    assert spec["encoding"]["x"]["timeUnit"] == "yearmonthdate"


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


def test_elapsed_labels_keep_short_waits_and_round_long_totals():
    assert [elapsed_label(v) for v in (None, float("nan"), 0, .01, 32.21, 59.99, 964, 3599.9, 49414.8, 75685.4)] == [
        "", "", "0s", "<0.1s", "32.2s", "1m 00s", "16m 04s", "1h 00m", "13h 44m", "21h 01m",
    ]


def test_duration_clock_sorts_beyond_a_day_and_keeps_missing_times_blank():
    times = pd.Series([360000, 75685.37, 0, 59.99, 49414.837, None])
    labels = duration_clock(times)
    assert labels.tolist() == ["100:00:00.0", "021:01:25.4", "000:00:00.0", "000:01:00.0", "013:43:34.8", ""]
    assert labels.iloc[:-1].sort_values().index.equals(times.dropna().sort_values().index)


def test_warehouse_comparisons_exclude_mixed_runs_and_partial_credits(monkeypatch):
    from services import compute_service

    data = pd.DataFrame([
        ("a", "Medium", 1, 150, 2, 1.2), ("b", "Medium", 1, 250, 1, 0.2),
        ("c", "Medium", 2, 1200, 2, 7.0), ("c", "Large", 2, 1200, 2, 3.0),
    ], columns=["INVOCATION_ID", "WAREHOUSE_SIZE", "SIZE_COUNT", "ELAPSED_S", "ATTRIBUTED", "CREDITS"])
    data = data.assign(JOB_TYPE="daily", SELECTION_ID="build", STATEMENTS=2, QUEUE_S=6.0, COMPUTE_S=100.0,
                       SCAN_GB=20, LOCAL_GB=1, REMOTE_GB=0, REFRESHED_AT=pd.Timestamp("2026-11-01"))
    monkeypatch.setattr(compute_service, "warehouse_runs", lambda days: data)
    app = AppTest.from_string("from page_modules import compute; compute.render()")
    app.session_state["section_compute"] = "Warehouse sizes"
    app.run()
    assert not app.exception
    summary, totals = [frame.value for frame in app.dataframe]
    assert len(summary) == 1 and summary.iloc[0]["ELAPSED_S"] == 200
    assert summary.iloc[0]["CREDITS"] == 1.2 and summary.iloc[0]["AVG_WAIT"] == 3
    assert totals["CREDITS"].sum() == 11.4
    assert "Only **Medium**" in app.markdown[0].value
    data.loc[1, "WAREHOUSE_SIZE"] = "Large"
    app.get("button_group")[0].set_value(["Warehouse sizes"])
    app.run()
    assert not app.exception
    assert len(app.dataframe[0].value) == 2
    assert app.dataframe[0].value["CREDITS"].isna().sum() == 1


def test_staging_review_labels_build_counts_and_source_time(monkeypatch):
    from services import compute_service

    data = pd.DataFrame([{"NAME": "stg_example", "DAILY_BUILDS": 6, "UNCHANGED": 5, "INPUTS": 3,
                          "SECONDS": 964, "LAST_INPUT_CHANGE_UTC": "2026-07-01 00:00:00"}])
    monkeypatch.setattr(compute_service, "unchanged_inputs", lambda days: data)
    app = AppTest.from_string("from page_modules import compute; compute.render()")
    app.session_state["section_compute"] = "Unchanged inputs"
    app.run()
    assert not app.exception
    assert "5 of 6 daily builds flagged across 3 source tables" in app.markdown[1].value
    assert "16m 04s" in app.markdown[1].value
    assert app.dataframe[0].value.iloc[0]["LAST_INPUT_CHANGE_UTC"].hour == 1


def test_compute_credit_share_keeps_unattributed_rows(monkeypatch):
    from services import compute_service

    data = pd.DataFrame(
        {
            "UNIQUE_ID": ["model.x.one", "model.x.two", "model.x.three"],
            "JOB_TYPE": ["daily"] * 3,
            "REMOVED": [False, True, False],
            "REFRESHED_AT": [pd.Timestamp("2026-12-01")] * 3,
            "BUILDS": [1] * 3,
            "CREDITS": [0.1, 0.3, None],
            "ATTRIBUTED": [1, 1, 0],
            "STATEMENTS": [1] * 3,
            "SCAN_GB": [2.0] * 3,
            "LOCAL_GB": [0.0] * 3,
            "REMOTE_GB": [0.0] * 3,
            "QUEUE_S": [49414.8, 0.0, None],
            "COMPUTE_S": [75685.4, 0.1, None],
        }
    )
    monkeypatch.setattr(compute_service, "compute_summary", lambda *args: data)
    app = AppTest.from_string("from page_modules import compute; compute.render()").run()
    assert not app.exception
    rows = app.dataframe[0].value
    assert len(rows) == 3
    assert rows.iloc[0]["SHARE"] == 0.25
    assert pd.isna(rows.iloc[2]["SHARE"])
    assert rows.iloc[1]["NAME"] == "two (removed)"
    assert rows["QUEUE_S"].tolist() == ["13:43:34.8", "00:00:00.0", ""]
    assert rows["COMPUTE_S"].tolist() == ["21:01:25.4", "00:00:00.1", ""]


def test_switching_jobs_resets_invalid_comparison_date(monkeypatch):
    monkeypatch.setattr(detail, "compute_history", lambda *args: None)
    app = AppTest.from_string("""
import pandas as pd
import streamlit as st
from components import nav, detail

def model(uid):
    runs = pd.DataFrame([{
        "AT": pd.Timestamp("2026-12-01") + pd.Timedelta(days=n),
        "INVOCATION_ID": str(n), "STATUS": "success", "EXECUTION_TIME": float(n),
        "GIT_SHA": "abc", "JOB_TYPE": "daily" if n < 4 else "weekly",
        "COMMAND": "build", "SELECTION": "a", "FULL_REFRESH": False,
    } for n in reversed(range(8))])
    detail.performance(uid, runs)

st.navigation([nav.page(lambda: None, "Models", ":material/home:", {"model": model}, default=True)]).run()
""")
    app.query_params["model"] = "some"
    app.run()
    assert not app.exception
    assert app.selectbox[1].value.day == 7
    app.selectbox[0].select("Daily build").run()
    assert not app.exception
    assert app.selectbox[1].value.day == 3
    assert app.dataframe[0].value.iloc[0]["Before"] == 0.5


def test_removed_model_keeps_historical_runs(monkeypatch):
    from page_modules import model_detail

    history = pd.DataFrame(
        {
            "NAME": ["old_model"],
            "GENERATED_AT": ["2026-12-01"],
            "STATUS": ["success"],
            "JOB_TYPE": ["daily"],
            "GIT_SHA": ["abc"],
            "EXECUTION_TIME": [7.0],
            "INVOCATION_ID": ["x"],
        }
    )
    monkeypatch.setattr(model_detail, "get_model_details", lambda uid: pd.DataFrame())
    monkeypatch.setattr(model_detail, "get_model_run_history", lambda *args: history)
    monkeypatch.setattr(ui, "section", lambda *args: "Runs")
    app = AppTest.from_string(
        "from page_modules import model_detail; model_detail.render('model.x.old_model')"
    ).run()
    assert not app.exception
    assert "Removed" in app.info[0].value
    assert app.dataframe[0].value.iloc[0]["EXECUTION_TIME"] == 7.0


def test_no_owner_fallback_without_viewer_connection(monkeypatch):
    import database
    from services import compute_service

    def forbidden(*args):
        raise AssertionError("Compute must never use the owner connection")

    monkeypatch.setattr(database, "run_query", forbidden)
    monkeypatch.setattr(database.st, "session_state", {})
    assert compute_service.compute_summary(7) is None
    assert compute_service.warehouse_runs(7) is None
    assert compute_service.compute_history("model.x.some", 7) is None
    assert compute_service.repeated_reads(7) is None


def test_parent_lookup_includes_seeds_and_snapshots(monkeypatch):
    import sqlite3

    from config import ELEMENTARY_SCHEMA
    from services import tests_service

    with sqlite3.connect(":memory:") as db:
        db.create_function("CONCAT_WS", -1, lambda sep, *values: sep.join(values))
        db.create_function("CONTAINS", 2, lambda text, term: term in text)
        db.create_function("STARTSWITH", 2, str.startswith)
        db.execute("""CREATE TABLE dbt_tests (unique_id, name, short_name, test_column_name,
                    original_path, parent_model_unique_id)""")
        for kind in ("model", "seed", "snapshot"):
            db.execute(f"""CREATE TABLE dbt_{kind}s (unique_id, name, alias, database_name, schema_name,
                       original_path, path)""")
            db.execute(f"INSERT INTO dbt_{kind}s VALUES (?, ?, 'alias', 'db', 'schema', '', '')", (kind, kind))
            db.execute("INSERT INTO dbt_tests VALUES (?, 'check', 'check', 'col', '', ?)", (f"test.{kind}", kind))

        def read(sql, params):
            return pd.read_sql_query(sql.replace(f"{ELEMENTARY_SCHEMA}.", ""), db, params=params)

        monkeypatch.setattr(explorer, "run_query", read)
        for kind in ("model", "seed", "snapshot"):
            assert explorer.search(f"test.{kind}").iloc[0]["context"] == f"{kind} · col"
        assert len(db.execute(tests_service.TEST_PARENTS.replace(f"{ELEMENTARY_SCHEMA}.", "")).fetchall()) == 3


def test_compute_uses_viewer_cursor_without_sharing_results(monkeypatch):
    from unittest.mock import MagicMock

    from snowflake.connector import ProgrammingError

    import database

    viewer = MagicMock()
    cursor = viewer.cursor.return_value.__enter__.return_value
    cursor.fetch_pandas_all.return_value = pd.DataFrame({"CREDITS": [1.5]})
    monkeypatch.setattr(database.st, "session_state", {"_compute_connection": viewer})
    assert database.compute_query("SELECT ?", (1,)).iloc[0]["CREDITS"] == 1.5
    cursor.execute.assert_called_once_with("SELECT ?", (1,))
    cursor.execute.side_effect = ProgrammingError("insufficient privileges", errno=3001)
    assert database.compute_query("SELECT ?", (1,)) is None
