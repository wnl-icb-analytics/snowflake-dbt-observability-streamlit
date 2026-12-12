"""Test result queries."""

from config import DEFAULT_LOOKBACK_DAYS, ELEMENTARY_SCHEMA
from database import run_query
from services.jobs_service import job_type_sql

# Generic tests can target any of the three relation types.
TEST_PARENTS = " UNION ALL ".join(
    f"SELECT unique_id, name, alias, database_name, schema_name FROM {ELEMENTARY_SCHEMA}.dbt_{kind}"
    for kind in ("models", "seeds", "snapshots")
)


def get_tests_summary(days: int = DEFAULT_LOOKBACK_DAYS, model_id=None):
    """Start with the manifest so unexecuted tests remain searchable."""
    query = f"""
    WITH tests AS (
        SELECT t.unique_id, COALESCE(t.short_name, t.name) AS test_name, t.test_column_name,
            COALESCE(t.test_namespace, t.type) AS test_namespace, t.severity, m.name AS table_name,
            COALESCE(m.schema_name, t.schema_name) AS schema_name, t.original_path
        FROM {ELEMENTARY_SCHEMA}.dbt_tests t
        LEFT JOIN ({TEST_PARENTS}) m ON m.unique_id = t.parent_model_unique_id
        {"WHERE t.parent_model_unique_id = ?" if model_id else ""}
    ), stats AS (
        SELECT r.test_unique_id, MAX_BY(r.status, r.detected_at) AS latest_status,
            MAX_BY(IFF(r.status <> 'skipped', r.status, NULL), IFF(r.status <> 'skipped', r.detected_at, NULL)) AS last_execution,
            MAX(r.detected_at) AS last_run, COUNT_IF(r.status <> 'skipped') AS executions,
            COUNT_IF(r.status = 'pass') AS passes, COUNT_IF(r.status IN ('fail', 'error')) AS failures,
            COUNT_IF(r.status = 'warn') AS warnings, COUNT_IF(r.status = 'skipped') AS skips,
            SUM(IFF(r.status <> 'skipped', d.execution_time, NULL)) AS total_time,
            MEDIAN(IFF(r.status <> 'skipped', d.execution_time, NULL)) AS median_time
        FROM {ELEMENTARY_SCHEMA}.elementary_test_results r
        JOIN tests t ON t.unique_id = r.test_unique_id
        LEFT JOIN {ELEMENTARY_SCHEMA}.dbt_run_results d
            ON d.unique_id = r.test_unique_id AND d.invocation_id = r.invocation_id
        WHERE r.detected_at >= DATEADD(day, -{days}, SYSDATE())
        GROUP BY r.test_unique_id
    )
    SELECT t.*, t.unique_id AS test_unique_id, COALESCE(s.latest_status, 'no_runs') AS latest_status,
        s.last_run, s.last_execution, COALESCE(s.executions, 0) AS executions, s.passes / NULLIF(s.executions, 0) AS pass_rate,
        COALESCE(s.failures, 0) AS failures, COALESCE(s.warnings, 0) AS warnings,
        COALESCE(s.skips, 0) AS skips, s.total_time, s.median_time
    FROM tests t LEFT JOIN stats s ON t.unique_id = s.test_unique_id
    ORDER BY failures DESC, warnings DESC, t.test_name
    """
    return run_query(query, (model_id,) if model_id else ())


def get_test_run_history(test_unique_id: str, days: int = DEFAULT_LOOKBACK_DAYS):
    query = f"""
    SELECT r.test_unique_id, r.test_name, r.invocation_id, r.status, r.failures, r.detected_at,
        r.test_results_description, r.test_results_query, r.failed_row_count, r.result_rows,
        r.test_params, r.table_name, r.column_name, d.execution_time, i.git_sha, i.full_refresh,
        COALESCE(i.yaml_selector, i.selected) AS selection, i.command, {job_type_sql()} AS job_type
    FROM {ELEMENTARY_SCHEMA}.elementary_test_results r
    LEFT JOIN {ELEMENTARY_SCHEMA}.dbt_run_results d
        ON d.unique_id = r.test_unique_id AND d.invocation_id = r.invocation_id
    LEFT JOIN {ELEMENTARY_SCHEMA}.dbt_invocations i ON i.invocation_id = r.invocation_id
    WHERE r.test_unique_id = ? AND r.detected_at >= DATEADD(day, -{days}, SYSDATE())
    ORDER BY r.detected_at DESC
    """
    return run_query(query, (test_unique_id,))


def get_models_without_tests():
    """Get models that have no associated tests."""
    query = f"""
    WITH tested_models AS (
        SELECT DISTINCT parent_model_unique_id
        FROM {ELEMENTARY_SCHEMA}.dbt_tests
        WHERE parent_model_unique_id IS NOT NULL
    )
    SELECT
        m.unique_id,
        m.name,
        m.schema_name,
        m.database_name,
        COALESCE(m.original_path, m.path) as model_path
    FROM {ELEMENTARY_SCHEMA}.dbt_models m
    LEFT JOIN tested_models t ON m.unique_id = t.parent_model_unique_id
    WHERE t.parent_model_unique_id IS NULL
    ORDER BY m.schema_name, m.name
    """
    return run_query(query)


def get_test_details(test_unique_id: str):
    """Keep historical links working after a test is removed."""
    query = f"""
    WITH latest AS (
        SELECT * FROM {ELEMENTARY_SCHEMA}.elementary_test_results
        WHERE test_unique_id = ? ORDER BY detected_at DESC LIMIT 1
    ), manifest AS (
        SELECT * FROM {ELEMENTARY_SCHEMA}.dbt_tests WHERE unique_id = ?
    )
    SELECT COALESCE(t.unique_id, r.test_unique_id) AS test_unique_id,
        COALESCE(t.name, r.test_name) AS test_name, t.short_name,
        COALESCE(t.test_namespace, t.type, r.test_type) AS test_namespace,
        COALESCE(m.name, r.table_name) AS table_name, COALESCE(m.schema_name, r.schema_name) AS schema_name,
        COALESCE(t.test_column_name, r.column_name) AS test_column_name,
        COALESCE(t.test_params, r.test_params) AS test_params, t.severity, t.description,
        t.parent_model_unique_id, t.tags, t.original_path, m.database_name AS model_database,
        m.schema_name AS model_schema, COALESCE(m.alias, m.name) AS model_relation
    FROM manifest t FULL JOIN latest r ON t.unique_id = r.test_unique_id
    LEFT JOIN ({TEST_PARENTS}) m ON t.parent_model_unique_id = m.unique_id
    """
    return run_query(query, (test_unique_id, test_unique_id))
