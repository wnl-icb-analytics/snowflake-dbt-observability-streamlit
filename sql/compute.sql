-- Run as DATA_PLATFORM_MANAGER. The schema's future SELECT grant covers ENGINEER.
USE ROLE DATA_PLATFORM_MANAGER;
USE SECONDARY ROLES NONE;
USE SCHEMA DATA_LAKE__NCL.DBT_OBSERVABILITY;

-- Keep account-wide SQL, query ids and user details behind the secure view.
-- dbt can record the final ALTER or COMMIT, so match the dbt node comment.
CREATE OR REPLACE SECURE VIEW DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_NODE_COMPUTE AS
WITH executions AS (
    SELECT DISTINCT r.invocation_id, r.unique_id,
        i.run_started_at::timestamp_ntz AS started_at, i.run_completed_at::timestamp_ntz AS ended_at
    FROM DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_RUN_RESULTS r
    JOIN DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_INVOCATIONS i USING (invocation_id)
    WHERE i.target_name = 'prod' AND i.command IN ('run', 'build', 'test')
        AND r.status <> 'skipped' AND r.resource_type IN ('model', 'test')
        AND i.run_started_at::timestamp_ntz >= DATEADD(day, -31, SYSDATE())
), statements AS (
    SELECT q.query_id, CONVERT_TIMEZONE('UTC', q.start_time)::timestamp_ntz AS started_at,
        REGEXP_SUBSTR(q.query_text, '"node_id": "((model|test)[.]wnl_analytics[.][A-Za-z0-9_.]+)"', 1, 1, 'e', 1) AS node_id,
        q.warehouse_size, q.bytes_scanned, q.bytes_spilled_to_local_storage, q.bytes_spilled_to_remote_storage,
        q.queued_overload_time + q.queued_provisioning_time + q.queued_repair_time AS queued_ms,
        q.execution_time, a.credits_attributed_compute AS credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q
    LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a
        ON q.query_id = a.query_id AND a.start_time >= DATEADD(day, -31, CURRENT_TIMESTAMP())
    WHERE q.start_time >= DATEADD(day, -31, CURRENT_TIMESTAMP())
        AND q.query_tag = 'dbt_analytics_prod' AND q.role_name = 'DBT_ADMIN'
        AND q.warehouse_size IS NOT NULL
        AND q.query_type IN ('SELECT', 'CREATE_TABLE_AS_SELECT', 'INSERT', 'MERGE', 'DELETE', 'UPDATE')
), linked AS (
    SELECT r.invocation_id, r.unique_id, r.started_at AS run_at, q.*
    FROM statements q
    JOIN executions r ON q.node_id = r.unique_id AND q.started_at BETWEEN r.started_at AND r.ended_at
    QUALIFY COUNT(*) OVER (PARTITION BY q.query_id) = 1
)
SELECT invocation_id, unique_id, run_at, warehouse_size,
    COUNT(*) AS statements, COUNT(credits) AS attributed, SUM(credits) AS credits,
    SUM(bytes_scanned) / 1e9 AS scan_gb, SUM(bytes_spilled_to_local_storage) / 1e9 AS local_gb,
    SUM(bytes_spilled_to_remote_storage) / 1e9 AS remote_gb,
    SUM(queued_ms) / 1000.0 AS queue_s, SUM(execution_time) / 1000.0 AS compute_s
FROM linked
GROUP BY invocation_id, unique_id, run_at, warehouse_size;

-- Count each direct view once per statement. A statement can read many views.
CREATE OR REPLACE SECURE VIEW DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_VIEW_READS AS
WITH queries AS (
    SELECT query_id, CONVERT_TIMEZONE('UTC', start_time)::timestamp_ntz AS started_at,
        REGEXP_SUBSTR(query_text, '"node_id": "((model|test)[.]wnl_analytics[.][A-Za-z0-9_.]+)"', 1, 1, 'e', 1) AS node_id,
        REGEXP_SUBSTR_ALL(LOWER(REPLACE(query_text, '"', '')),
            '(from|join)\\s+((staging|modelling)\\.\\w+\\.\\w+)', 1, 1, 'e', 2) AS relations,
        bytes_scanned
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD(day, -31, CURRENT_TIMESTAMP())
        AND query_tag = 'dbt_analytics_prod' AND role_name = 'DBT_ADMIN' AND bytes_scanned > 0
        AND query_type IN ('SELECT', 'CREATE_TABLE_AS_SELECT', 'INSERT', 'MERGE', 'DELETE', 'UPDATE')
), linked AS (
    SELECT i.invocation_id, i.run_started_at::timestamp_ntz AS run_at, q.*
    FROM queries q
    JOIN DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_RUN_RESULTS r ON r.unique_id = q.node_id
    JOIN DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_INVOCATIONS i ON i.invocation_id = r.invocation_id
    WHERE i.target_name = 'prod' AND i.command = 'build' AND r.status <> 'skipped'
        AND i.run_started_at::timestamp_ntz >= DATEADD(day, -31, SYSDATE())
        AND q.started_at BETWEEN i.run_started_at::timestamp_ntz AND i.run_completed_at::timestamp_ntz
    QUALIFY COUNT(*) OVER (PARTITION BY q.query_id) = 1
), reads AS (
    SELECT l.invocation_id, l.run_at, l.node_id, l.bytes_scanned, f.value::varchar AS relation_name
    FROM linked l, LATERAL FLATTEN(input => ARRAY_DISTINCT(l.relations)) f
)
SELECT m.unique_id, r.invocation_id, r.run_at, r.node_id AS consumer_id,
    COUNT(*) AS statements, SUM(r.bytes_scanned) / 1e9 AS scan_gb
FROM reads r
JOIN DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_MODELS m
    ON LOWER(m.database_name || '.' || m.schema_name || '.' || m.alias) = r.relation_name
WHERE m.materialization = 'view' AND m.package_name = 'wnl_analytics'
GROUP BY m.unique_id, r.invocation_id, r.run_at, r.node_id;
