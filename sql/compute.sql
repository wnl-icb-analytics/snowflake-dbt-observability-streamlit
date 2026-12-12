-- Keep the private cache out of the observability schema's future table grants.
USE ROLE DATA_PLATFORM_MANAGER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE WH_NCL_ENGINEERING_XS;

CREATE TRANSIENT TABLE IF NOT EXISTS ACCOUNT_ADMIN.COST_MANAGEMENT.DBT_COMPUTE_CACHE (
    invocation_id VARCHAR, unique_id VARCHAR, run_at TIMESTAMP_NTZ,
    warehouse_size VARCHAR, consumer_id VARCHAR, statements NUMBER, attributed NUMBER,
    credits FLOAT, scan_gb FLOAT, local_gb FLOAT, remote_gb FLOAT, queue_s FLOAT, compute_s FLOAT,
    refreshed_at TIMESTAMP_NTZ
) DATA_RETENTION_TIME_IN_DAYS = 0;

-- Bootstrap 31 days, then replay two days for late credit attribution.
-- Retain older rows in the same atomic statement so a failure leaves the last snapshot usable.
CREATE OR REPLACE TASK ACCOUNT_ADMIN.COST_MANAGEMENT.REFRESH_DBT_COMPUTE
    WAREHOUSE = WH_NCL_ENGINEERING_XS
    SCHEDULE = '180 MINUTE'
    USER_TASK_TIMEOUT_MS = 300000
AS
DECLARE
    as_of_utc TIMESTAMP_NTZ DEFAULT SYSDATE();
    cutoff TIMESTAMP_NTZ;
    query_start TIMESTAMP_TZ;
BEGIN
    SELECT GREATEST(DATEADD(day, -31, :as_of_utc),
                    COALESCE(DATEADD(day, -2, MAX(refreshed_at)), DATEADD(day, -31, :as_of_utc)))
        INTO :cutoff FROM ACCOUNT_ADMIN.COST_MANAGEMENT.DBT_COMPUTE_CACHE;

    query_start := TO_TIMESTAMP_TZ(TO_VARCHAR(cutoff, 'YYYY-MM-DD HH24:MI:SS.FF9') || ' +00:00');

    INSERT OVERWRITE INTO ACCOUNT_ADMIN.COST_MANAGEMENT.DBT_COMPUTE_CACHE
    WITH executions AS (
        SELECT DISTINCT r.invocation_id, r.unique_id, i.command,
            i.run_started_at::timestamp_ntz AS started_at, i.run_completed_at::timestamp_ntz AS ended_at
        FROM DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_RUN_RESULTS r
        JOIN DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_INVOCATIONS i USING (invocation_id)
        WHERE i.target_name = 'prod' AND i.command IN ('run', 'build', 'test')
            AND r.status <> 'skipped' AND r.resource_type IN ('model', 'test')
            AND i.run_started_at::timestamp_ntz >= :cutoff
    ), statements AS (
        SELECT q.query_id, CONVERT_TIMEZONE('UTC', q.start_time)::timestamp_ntz AS started_at,
            REGEXP_SUBSTR(q.query_text, '"node_id": "((model|test)[.]wnl_analytics[.][A-Za-z0-9_.]+)"', 1, 1, 'e', 1) AS node_id,
            IFF(q.bytes_scanned > 0, REGEXP_SUBSTR_ALL(LOWER(REPLACE(q.query_text, '"', '')),
                '(from|join)\\s+((staging|modelling)\\.\\w+\\.\\w+)', 1, 1, 'e', 2), NULL) AS relations,
            q.warehouse_size, q.bytes_scanned, q.bytes_spilled_to_local_storage, q.bytes_spilled_to_remote_storage,
            q.queued_overload_time + q.queued_provisioning_time + q.queued_repair_time AS queued_ms,
            q.execution_time, a.credits_attributed_compute AS credits
        FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q
        LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a
            ON q.query_id = a.query_id AND a.start_time >= :query_start
        WHERE q.start_time >= :query_start
            AND q.query_tag = 'dbt_analytics_prod' AND q.role_name = 'DBT_ADMIN'
            AND q.warehouse_size IS NOT NULL
            AND q.query_type IN ('SELECT', 'CREATE_TABLE_AS_SELECT', 'INSERT', 'MERGE', 'DELETE', 'UPDATE')
    ), linked AS (
        SELECT r.invocation_id, r.unique_id, r.command, r.started_at AS run_at, q.*
        FROM statements q
        JOIN executions r ON q.node_id = r.unique_id AND q.started_at BETWEEN r.started_at AND r.ended_at
        QUALIFY COUNT(*) OVER (PARTITION BY q.query_id) = 1
    ), reads AS (
        SELECT l.invocation_id, l.run_at, l.unique_id AS consumer_id, l.bytes_scanned, f.value::varchar AS relation_name
        FROM linked l, LATERAL FLATTEN(input => ARRAY_DISTINCT(l.relations)) f
        WHERE l.command = 'build'
    )
    SELECT invocation_id, unique_id, run_at, warehouse_size, NULL,
        COUNT(*), COUNT(credits), SUM(credits), SUM(bytes_scanned) / 1e9,
        SUM(bytes_spilled_to_local_storage) / 1e9, SUM(bytes_spilled_to_remote_storage) / 1e9,
        SUM(queued_ms) / 1000.0, SUM(execution_time) / 1000.0, :as_of_utc
    FROM linked GROUP BY invocation_id, unique_id, run_at, warehouse_size
    UNION ALL
    SELECT r.invocation_id, m.unique_id, r.run_at, NULL, r.consumer_id, COUNT(*),
        NULL, NULL, SUM(r.bytes_scanned) / 1e9, NULL, NULL, NULL, NULL, :as_of_utc
    FROM reads r
    JOIN DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_MODELS m
        ON LOWER(m.database_name || '.' || m.schema_name || '.' || m.alias) = r.relation_name
    WHERE m.materialization = 'view' AND m.package_name = 'wnl_analytics'
    GROUP BY r.invocation_id, m.unique_id, r.run_at, r.consumer_id
    UNION ALL
    SELECT * REPLACE (:as_of_utc AS refreshed_at)
    FROM ACCOUNT_ADMIN.COST_MANAGEMENT.DBT_COMPUTE_CACHE
    WHERE run_at >= DATEADD(day, -31, :as_of_utc) AND run_at < :cutoff;
END;

-- The role predicate also protects rows before the inherited reader grant is revoked.
CREATE OR REPLACE SECURE VIEW DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_NODE_COMPUTE AS
SELECT c.invocation_id, c.unique_id, c.run_at, c.warehouse_size, c.statements, c.attributed,
    c.credits, c.scan_gb, c.local_gb, c.remote_gb, c.queue_s, c.compute_s, c.refreshed_at,
    (c.unique_id LIKE 'model.%' AND m.unique_id IS NULL) AS removed
FROM ACCOUNT_ADMIN.COST_MANAGEMENT.DBT_COMPUTE_CACHE c
LEFT JOIN DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_MODELS m ON c.unique_id = m.unique_id
WHERE c.consumer_id IS NULL AND IS_ROLE_IN_SESSION('ENGINEER');

CREATE OR REPLACE SECURE VIEW DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_VIEW_READS AS
SELECT c.unique_id, c.invocation_id, c.run_at, c.consumer_id, c.statements, c.scan_gb,
    c.refreshed_at, m.unique_id IS NULL AS removed
FROM ACCOUNT_ADMIN.COST_MANAGEMENT.DBT_COMPUTE_CACHE c
LEFT JOIN DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_MODELS m ON c.unique_id = m.unique_id
WHERE c.consumer_id IS NOT NULL AND IS_ROLE_IN_SESSION('ENGINEER');

REVOKE SELECT ON VIEW DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_NODE_COMPUTE
    FROM DATABASE ROLE DATA_LAKE__NCL.SC__DBT_OBSERVABILITY__READER;
REVOKE SELECT ON VIEW DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_VIEW_READS
    FROM DATABASE ROLE DATA_LAKE__NCL.SC__DBT_OBSERVABILITY__READER;
GRANT SELECT ON VIEW DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_NODE_COMPUTE TO ROLE ENGINEER;
GRANT SELECT ON VIEW DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_VIEW_READS TO ROLE ENGINEER;

ALTER TASK ACCOUNT_ADMIN.COST_MANAGEMENT.REFRESH_DBT_COMPUTE RESUME;
EXECUTE TASK ACCOUNT_ADMIN.COST_MANAGEMENT.REFRESH_DBT_COMPUTE;
