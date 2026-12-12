"""Read only the restricted production summaries in the observability schema."""

from config import ELEMENTARY_SCHEMA
from database import compute_query, optional_query
from services.jobs_service import job_type_sql


def compute_summary(days):
    return compute_query(
        f"""
        SELECT c.unique_id, {job_type_sql()} AS job_type,
            BOOLOR_AGG(c.removed) AS removed, MAX(c.refreshed_at) AS refreshed_at,
            COUNT(DISTINCT c.invocation_id) AS builds,
            SUM(c.statements) AS statements, SUM(c.attributed) AS attributed,
            SUM(c.credits) AS credits, SUM(c.scan_gb) AS scan_gb,
            SUM(c.local_gb) AS local_gb, SUM(c.remote_gb) AS remote_gb,
            SUM(c.queue_s) AS queue_s, SUM(c.compute_s) AS compute_s
        FROM {ELEMENTARY_SCHEMA}.dbt_node_compute c
        JOIN {ELEMENTARY_SCHEMA}.dbt_invocations i USING (invocation_id)
        WHERE c.run_at >= DATEADD(day, ?, SYSDATE())
        GROUP BY 1, 2 ORDER BY credits DESC NULLS LAST
    """,
        (-days,),
    )


def warehouse_runs(days):
    """Keep mixed-size invocations in spend totals but out of size comparisons."""
    return compute_query(
        f"""
        SELECT c.invocation_id, c.warehouse_size, {job_type_sql()} AS job_type,
            CONCAT_WS(' ', i.command, IFF(i.full_refresh, '--full-refresh', ''),
                COALESCE('--selector ' || NULLIF(i.yaml_selector, ''), ''),
                COALESCE('--select ' || NULLIF(i.selected, ''), '')) AS selection_id,
            COUNT(*) OVER (PARTITION BY c.invocation_id) AS size_count,
            MAX(c.refreshed_at) AS refreshed_at, MAX(c.run_at) AS run_at,
            MAX(DATEDIFF(second, i.run_started_at::timestamp_ntz, i.run_completed_at::timestamp_ntz)) AS elapsed_s,
            SUM(c.statements) AS statements, SUM(c.attributed) AS attributed,
            SUM(c.credits) AS credits, SUM(c.scan_gb) AS scan_gb,
            SUM(c.local_gb) AS local_gb, SUM(c.remote_gb) AS remote_gb,
            SUM(c.queue_s) AS queue_s, SUM(c.compute_s) AS compute_s
        FROM {ELEMENTARY_SCHEMA}.dbt_node_compute c
        JOIN {ELEMENTARY_SCHEMA}.dbt_invocations i USING (invocation_id)
        WHERE c.run_at >= DATEADD(day, ?, SYSDATE())
        GROUP BY 1, 2, 3, 4 ORDER BY run_at DESC
    """,
        (-days,),
    )


def compute_history(unique_id, days):
    return compute_query(
        f"""
        SELECT invocation_id, MAX(refreshed_at) AS refreshed_at,
            LISTAGG(warehouse_size, ', ') WITHIN GROUP (ORDER BY warehouse_size) AS sizes,
            SUM(statements) AS statements, SUM(attributed) AS attributed, SUM(credits) AS credits,
            SUM(scan_gb) AS scan_gb, SUM(local_gb) AS local_gb, SUM(remote_gb) AS remote_gb,
            SUM(queue_s) AS queue_s, SUM(compute_s) AS compute_s
        FROM {ELEMENTARY_SCHEMA}.dbt_node_compute
        WHERE unique_id = ? AND run_at >= DATEADD(day, ?, SYSDATE())
        GROUP BY invocation_id
    """,
        (unique_id, -days),
    )


def repeated_reads(days):
    """Classify overlap per consumer and invocation before filtering for repeated views."""
    return compute_query(
        f"""
        WITH refs AS (
            SELECT *, COUNT(*) OVER (PARTITION BY invocation_id, consumer_id) AS tracked_views
            FROM {ELEMENTARY_SCHEMA}.dbt_view_reads
            WHERE run_at >= DATEADD(day, ?, SYSDATE())
        ), builds AS (
            SELECT unique_id, invocation_id, BOOLOR_AGG(removed) AS removed, MAX(refreshed_at) AS refreshed_at,
                COUNT(DISTINCT consumer_id) AS consumers,
                SUM(statements) AS statements,
                SUM(IFF(tracked_views = 1, scan_gb, 0)) AS single_gb,
                SUM(IFF(tracked_views > 1, scan_gb, 0)) AS shared_gb
            FROM refs GROUP BY 1, 2
        )
        SELECT unique_id, BOOLOR_AGG(removed) AS removed, MAX(refreshed_at) AS refreshed_at,
            COUNT(*) AS builds, COUNT_IF(statements > 1) AS repeated,
            MAX(consumers) AS max_consumers, SUM(statements) AS statements, SUM(statements - 1) AS repeat_reads,
            SUM(single_gb) AS single_gb, SUM(shared_gb) AS shared_gb,
            SUM(shared_gb) / NULLIF(SUM(shared_gb + single_gb), 0) AS shared_share
        FROM builds GROUP BY 1 HAVING COUNT_IF(statements > 1) > 0 ORDER BY repeat_reads DESC, unique_id
    """,
        (-days,),
    )


def unchanged_inputs(days):
    """Adapted from dbt-analytics/scripts/snowflake/preview_daily_staging_reuse.sql."""
    return optional_query(
        f"""
    with recursive
    models as (
        select unique_id, name, schema_name, materialization, depends_on_nodes
        from {ELEMENTARY_SCHEMA}.dbt_models
        where package_name = 'wnl_analytics' and database_name = 'STAGING'
    ),

    -- Follow the deployed graph through staging and raw models to each source.
    -- An unresolved parent (including a seed or another layer) blocks reuse.
    edges as (
        select m.unique_id, d.value::varchar as parent_id
        from models m,
            lateral flatten(input => parse_json(m.depends_on_nodes), outer => true) d
    ),

    lineage (model_id, parent_id) as (
        select m.unique_id, e.parent_id
        from models m
        join edges e on m.unique_id = e.unique_id
        where m.materialization = 'table'
        union all
        select l.model_id, e.parent_id
        from lineage l
        join edges e on l.parent_id = e.unique_id
    ),

    leaves as (
        select distinct l.model_id, l.parent_id
        from lineage l
        left join models m on l.parent_id = m.unique_id
        where m.unique_id is null
    ),

    -- The hourly snapshot records the underlying objects, not the DATA_LAKE
    -- views recreated at 03:00. Reject ambiguous, missing or stale mappings.
    sources as (
        select data_lake_object_fqn, table_type, last_altered, snapshot_timestamp_utc
        from data_lake.meta.source_freshness
        qualify count(*) over (partition by data_lake_object_fqn) = 1
    ),

    inputs as (
        select
            l.model_id,
            count(*) as inputs,
            count(f.last_altered) as mapped_tables,
            max(convert_timezone('UTC', f.last_altered)::timestamp_ntz) as last_input_change_utc,
            min(f.snapshot_timestamp_utc) as snapshot_utc
        from leaves l
        left join {ELEMENTARY_SCHEMA}.dbt_sources s on l.parent_id = s.unique_id
        left join sources f on s.relation_name = f.data_lake_object_fqn
            and f.table_type = 'BASE TABLE'
        group by l.model_id
    ),

    -- Include weekly, full and deploy runs when finding the previous result.
    history as (
        select
            r.unique_id,
            r.execution_time,
            r.status,
            i.selected,
            i.yaml_selector,
            i.full_refresh,
            i.run_started_at::timestamp_ntz as started_utc,
            lag(iff(r.status = 'success', i.run_started_at::timestamp_ntz, null)) ignore nulls
                over (partition by r.unique_id order by i.run_started_at::timestamp_ntz) as previous_success_utc
        from {ELEMENTARY_SCHEMA}.dbt_run_results r
        join {ELEMENTARY_SCHEMA}.dbt_invocations i using (invocation_id)
        join inputs x on x.model_id = r.unique_id
        where i.command = 'build' and i.target_name = 'prod'
            and i.run_started_at::timestamp_ntz >= dateadd(day, ?, sysdate())
    ),
    daily as (
        select h.unique_id, h.execution_time, x.inputs, x.last_input_change_utc,
            x.inputs = x.mapped_tables
            and x.snapshot_utc between dateadd(hour, -2, sysdate()) and sysdate()
            and x.snapshot_utc >= h.started_utc
            and x.last_input_change_utc < h.previous_success_utc as unchanged_inputs
        from history h join inputs x on x.model_id = h.unique_id
        where h.started_utc >= dateadd(day, ?, sysdate())
            and (h.selected like '+tag:daily source:olids+ %' or h.yaml_selector = 'daily_reuse')
            and not h.full_refresh and h.status = 'success'
    )
    select d.unique_id, m.name, d.inputs, d.last_input_change_utc, count(*) as daily_builds,
        count_if(d.unchanged_inputs) as unchanged,
        sum(iff(d.unchanged_inputs, d.execution_time, 0)) as seconds
    from daily d join models m on m.unique_id = d.unique_id
    group by all having count_if(d.unchanged_inputs) > 0 order by seconds desc
    """,
        (-days - 7, -days),
    )
