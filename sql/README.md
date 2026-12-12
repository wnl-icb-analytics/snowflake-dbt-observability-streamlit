# Snowflake compute views

## Rollout

1. Run [compute.sql](compute.sql) as `DATA_PLATFORM_MANAGER`. This creates the
   private cache and starts the refresh task on `WH_NCL_ENGINEERING_XS`.
   Wait for the first successful refresh before checking row counts.
2. Run [caller_grants.sql](caller_grants.sql) with `MANAGE CALLER GRANTS` after
   each replacement of the views. This allows the app to use the viewer's existing
   privileges on just the listed objects.
3. Deploy the app on the Snowflake container runtime with Streamlit 1.53.1 or later.
   Keep the owner as `ENGINEER`. Check the Compute page with both default roles below.

The two secure views live in `DATA_LAKE__NCL.DBT_OBSERVABILITY`. The schema gives
future tables and views to roles inherited by `ANALYST`. The script revokes that
reader grant on both views, grants `SELECT` to `ENGINEER` and checks the role
hierarchy inside the views. The underlying summaries stay in the existing
restricted `ACCOUNT_ADMIN.COST_MANAGEMENT` schema.

The app reads these metrics using [restricted caller's rights](https://docs.snowflake.com/en/developer-guide/streamlit/features/restricted-callers-rights).
Snowflake uses the viewer's default role. Changing the selected Snowsight role
does not change this connection. The rest of the dashboard uses the existing
owner connection. Missing caller access leaves dbt timings available.

## Verification

Check that the task succeeds, the views are owned by `DATA_PLATFORM_MANAGER`
and only `ENGINEER` has a direct `SELECT` grant.

```sql
USE ROLE DATA_PLATFORM_MANAGER;
USE SCHEMA DATA_LAKE__NCL.DBT_OBSERVABILITY;
SHOW GRANTS ON VIEW DBT_NODE_COMPUTE;
SHOW GRANTS ON VIEW DBT_VIEW_READS;
SELECT state, completed_time, error_message
FROM TABLE(ACCOUNT_ADMIN.INFORMATION_SCHEMA.TASK_HISTORY(
    TASK_NAME => 'REFRESH_DBT_COMPUTE', RESULT_LIMIT => 5))
ORDER BY scheduled_time DESC;

USE ROLE ENGINEER;
USE SECONDARY ROLES NONE;
USE WAREHOUSE WH_NCL_ENGINEERING_XS;
SELECT MAX(refreshed_at), COUNT(*), SUM(statements), SUM(attributed)
FROM DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_NODE_COMPUTE
WHERE run_at >= DATEADD(day, -7, SYSDATE());
SELECT COUNT(*) FROM DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_VIEW_READS;
```

Repeat both reads as `ANALYST` with secondary roles disabled and an available
warehouse. Both should be denied. In the app, an analyst should still see dbt
timings and no Snowflake credits.

## Refresh and coverage

The first run loads 31 days. Every three hours the task revisits the last two
days since the previous refresh for delayed attribution. It keeps older rows
within the window and publishes the whole snapshot atomically. A failed refresh
leaves the previous snapshot in place. The app shows its refresh time in UK time.

- Both views limit history to 31 days. They match the dbt node comment and UTC
  invocation window for production queries tagged `dbt_analytics_prod` under
  `DBT_ADMIN`. Ambiguous matches and statements without a matching comment are
  omitted. The recorded query ID alone can point to an ALTER or COMMIT.
- `DBT_NODE_COMPUTE` groups statements by invocation, node and warehouse size.
  Credit attribution can lag query history. Missing credits remain null. The
  comparison excludes partial credit totals. Idle time is outside these figures.
- `DBT_VIEW_READS` counts direct references in SQL to current staging and modelling
  views. Indirect reads can be missed. One query can reference several views, so
  summing scanned bytes across views double counts work.
- The unchanged-input report uses the current source snapshot. It cannot prove
  reuse or predict savings. For reduced selections, the GitHub job summary lists
  the tables that were reused. Elementary only records the nodes that dbt selected.

## Rollback

Restore the previous app revision and suspend the task to stop scheduled compute.

```sql
USE ROLE DATA_PLATFORM_MANAGER;
ALTER TASK ACCOUNT_ADMIN.COST_MANAGEMENT.REFRESH_DBT_COMPUTE SUSPEND;
```

Review caller grants with the platform team before removing them. Other apps
owned by the same role may share these grants.
