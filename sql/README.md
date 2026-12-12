# Snowflake compute views

Run `compute.sql` in the WNL account as `DATA_PLATFORM_MANAGER` before deploying the app.
Both secure views live in `DATA_LAKE__NCL.DBT_OBSERVABILITY`. The existing future
view grant gives `SC__DBT_OBSERVABILITY__READER` access. `ENGINEER` inherits it.
Keep the Streamlit owner as `ENGINEER`. No new access to Account Usage is needed.

Check each view's owner and grants, then test with secondary roles disabled in a separate session.

```sql
USE ROLE DATA_PLATFORM_MANAGER;
USE SCHEMA DATA_LAKE__NCL.DBT_OBSERVABILITY;
SHOW GRANTS ON VIEW DBT_NODE_COMPUTE;
SHOW GRANTS ON VIEW DBT_VIEW_READS;

USE ROLE ENGINEER;
USE SECONDARY ROLES NONE;
SELECT COUNT(*), SUM(statements), SUM(attributed)
FROM DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_NODE_COMPUTE
WHERE run_at >= DATEADD(day, -7, SYSDATE());
SELECT COUNT(*)
FROM DATA_LAKE__NCL.DBT_OBSERVABILITY.DBT_VIEW_READS
WHERE run_at >= DATEADD(day, -7, SYSDATE());
```

## Interpreting the figures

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

If the views are unavailable the app still shows dbt runtimes. To roll back the
app, restore the previous Streamlit revision. The two views have no scheduled work.
