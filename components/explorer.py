"""Shared controls for the project catalogue."""

from urllib.parse import quote

import streamlit as st

from components import nav
from components.formatting import json_list
from config import DBT_REPO_URL, ELEMENTARY_SCHEMA
from database import run_query
from services.tests_service import TEST_PARENTS


def search(term):
    return run_query(
        f"""
        WITH catalogue AS (
            SELECT 'Model' AS kind, name, unique_id, schema_name AS context,
                CONCAT_WS(' ', name, unique_id, COALESCE(alias, ''), COALESCE(schema_name, ''),
                          COALESCE(original_path, path, '')) AS keywords
            FROM {ELEMENTARY_SCHEMA}.dbt_models
            UNION ALL
            SELECT 'Test', COALESCE(t.short_name, t.name), t.unique_id,
                CONCAT_WS(' · ', COALESCE(m.name, ''), COALESCE(t.test_column_name, '')),
                CONCAT_WS(' ', t.name, t.unique_id, COALESCE(t.short_name, ''), COALESCE(m.name, ''),
                    COALESCE(t.test_column_name, ''), COALESCE(m.schema_name, ''), COALESCE(t.original_path, ''))
            FROM {ELEMENTARY_SCHEMA}.dbt_tests t
            LEFT JOIN ({TEST_PARENTS}) m ON m.unique_id = t.parent_model_unique_id
        )
        SELECT kind, name, unique_id, context FROM catalogue
        WHERE CONTAINS(LOWER(keywords), LOWER(?))
        ORDER BY LOWER(name) = LOWER(?) DESC, STARTSWITH(LOWER(name), LOWER(?)) DESC,
                 kind, LENGTH(name), unique_id LIMIT 31
    """,
        (term,) * 3,
    )


def quick_search():
    term = st.text_input("Find a model or test", placeholder="Name, column or path", key="find").strip()
    if not term:
        return
    matches = search(term)
    if matches.empty:
        st.caption("No matches in the current project")
        return
    if len(matches) > 30:
        st.caption("First 30 results. Refine your search to narrow the list.")
    labels = {r.UNIQUE_ID: f"{r.KIND} · {r.NAME} · {r.CONTEXT or ''}" for r in matches.head(30).itertuples()}
    choice = st.selectbox("Matches", list(labels), format_func=labels.get, key="match")
    if choice:
        st.caption(f"`{choice}`")
    if choice and st.button("Open", icon=":material/arrow_forward:"):
        (nav.open_test if choice.startswith("test.") else nav.open_model)(choice)


def filters(df, fields, key):
    """Apply independent filters, with OR within each field."""
    selected = df.index
    cols = st.columns(3)
    for index, (column, label) in enumerate(fields.items()):
        multiple = column in ("TAGS", "OWNER", "JOBS")
        values = df[column].map(json_list) if multiple else df[column]
        options = sorted((values.explode() if multiple else values).dropna().unique())
        choices = cols[index % 3].multiselect(label, options, key=f"explore_{key}_{column}")
        if choices:
            match = ~values.map(set(choices).isdisjoint) if multiple else values.isin(choices)
            selected = selected.intersection(df.index[match])
    return df.loc[selected]


def source_link(path):
    if path:
        path = str(path).replace("\\", "/")
        url = f"{DBT_REPO_URL}/blob/main/{quote(path)}"
        st.caption(f"[{path}]({url})")
