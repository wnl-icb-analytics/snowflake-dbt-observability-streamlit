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


def _wrap_identifier(text):
    """Allow long dbt names to wrap at underscores in narrow sidebars."""
    return text.replace("_", "_\u200b")


def quick_search():
    term = st.text_input("Find a model or test", placeholder="Name, column or path", key="find").strip()
    if not term:
        return
    matches = search(term)
    if matches.empty:
        st.caption("No matches in the current project")
        return
    results = {r.UNIQUE_ID: r for r in matches.head(30).itertuples()}
    captions = [
        " · ".join(filter(None, [r.KIND, _wrap_identifier((r.CONTEXT or "").strip(" ·"))]))
        for r in results.values()
    ]
    with st.container(height=300 if len(results) > 4 else "content", border=False):
        choice = st.radio(
            "First 30 matches" if len(matches) > 30 else "Matches",
            list(results),
            format_func=lambda uid: _wrap_identifier(results[uid].NAME),
            captions=captions,
            width="stretch",
            key="match",
        )
    selected = results[choice]
    is_test = selected.KIND == "Test"
    st.code(choice if is_test else selected.NAME, language=None, wrap_lines=True)
    if st.button(f"Open {selected.KIND.lower()}", icon=":material/arrow_forward:"):
        (nav.open_test if is_test else nav.open_model)(choice)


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
