"""Snowflake connection utilities for Snowflake-native Streamlit."""

import streamlit as st
from snowflake.connector import Error as ConnectorError
from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.exceptions import SnowparkSQLException
from streamlit.errors import StreamlitAPIException

from config import CACHE_TTL, WAREHOUSE


@st.cache_resource
def get_session():
    """Get Snowflake session (cached for app lifetime)."""
    return get_active_session()


@st.cache_data(ttl=CACHE_TTL)
def run_query(query: str, params: tuple = ()):
    """Execute query and return results as pandas DataFrame.

    params fill `?` placeholders as bind variables; pass a tuple so the cache
    key is hashable and stable.
    """
    session = get_session()
    return session.sql(query, params=list(params) if params else None).to_pandas()


def optional_query(query: str, params: tuple = ()):
    """Return None only for missing objects or insufficient privileges."""
    try:
        return run_query(query, params)
    except SnowparkSQLException as exc:
        if str(exc.sql_error_code).lstrip("0") in ("2003", "3001"):
            return None
        raise


def init_compute_connection():
    """Open the session-scoped viewer connection while the container token is valid."""
    if "Sf-Context-Current-User-Token" not in st.context.headers:
        st.session_state.pop("_compute_connection", None)
        return
    try:
        st.session_state["_compute_connection"] = st.connection("snowflake-callers-rights", warehouse=WAREHOUSE)
    except (ConnectorError, StreamlitAPIException):
        st.session_state["_compute_connection"] = None


def compute_query(query: str, params: tuple = ()):
    """Never use the app owner's connection or global result cache for compute."""
    conn = st.session_state.get("_compute_connection")
    if conn is None:
        return None
    try:
        with conn.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.fetch_pandas_all()
    except ConnectorError as exc:
        if exc.errno in (2003, 2043, 3001, 606):
            return None
        raise


def search_clause(columns, search: str):
    """`AND (...)` fragment and bind params matching search as a literal,
    case-insensitive substring of any of the columns. Empty search -> ("", ())."""
    term = (search or "").strip().lower()
    if not term:
        return "", ()
    clause = " OR ".join(f"CONTAINS(LOWER({col}), ?)" for col in columns)
    return f"AND ({clause})", (term,) * len(columns)
