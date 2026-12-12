"""Display formatters and status labels shared across pages.

Timestamps: dbt and elementary write run times in UTC
(dbt_invocations.run_started_at/run_completed_at/generated_at,
dbt_run_results.generated_at and execute/compile times,
elementary_test_results.detected_at, ROW_COUNT_LOG.run_started_at). The
created_at columns and ROW_COUNT_LOG.recorded_at are in the account timezone,
Europe/London. The time helpers read naive values in the source zone passed as
tz (UTC by default) and show them in Europe/London.
"""

import json

import pandas as pd

UTC = "UTC"
LOCAL_TZ = "Europe/London"  # account timezone and display timezone


def is_missing(value) -> bool:
    """True for None, NaN and NaT."""
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def to_local(ts, tz: str = UTC):
    """ts as a tz-aware Europe/London Timestamp, or None. Naive values and
    strings without an offset are read in tz."""
    if is_missing(ts):
        return None
    try:
        value = pd.Timestamp(ts)
    except (TypeError, ValueError):
        return None
    if pd.isna(value):
        return None
    if value.tzinfo is None:
        value = value.tz_localize(tz, ambiguous=False, nonexistent="shift_forward")
    return value.tz_convert(LOCAL_TZ)


def format_timestamp(ts, tz: str = UTC) -> str:
    """'YYYY-MM-DD HH:MM' in Europe/London. Naive values are read in tz."""
    local = to_local(ts, tz)
    return local.strftime("%Y-%m-%d %H:%M") if local is not None else "N/A"


def format_relative_time(ts, tz: str = UTC) -> str:
    """Time since ts, e.g. '2h ago'. Naive values are read in tz."""
    local = to_local(ts, tz)
    if local is None:
        return "N/A"
    seconds = (pd.Timestamp.now(tz=UTC) - local).total_seconds()
    if seconds < 60:
        return "Just now"
    if seconds < 3600:
        return f"{int(seconds // 60)}m ago"
    if seconds < 86400:
        return f"{int(seconds // 3600)}h ago"
    return f"{int(seconds // 86400)}d ago"


def warning_age(ts, now) -> str:
    """Relative age of a warning using UK calendar months."""
    start = to_local(ts)
    if start is None:
        return "Unknown"
    end = to_local(now)
    elapsed = (end - start).total_seconds()
    months = (end.year - start.year) * 12 + end.month - start.month - (end.day < start.day)
    if months > 0:
        return "a month ago" if months == 1 else f"{months} months ago"
    if elapsed < 60:
        return "just now"
    if elapsed < 3600:
        minutes = int(elapsed // 60)
        return "a minute ago" if minutes == 1 else f"{minutes} minutes ago"
    if elapsed < 86400:
        hours = int(elapsed // 3600)
        return "an hour ago" if hours == 1 else f"{hours} hours ago"
    days = int(elapsed // 86400)
    return "a day ago" if days == 1 else f"{days} days ago"


def format_when(ts, tz: str = UTC) -> str:
    """Local time with relative time, e.g. '2026-09-24 15:52 (4d ago)'."""
    if to_local(ts, tz) is None:
        return "N/A"
    return f"{format_timestamp(ts, tz)} ({format_relative_time(ts, tz)})"


def truncate(text, max_len: int = 50) -> str:
    """Truncate text with an ellipsis."""
    if is_missing(text) or not text:
        return ""
    text = str(text)
    return text[:max_len] + "..." if len(text) > max_len else text


def format_duration(seconds) -> str:
    """Format a duration in seconds as e.g. '45s', '3m 20s', '1h 5m'."""
    if is_missing(seconds) or seconds <= 0:
        return ""
    seconds = int(seconds)
    if seconds >= 3600:
        hours, mins = seconds // 3600, (seconds % 3600) // 60
        return f"{hours}h {mins}m" if mins else f"{hours}h"
    if seconds >= 60:
        mins, secs = seconds // 60, seconds % 60
        return f"{mins}m {secs}s" if secs and mins < 10 else f"{mins}m"
    return f"{seconds}s"


def elapsed_label(seconds) -> str:
    """Show the two most useful units, including zero and subsecond waits."""
    if is_missing(seconds):
        return ""
    if 0 < seconds < 0.1:
        return "<0.1s"
    if seconds < 59.95:
        return f"{seconds:.1f}s" if seconds else "0s"
    if seconds < 3599.5:
        minutes, secs = divmod(round(seconds), 60)
        return f"{minutes}m {secs:02d}s"
    hours, minutes = divmod(round(seconds / 60), 60)
    return f"{hours}h {minutes:02d}m"


def duration_clock(values: pd.Series) -> pd.Series:
    """Fixed-width elapsed times sort chronologically in large text columns."""
    ticks = (values * 10).round()
    maximum = ticks.max()
    width = max(2, len(str(int(maximum) // 36000))) if pd.notna(maximum) else 2

    def clock(value):
        if is_missing(value):
            return ""
        hours, remainder = divmod(int(value), 36000)
        minutes, remainder = divmod(remainder, 600)
        return f"{hours:0{width}d}:{minutes:02d}:{remainder / 10:04.1f}"

    return ticks.map(clock)


def format_hours(hours) -> str:
    """Format a number of hours compactly (e.g. '40m', '5.2h', '1.5d')."""
    if is_missing(hours):
        return "N/A"
    if hours < 1:
        return f"{hours * 60:.0f}m"
    if hours < 24:
        return f"{hours:.1f}h"
    return f"{hours / 24:.1f}d"


def format_row_count(count, with_sign: bool = False) -> str:
    """Format a row count with K/M/B suffixes."""
    if is_missing(count):
        return "N/A"
    count = int(count)
    abs_count = abs(count)
    if abs_count >= 1_000_000_000:
        formatted = f"{count / 1_000_000_000:.1f}B"
    elif abs_count >= 1_000_000:
        formatted = f"{count / 1_000_000:.1f}M"
    elif abs_count >= 1_000:
        formatted = f"{count / 1_000:.1f}K"
    else:
        formatted = str(count)
    return f"+{formatted}" if with_sign and count > 0 else formatted


def json_list(value) -> list[str]:
    """Items of a JSON array string such as '["a", "b"]'; [] when empty or
    not an array."""
    if is_missing(value) or not str(value).strip():
        return []
    try:
        items = json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError):
        return [str(value)]
    if isinstance(items, (list, tuple)):
        return [str(i) for i in items if not is_missing(i) and str(i).strip()]
    return [str(items)] if str(items).strip() else []


def issue_status(status) -> str:
    """Human label for the state of an open issue."""
    status = (status or "").lower()
    if status in ("fail", "error"):
        return "Failing"
    if status == "skipped":
        return "Skipped"
    if status == "warn":
        return "Warn"
    return status.title() if status else "Unknown"


# Raw dbt / elementary statuses -> readable label with a colour cue.
_STATUS_LABELS = {
    "success": "🟢 Success",
    "pass": "🟢 Pass",
    "warn": "🟡 Warn",
    "fail": "🔴 Fail",
    "error": "🔴 Error",
    "runtime error": "🔴 Error",
    "skipped": "⚪ Skipped",
    "no_runs": "⚪ No runs",
}


def status_label(status, dot: bool = True) -> str:
    """Readable status for a table cell (e.g. 'fail' -> '🔴 Fail').
    dot=False drops the colour dot (for metrics)."""
    key = "no_runs" if is_missing(status) or not status else str(status).lower()
    label = _STATUS_LABELS.get(key)
    if label is None:
        return key.replace("_", " ").title()
    return label if dot else label.split(" ", 1)[1]


def _count(row, col) -> int:
    value = row.get(col)
    return 0 if is_missing(value) else int(value)


def run_failed(row) -> bool:
    """True when a model, seed, snapshot or test of the invocation failed or
    errored (counts from jobs_service.run_counts_sql)."""
    return bool(_count(row, "FAIL_COUNT") or _count(row, "TESTS_FAILED"))


def run_status_label(row) -> str:
    """Overall status of an invocation: failed as in run_failed, warnings if
    only test warnings, skipped if nothing succeeded, else passed."""
    if run_failed(row):
        return "🔴 Failed"
    if _count(row, "TESTS_WARNED"):
        return "🟡 Warnings"
    if _count(row, "SKIPPED_COUNT") and not _count(row, "SUCCESS_COUNT"):
        return "⚪ Skipped"
    return "🟢 Passed"


def to_datetime(df: pd.DataFrame, *columns, tz: str = UTC) -> pd.DataFrame:
    """Parse timestamp columns (elementary stores some as text) to tz-aware
    Europe/London datetimes so tables and charts show local time and sort.
    Naive values are read in tz."""
    for col in columns:
        if col in df.columns:
            df[col] = _to_local_series(df[col], tz)
    return df


def _to_local_series(values: pd.Series, tz: str) -> pd.Series:
    parsed = None
    if values.dtype == object:
        try:
            # Text timestamps vary in precision; ISO8601 parses them all.
            parsed = pd.to_datetime(values, errors="coerce", format="ISO8601")
        except (TypeError, ValueError):
            parsed = None
    if parsed is None:
        parsed = pd.to_datetime(values, errors="coerce")
    if parsed.dt.tz is None:
        parsed = parsed.dt.tz_localize(tz, ambiguous="NaT", nonexistent="shift_forward")
    return parsed.dt.tz_convert(LOCAL_TZ)
