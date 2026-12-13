"""Read and validate the Delta and progress data used by the dashboard."""

import json
import logging

import pandas as pd
import streamlit as st
from deltalake import DeltaTable

from config import ROOT, read_json

LOGGER = logging.getLogger(__name__)

SILVER_COLUMNS = {
    "event_id",
    "event_time",
    "wiki",
    "namespace",
    "title",
    "change_type",
    "is_bot",
    "length_old",
    "length_new",
    "revision_old",
    "revision_new",
    "is_minor",
    "size_delta_bytes",
    "partition",
    "offset",
}

GOLD_COLUMNS = {
    "minute_utc",
    "wiki",
    "namespace",
    "title",
    "change_type",
    "changes",
    "bot_changes",
}
LIFECYCLE_SILVER_COLUMNS = {
    "source_event_id",
    "log_id",
    "event_time",
    "wiki",
    "namespace",
    "title",
    "log_type",
    "log_action",
    "target_title",
    "topic",
    "partition",
    "offset",
}

NAMESPACE_LABELS = {
    0: "Articles",
    1: "Talk",
    2: "User",
    3: "User talk",
    4: "Wikipedia project",
    5: "Wikipedia project talk",
    6: "File",
    7: "File talk",
    8: "MediaWiki",
    9: "MediaWiki talk",
    10: "Template",
    11: "Template talk",
    12: "Help",
    13: "Help talk",
    14: "Category",
    15: "Category talk",
}
WIKI_NAMESPACE_LABELS = {
    "enwiki": {
        118: "Draft",
        119: "Draft talk",
        828: "Module",
        829: "Module talk",
    },
}


@st.cache_data(ttl=10, show_spinner=False)
def read_gold() -> pd.DataFrame:
    """Read Gold into pandas, or return an empty frame before the first write.

    The cached snapshot can be up to 10 seconds old.

    Raises:
        ValueError: If the table is missing required columns or has invalid
            minute timestamps.
    """
    gold_path = ROOT / "gold"

    # Spark creates this folder when it first writes the Gold Delta table.
    if not (gold_path / "_delta_log").is_dir():
        # Pandas types columns as an Index/axis, so build one explicitly.
        return pd.DataFrame(columns=pd.Index(sorted(GOLD_COLUMNS)))

    gold = DeltaTable(str(gold_path)).to_pandas()
    missing_columns = GOLD_COLUMNS - set(gold.columns)
    if missing_columns:
        raise ValueError(f"Gold table is missing columns: {sorted(missing_columns)}")

    # Make the chart's time axis consistently UTC.
    gold["minute_utc"] = pd.to_datetime(
        gold["minute_utc"],
        utc=True,
        errors="coerce",
    )
    if gold["minute_utc"].isna().to_numpy().any():
        raise ValueError("Gold table contains an invalid minute_utc value")

    gold["changes"] = pd.to_numeric(gold["changes"], errors="raise")
    # Keep namespace IDs for filtering and add a readable label for tables.
    namespace_ids = pd.to_numeric(gold["namespace"], errors="coerce").astype("Int64")
    gold["namespace_label"] = namespace_ids.map(NAMESPACE_LABELS).fillna(
        namespace_ids.astype("string").radd("Namespace ")
    )
    for wiki, labels in WIKI_NAMESPACE_LABELS.items():
        for namespace_id, label in labels.items():
            gold.loc[
                (gold["wiki"] == wiki) & (namespace_ids == namespace_id),
                "namespace_label",
            ] = label
    gold["namespace_label"] = gold["namespace_label"].fillna("Unknown namespace")
    return gold


@st.cache_data(ttl=10, show_spinner=False)
def read_silver() -> pd.DataFrame:
    """Read event-level Silver rows for revision and size details.

    The dashboard refreshes more often than this cache expires, so the Delta
    table is read at most once every 10 seconds.

    Returns:
        Selected Silver columns, or an empty frame before Silver is written.

    Raises:
        ValueError: If Silver does not contain the expected columns or has
            invalid event timestamps.
    """
    silver_path = ROOT / "silver"

    if not (silver_path / "_delta_log").is_dir():
        return pd.DataFrame(columns=pd.Index(sorted(SILVER_COLUMNS)))

    table = DeltaTable(str(silver_path))
    # Check the schema first so older tables get the same clear error message.
    missing_columns = SILVER_COLUMNS - {field.name for field in table.schema().fields}
    if missing_columns:
        raise ValueError(f"Silver table is missing columns: {sorted(missing_columns)}")

    # Read only event details the dashboard will display or sort by.
    silver = table.to_pandas(columns=sorted(SILVER_COLUMNS))
    # Keep nullable integer fields as integers instead of displaying them as
    # floating-point values such as ``1390677466.0`` in the revision table.
    for column in (
        "namespace",
        "length_old",
        "length_new",
        "revision_old",
        "revision_new",
        "size_delta_bytes",
        "partition",
        "offset",
    ):
        silver[column] = pd.to_numeric(silver[column], errors="raise").astype("Int64")

    silver["event_time"] = pd.to_datetime(
        silver["event_time"],
        utc=True,
        errors="coerce",
    )
    if silver["event_time"].isna().to_numpy().any():
        raise ValueError("Silver table contains an invalid event_time value")

    return silver


def read_progress() -> dict[str, object] | None:
    """Read Spark's JSON progress file, or return ``None`` if it cannot be used.

    A missing or malformed snapshot should make health metrics unavailable,
    not prevent the rest of the dashboard from rendering.
    """
    try:
        progress = read_json(ROOT / "progress.json", {})
    except (OSError, TypeError, ValueError):
        LOGGER.exception("Could not read the Spark progress snapshot")
        return None

    return progress or None


@st.cache_data(ttl=10, show_spinner=False)
def read_lifecycle_snapshot() -> dict[str, object] | None:
    """Read the newest saved lifecycle sample, if one exists."""
    lifecycle_dir = ROOT.parent / "lifecycle"
    sample_files = sorted(lifecycle_dir.glob("sample-*.json"))

    if not sample_files:
        return None

    sample_path = sample_files[-1]
    try:
        snapshot = json.loads(sample_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Lifecycle sample is invalid JSON: {sample_path}") from exc

    if not isinstance(snapshot, dict):
        raise ValueError(f"Lifecycle sample must contain a JSON object: {sample_path}")

    normalized_events = snapshot.get("normalized_events")
    if not isinstance(normalized_events, list) or not all(
        isinstance(event, dict) for event in normalized_events
    ):
        raise ValueError(
            f"Lifecycle sample has invalid normalized_events: {sample_path}"
        )

    return snapshot


@st.cache_data(ttl=10, show_spinner=False)
def read_lifecycle_silver() -> pd.DataFrame:
    """Read normalized lifecycle actions from this mode's Silver Delta table.

    Returns an empty frame before the lifecycle processor creates the table.
    The mode-specific path comes from ``ROOT``, so demo and live data stay apart.

    Raises:
        ValueError: If the table is missing required columns or has invalid data.
    """
    silver_path = ROOT / "lifecycle" / "silver"
    if not (silver_path / "_delta_log").is_dir():
        return pd.DataFrame(columns=pd.Index(sorted(LIFECYCLE_SILVER_COLUMNS)))

    events = DeltaTable(str(silver_path)).to_pandas()
    missing_columns = LIFECYCLE_SILVER_COLUMNS - set(events.columns)
    if missing_columns:
        raise ValueError(
            f"Lifecycle Silver table is missing columns: {sorted(missing_columns)}"
        )

    events = events.loc[:, sorted(LIFECYCLE_SILVER_COLUMNS)].copy()
    for column in ("log_id", "namespace", "partition", "offset"):
        events[column] = pd.to_numeric(events[column], errors="raise").astype("Int64")

    events["event_time"] = pd.to_datetime(
        events["event_time"],
        utc=True,
        errors="coerce",
    )
    if events["event_time"].isna().to_numpy().any():
        raise ValueError("Lifecycle Silver contains an invalid event_time value")

    return events


@st.cache_data(ttl=10, show_spinner=False)
def read_lifecycle_progress() -> dict[str, object] | None:
    """Read lifecycle Spark progress, returning ``None`` if it is unavailable."""
    try:
        progress = read_json(ROOT / "lifecycle" / "progress.json", {})
    except (OSError, TypeError, ValueError):
        LOGGER.exception("Could not read the lifecycle progress snapshot")
        return None

    return progress or None
