"""Load shared lab settings and read or write small JSON state files."""

import json
import os
from pathlib import Path

# Keep the synthetic demo and the live feed on separate topics and data folders.
MODE = os.environ.get("LAB_MODE", "live")
if MODE not in {"live", "demo"}:
    raise ValueError("LAB_MODE must be in 'live' or 'demo'")

# Host-run Python uses localhost. Containers will override this with kafka:19092.
BOOTSTRAP = os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092").strip()
if not BOOTSTRAP:
    raise ValueError("BOOTSTRAP_SERVERS must not be empty")

# Derive the topic and local output folder from the selected mode.
TOPIC = f"wikipedia.recentchange.{MODE}"
LIFECYCLE_TOPIC = f"wikipedia.lifecycle.{MODE}"
ROOT = Path(os.environ.get("DATA_DIR", "data")).resolve() / MODE

# The collector keeps only these wikis and change types for the dashboard.
WIKIS = frozenset(
    wiki.strip()
    for wiki in os.environ.get("WIKI_ALLOWLIST", "enwiki,nlwiki").split(",")
    if wiki.strip()
)
EDIT_TYPES = frozenset({"edit", "new"})
LIFECYCLE_LOG_TYPES = frozenset({"move", "protect", "delete"})


def atomic_json(path: Path, value: dict[str, object]) -> None:
    """Write a complete JSON snapshot before making it visible at ``path``.

    The temporary file is created beside the target so ``replace`` stays on the
    same filesystem. A reader therefore sees either the previous snapshot or
    the complete new one, rather than a partially written JSON document.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    # Finish writing the temporary file before replacing the previous snapshot.
    temporary = path.with_suffix(".tmp")

    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(value, handle)
        handle.flush()
        os.fsync(handle.fileno())

    temporary.replace(path)


def read_json(path: Path, default: dict[str, object]) -> dict[str, object]:
    """Read a JSON object, using ``default`` only when the file is missing.

    Invalid JSON and valid JSON values that are not objects raise an error.
    This keeps a damaged cursor or progress file from being mistaken for an
    empty state and silently losing recovery information.
    """
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default

    # The cursor and progress files are expected to contain JSON objects.
    if not isinstance(value, dict):
        raise TypeError(f"{path} must contain a JSON object")

    return value
