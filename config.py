import json
import os
from pathlib import Path

MODE = os.environ.get("LAB_MODE", "live")
if MODE not in {"live", "demo"}:
    raise ValueError("LAB_MODE must be in 'live' or 'demo'")

BOOTSTRAP = os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092").strip()
if not BOOTSTRAP:
    raise ValueError("BOOTSTRAP_SERVERS must not be empty")

TOPIC = f"wikipedia.recentchange.{MODE}"
ROOT = Path(os.environ.get("DATA_DIR", "data")).resolve() / MODE

WIKIS = frozenset(
    wiki.strip()
    for wiki in os.environ.get("WIKI_ALLOWLIST", "enwiki,nlwiki").split(",")
    if wiki.strip()
)
EDIT_TYPES = frozenset({"edit", "new"})


def atomic_json(path: Path, value: dict[str, object]) -> None:
    """Write a JSON object to a temporary file, then replace the target."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")

    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(value, handle)
        handle.flush()
        os.fsync(handle.fileno())

    temporary.replace(path)


def read_json(path: Path, default: dict[str, object]) -> dict[str, object]:
    """Read a JSON object, returning the default when the file is absent."""
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default

    if not isinstance(value, dict):
        raise TypeError(f"{path} must contain a JSON object")

    return value
