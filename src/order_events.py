import json
from pathlib import Path


def _resolve_path(file_path: str) -> Path:
    path = Path(file_path)
    if not path.is_absolute() and not path.exists():
        path = Path(__file__).resolve().parent.parent / file_path
    return path


def _load_events_from_file(path: Path) -> list[dict]:
    if not path.exists():
        raise FileNotFoundError(f"Order events file not found: {path}")

    raw_data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw_data, list):
        raise ValueError("Order events file must contain a JSON array")

    for index, event in enumerate(raw_data):
        if not isinstance(event, dict):
            raise ValueError(f"Event at index {index} must be a JSON object")

    return raw_data


def load_order_events(file_path: str) -> list[dict]:
    return _load_events_from_file(_resolve_path(file_path))


def load_all_order_events(directory_path: str) -> list[dict]:
    directory = _resolve_path(directory_path)
    if not directory.exists():
        raise FileNotFoundError(f"Order events directory not found: {directory}")
    if not directory.is_dir():
        raise ValueError(f"Order events path must be a directory: {directory}")

    all_events: list[dict] = []
    for path in sorted(directory.glob("*.json")):
        all_events.extend(_load_events_from_file(path))

    return all_events
