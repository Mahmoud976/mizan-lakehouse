"""OpenLineage-style run events, plus the graph they describe.

Every task appends one event per output it writes. Those events are the source
of the lineage page and the run history in the demo, so what a visitor sees is
what actually ran, not a hand-drawn diagram.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from .config import Settings
from .storage import get_storage


@dataclass
class LineageEvent:
    run_id: str
    task: str
    layer: str
    inputs: list[str]
    outputs: list[str]
    rows: int
    engine: str
    duration_s: float
    status: str = "success"
    ts: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat(timespec="seconds"))

    def as_dict(self) -> dict:
        return asdict(self)


def _events_path(settings: Settings) -> str:
    return str(settings.lake / "_lineage" / "events.jsonl")


def emit(settings: Settings, event: LineageEvent) -> None:
    storage = get_storage(settings)
    path = _events_path(settings)
    existing = storage.read_text(path) if storage.exists(path) else ""
    storage.write_text(existing + json.dumps(event.as_dict()) + "\n", path)


def read_events(settings: Settings) -> list[dict]:
    storage = get_storage(settings)
    path = _events_path(settings)
    if not storage.exists(path):
        return []
    return [json.loads(line) for line in storage.read_text(path).splitlines() if line.strip()]


def runs(settings: Settings) -> list[dict]:
    """Group events into runs, newest first."""
    grouped: dict[str, dict] = {}
    for event in read_events(settings):
        run = grouped.setdefault(
            event["run_id"],
            {"run_id": event["run_id"], "engine": event["engine"], "tasks": 0, "rows": 0,
             "started_at": event["ts"], "duration_s": 0.0, "status": "success", "layers": []},
        )
        run["tasks"] += 1
        run["rows"] += int(event["rows"])
        run["duration_s"] = round(run["duration_s"] + float(event["duration_s"]), 2)
        run["status"] = "failed" if event["status"] != "success" else run["status"]
        if event["layer"] not in run["layers"]:
            run["layers"].append(event["layer"])
    return sorted(grouped.values(), key=lambda r: r["started_at"], reverse=True)
